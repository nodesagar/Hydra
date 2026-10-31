package broker

import (
	"maps"
	"math"
	"slices"
	"sync"
	"time"

	"github.com/hashicorp/raft"
)

// Leadership placement (CONTRACTS §6.4). Every round, each partition leader scores every
// voter as a would-be leader and hands leadership to one that is clearly better. Variables,
// not constants, so tests can run rounds faster.
var (
	placeEvery       = time.Second
	placeCooldown    = 10 * time.Second // at most one move per partition per cooldown
	placeRounds      = 3                // a challenger must win this many rounds in a row...
	placeMargin      = 0.8              // ...each time costing at most 80% of the leader's score
	placeMinProduces = 1                // idle rounds do not count; a brownout slows writes, so any traffic does
	placeRetry       = 3 * time.Second  // after a failed hand-off, try again this soon instead of a full cooldown
	placeMinShare    = 0.01             // entry sites below this share are forgotten

	// Evacuation: a voter costing at most 40% of a sick leader, and saving at least 100 ms per
	// write, takes over after one round and a short cooldown. Small moves between healthy sites
	// keep the 3-round hysteresis.
	placeEvacuate         = 0.4
	placeEvacuateGainMS   = 100.0
	placeEvacuateCooldown = 2 * time.Second
)

// placement is one replica's view of where its partition's writes come from.
type placement struct {
	mu        sync.Mutex
	entries   map[string]int     // produces per entry site since the last round
	shares    map[string]float64 // entry site -> smoothed share of produce traffic
	scores    map[string]float64 // voter -> score from the last round; set only on the leader
	leader    bool
	since     time.Time // when this replica became leader, or last asked for a transfer
	candidate string    // the voter currently beating the leader
	wins      int       // rounds in a row the candidate has won
}

func newPlacement() placement {
	return placement{entries: map[string]int{}, shares: map[string]float64{}}
}

// noteEntry records that a produce entered the jurisdiction at site (the broker the client reached).
func (p *placement) noteEntry(site string) {
	p.mu.Lock()
	p.entries[site]++
	p.mu.Unlock()
}

// report returns the last scores for GET /v1/state: ms rounded to 0.1, -1 when unknown.
func (p *placement) report() map[string]float64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.scores == nil {
		return nil
	}
	out := make(map[string]float64, len(p.scores))
	for v, s := range p.scores {
		if math.IsInf(s, 1) {
			s = -1
		}
		out[v] = math.Round(s*10) / 10
	}
	return out
}

func (b *Broker) placeLoop() {
	t := time.NewTicker(placeEvery)
	defer t.Stop()
	for {
		select {
		case <-b.done:
			return
		case <-t.C:
			for _, g := range b.groups {
				b.place(g)
			}
		}
	}
}

// place runs one round for one partition replica.
func (b *Broker) place(g *group) {
	p := &g.place
	p.mu.Lock()
	defer p.mu.Unlock()

	leading := g.raft.State() == raft.Leader
	if leading && !p.leader { // new leadership: old traffic stats belong to the old leader
		p.since, p.candidate, p.wins = time.Now(), "", 0
		clear(p.shares)
	}
	p.leader = leading

	total := 0
	for _, n := range p.entries {
		total += n
	}
	if total > 0 {
		for s := range p.shares {
			if p.shares[s] *= 0.5; p.shares[s] < placeMinShare {
				delete(p.shares, s)
			}
		}
		for s, n := range p.entries {
			p.shares[s] += 0.5 * float64(n) / float64(total)
		}
	}
	clear(p.entries)
	if !leading {
		p.scores = nil
		return
	}

	self, voters := b.site.Name, b.t.Voters(g.pid)
	p.scores = make(map[string]float64, len(voters))
	for _, v := range voters {
		p.scores[v] = b.score(v, voters, p.shares)
	}
	best := self
	for _, v := range voters {
		if p.scores[v] < p.scores[best] {
			best = v
		}
	}
	evacuate := p.scores[best] <= placeEvacuate*p.scores[self] && p.scores[self]-p.scores[best] >= placeEvacuateGainMS
	if total < placeMinProduces || best == self || !evacuate && !(p.scores[best] <= placeMargin*p.scores[self]) {
		p.candidate, p.wins = "", 0
		return
	}
	if best != p.candidate {
		p.candidate, p.wins = best, 0
	}
	p.wins++
	rounds, cooldown := placeRounds, placeCooldown
	if evacuate {
		rounds, cooldown = 1, placeEvacuateCooldown
	}
	if p.wins < rounds || time.Since(p.since) < cooldown {
		return
	}
	p.candidate, p.wins, p.since = "", 0, time.Now()
	go func() {
		// hashicorp/raft bounds each phase of a hand-off by ElectionTimeout. Over browned-out links,
		// catching the target up plus TimeoutNow can exceed the steady-state 1 s, so widen it for
		// this hand-off only (D18).
		rc := g.raft.ReloadableConfig()
		rc.ElectionTimeout = transferWindow
		g.raft.ReloadConfig(rc)
		err := g.raft.LeadershipTransferToServer(raft.ServerID(best), raft.ServerAddress(best)).Error()
		rc.ElectionTimeout = electionTimeout
		g.raft.ReloadConfig(rc)
		if err != nil {
			b.log.Warn("leadership transfer failed", "partition", g.id, "to", best, "err", err)
			p.mu.Lock()
			p.since = time.Now().Add(placeRetry - placeCooldown)
			p.mu.Unlock()
			return
		}
		b.log.Warn("leadership moved", "partition", g.id, "to", best, "evacuation", evacuate)
		b.transfers.Add(1)
	}()
}

// score is the expected write cost in ms if l led the partition (CONTRACTS §6.4): the
// traffic-weighted path from each entry site to l, plus l's round trip to its fastest majority.
func (b *Broker) score(l string, voters []string, shares map[string]float64) float64 {
	var sum, weight float64
	for _, e := range slices.Sorted(maps.Keys(shares)) {
		sum += shares[e] * b.mesh.Cost(e, l)
		weight += shares[e]
	}
	entry := 0.0
	if weight > 0 {
		entry = sum / weight
	}
	var costs []float64
	for _, v := range voters {
		if v != l {
			costs = append(costs, b.mesh.Cost(l, v))
		}
	}
	slices.Sort(costs)
	if k := len(voters) / 2; k > 0 { // followers a majority needs besides the leader
		return entry + costs[k-1]
	}
	return entry
}
