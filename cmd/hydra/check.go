package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"text/tabwriter"
	"time"

	"hydra/internal/api"
	"hydra/internal/sdk"
	"hydra/internal/topo"
)

// step is one timed action of a fault scenario.
type step struct {
	at   time.Duration
	name string
	do   func(ctx context.Context) (string, error) // returns what it did, for the log
}

// ack is what the broker acknowledged for one tagged record.
type ack struct {
	pid    string
	offset int64
}

// runCheck drives tagged producers through a fault scenario, reads every partition back and
// verifies the invariants of CONTRACTS §9. Exit code 0 only when every property passes.
func runCheck(args []string) {
	fs, path := flags()
	sitesFlag := fs.String("sites", "", "comma-separated producer sites (default: the first site of each jurisdiction)")
	rate := fs.Float64("rate", 10, "records per second to each partition, per producer site")
	duration := fs.Duration("duration", 40*time.Second, "how long producers run")
	scenario := fs.String("scenario", "demo", "fault scenario: none, slow-link, site-down, brownout, jurisdiction-down, demo")
	spoolDir := fs.String("spool", "", "let producers spool locally when their whole jurisdiction is down (CONTRACTS §4.4)")
	maxPause := fs.Duration("max-pause", 3*time.Second, "longest tolerated gap between acknowledged writes of one producer")
	topic := fs.String("topic", "payments", "topic")
	fs.Parse(args)
	t := load(*path)
	tp := t.Topic(*topic)
	if tp == nil {
		fatal(fmt.Errorf("unknown topic %q", *topic))
	}
	sites := producerSites(t, *sitesFlag)
	steps, ok := scenarios(t)[*scenario]
	if !ok {
		fatal(fmt.Errorf("unknown scenario %q", *scenario))
	}
	if len(steps) > 0 {
		*duration = max(*duration, steps[len(steps)-1].at+8*time.Second)
	}
	runID := make([]byte, 4)
	rand.Read(runID)
	run := "chk" + hex.EncodeToString(runID)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	clients := map[string]*sdk.Client{}
	for _, s := range sites {
		c, err := sdk.New(t, s)
		if err != nil {
			fatal(err)
		}
		if *spoolDir != "" {
			c.Spool = *spoolDir
		}
		clients[s] = c
	}
	fmt.Printf("hydra check: run %s, scenario %s, %v, producers at %v, %g records/s per partition\n", run, *scenario, *duration, sites, *rate)

	// One reader per jurisdiction (its first producer site), so each partition is read once.
	readers := map[string]*sdk.Client{}
	var labels []string
	for _, s := range sites {
		if label := t.Site(s).Jurisdiction; readers[label] == nil {
			readers[label] = clients[s]
			labels = append(labels, label)
		}
	}
	// Where each partition's log ends now: this run's records all land after it.
	starts := map[string]int64{}
	for _, label := range labels {
		for p := range tp.Partitions {
			fr, err := readers[label].Fetch(ctx, *topic, label, p, 1<<62, 1)
			if err != nil {
				fatal(fmt.Errorf("reading %s.%s.%d before the run: %w", *topic, label, p, err))
			}
			starts[fr.PartitionID] = fr.HighWatermark
		}
	}

	probes := residencyProbes(ctx, t)
	for _, p := range probes {
		fmt.Printf("  residency probe: %s\n", p.String())
	}

	// Producers and the scenario run side by side.
	var mu sync.Mutex
	acked, unknown := map[string]ack{}, map[string]bool{}
	spooled := 0
	var all []*partStats
	runCtx, cancel := context.WithTimeout(ctx, *duration)
	defer cancel()
	var wg sync.WaitGroup
	for _, s := range sites {
		label := t.Site(s).Jurisdiction
		for p := range tp.Partitions {
			st := &partStats{id: topo.PartitionID{Topic: *topic, Jurisdiction: label, Index: p}.String(), label: label}
			all = append(all, st)
			wg.Add(1)
			go func() {
				defer wg.Done()
				produceLoop(runCtx, clients[s], *topic, label, p, s, *rate, 64, run, st, func(tag string, r api.ProduceResponse, err error) {
					mu.Lock()
					defer mu.Unlock()
					if err != nil {
						unknown[tag] = true
						return
					}
					acked[tag] = ack{r.PartitionID, r.BaseOffset} // spooled: offset -1, must be stored after the drain
					if r.Spooled {
						spooled++
					}
				})
			}()
		}
	}
	started := time.Now()
	for _, s := range steps {
		select {
		case <-runCtx.Done():
		case <-time.After(time.Until(started.Add(s.at))):
			what, err := s.do(ctx)
			if err != nil {
				what = "FAILED: " + err.Error()
			}
			fmt.Printf("  t=%2.0fs %s: %s\n", s.at.Seconds(), s.name, what)
		}
	}
	<-runCtx.Done()
	wg.Wait()
	// Ctrl-C ends the producers (the demo stops a long run that way); verification still runs.
	ctx, cancelVerify := context.WithTimeout(context.Background(), time.Minute)
	defer cancelVerify()
	if len(steps) > 0 {
		failed := sdk.SetFaults(ctx, t, api.Faults{})
		fmt.Printf("  t=%2.0fs heal: faults cleared on %d of %d brokers\n", time.Since(started).Seconds(), len(t.AllSites())-len(failed), len(t.AllSites()))
	}

	// Spooled batches must reach the brokers before the read-back.
	for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(200 * time.Millisecond) {
		left := 0
		for _, c := range clients {
			left += c.SpoolLen()
		}
		if left == 0 || time.Now().After(deadline) {
			if spooled > 0 {
				fmt.Printf("  spool: %d batches spooled during the run, %d still waiting\n", spooled, left)
				time.Sleep(time.Second) // drained batches are committed; let every replica apply them
			}
			break
		}
	}

	// Read every partition back from its start offset.
	found := map[string][]int64{} // tag -> offsets where it is stored
	highest := map[string]int64{} // partition id -> highest acknowledged offset
	for _, a := range acked {
		highest[a.pid] = max(highest[a.pid], a.offset)
	}
	for _, label := range labels {
		for p := range tp.Partitions {
			pid := topo.PartitionID{Topic: *topic, Jurisdiction: label, Index: p}.String()
			if err := readBack(ctx, readers[label], *topic, label, p, starts[pid], highest[pid], run, found); err != nil {
				fatal(fmt.Errorf("reading %s back: %w", pid, err))
			}
		}
	}

	states := sdk.States(ctx, t)
	report(t, acked, unknown, found, all, probes, states, *maxPause, started)
}

func producerSites(t *topo.Topology, flag string) []string {
	if flag != "" {
		return strings.Split(flag, ",")
	}
	var sites []string
	for _, j := range t.Jurisdictions {
		sites = append(sites, j.Sites[0].Name)
	}
	return sites
}

// readBack fetches partition p from start to the end of the replica it reads, collecting this
// run's tags. It waits while that replica has not yet reached offset `until` (the highest offset
// a broker acknowledged); records drained from a spool lie beyond it.
func readBack(ctx context.Context, c *sdk.Client, topic, label string, p int, start, until int64, run string, found map[string][]int64) error {
	deadline := time.Now().Add(15 * time.Second) // a replica that just healed may still be catching up
	for off := start; ; {
		fr, err := c.Fetch(ctx, topic, label, p, off, 1000)
		if err != nil {
			return err
		}
		for _, r := range fr.Records {
			if tag, ok := tagOf(r.Value, run); ok {
				found[tag] = append(found[tag], r.Offset)
			}
			off = r.Offset + 1
		}
		if len(fr.Records) > 0 {
			continue
		}
		if off > until {
			return nil // read to the replica's end, and past every acknowledged offset
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("replica %s stops at %d, expected to reach %d", fr.ServedBy, fr.HighWatermark, until)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// tagOf returns "<run>/<site>/<p>/<seq>" if the value was written by this run.
func tagOf(v []byte, run string) (string, bool) {
	parts := strings.SplitN(string(v), "/", 5)
	if len(parts) < 4 || parts[0] != run {
		return "", false
	}
	return strings.Join(parts[:4], "/"), true
}

// --- residency probes (CONTRACTS §9 R3, R4, M1–M3) ---

type probe struct {
	name, want, got string
}

func (p probe) ok() bool { return p.got == p.want }
func (p probe) String() string {
	verdict := "refused as expected"
	if !p.ok() {
		verdict = "UNEXPECTED (" + p.got + ")"
	}
	return fmt.Sprintf("%-46s %s", p.name, verdict)
}

// residencyProbes tries every forbidden path once: data of jurisdiction A at a site of B.
func residencyProbes(ctx context.Context, t *topo.Topology) []probe {
	if len(t.Jurisdictions) < 2 || len(t.Jurisdictions[0].Sites) < 2 {
		return nil
	}
	a, relay, b := t.Jurisdictions[0].Sites[0].Name, t.Jurisdictions[0].Sites[1].Name, t.Jurisdictions[1].Sites[0].Name
	label := t.Jurisdictions[0].Name
	pctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	code := func(err error) string {
		var e *api.Error
		if errors.As(err, &e) {
			return e.Code
		}
		if err == nil {
			return "accepted"
		}
		return err.Error()
	}
	var out []probe
	ca, _ := sdk.New(t, a)
	ca.Pin = b
	_, err := ca.Produce(pctx, "payments", label, nil, []byte("probe"))
	out = append(out, probe{fmt.Sprintf("R3 %s data produced at %s", label, b), api.ErrResidencyDenied, code(err)})
	cb, _ := sdk.New(t, b)
	cb.Pin = a
	_, err = cb.Fetch(pctx, "payments", label, 0, 0, 1)
	out = append(out, probe{fmt.Sprintf("R4 %s data read by a client at %s", label, b), api.ErrResidencyDenied, code(err)})
	for _, h := range []struct {
		name, via, want string
		bypass          bool
	}{
		{fmt.Sprintf("M1 %s→%s carrying %s data", a, b, label), "", "sender", false},
		{fmt.Sprintf("M2 %s→%s→%s, sender check skipped", a, relay, b), relay, "relay", true},
		{fmt.Sprintf("M3 %s→%s, sender check skipped", a, b), "", "receiver", true},
	} {
		var resp api.HopResponse
		got := "error"
		if err := sdk.Hop(pctx, t.Site(a).API, api.HopRequest{Dst: b, Via: h.via, Label: label, Bypass: h.bypass}, &resp); err == nil {
			got = resp.RefusedBy
			if got == "" {
				got = "accepted"
			}
		}
		out = append(out, probe{h.name, h.want, got})
	}
	return out
}

// --- scenarios (PLAN 3.3) ---

func scenarios(t *topo.Topology) map[string][]step {
	j0, j1 := t.Jurisdictions[0], t.Jurisdictions[len(t.Jurisdictions)-1]
	if len(t.Jurisdictions) > 1 {
		j1 = t.Jurisdictions[1]
	}
	set := func(f api.Faults) func(context.Context) (string, error) {
		return func(ctx context.Context) (string, error) {
			if failed := sdk.SetFaults(ctx, t, f); len(failed) > 0 {
				return "", fmt.Errorf("%d brokers unreachable", len(failed))
			}
			return describe(f), nil
		}
	}
	slow := api.LinkFault{A: j0.Sites[0].Name, B: j0.Sites[1].Name, DelayMS: 300, LossPct: 5}
	downBusiest := func(j string, keep api.Faults) func(context.Context) (string, error) {
		return func(ctx context.Context) (string, error) {
			site := busiest(ctx, t, j)
			f := keep
			f.Down = []string{site}
			return set(f)(ctx)
		}
	}
	brownout := func(ctx context.Context) (string, error) {
		site := busiest(ctx, t, j0.Name)
		var f api.Faults
		for _, peer := range t.Sites(j0.Name) {
			if peer != site {
				f.Links = append(f.Links, api.LinkFault{A: site, B: peer, DelayMS: 200}) // within the leader lease, D18
			}
		}
		return set(f)(ctx)
	}
	blackout := func(ctx context.Context) (string, error) {
		f, err := sdk.Faults(ctx, t)
		if err != nil || len(f.Links) == 0 {
			return "", fmt.Errorf("no browned-out site to take down")
		}
		f.Down = []string{f.Links[0].A}
		return set(f)(ctx)
	}
	clear := set(api.Faults{})
	return map[string][]step{
		"none":      nil,
		"slow-link": {{8 * time.Second, "slow link", set(api.Faults{Links: []api.LinkFault{slow}})}, {23 * time.Second, "heal", clear}},
		"site-down": {{8 * time.Second, "site down", downBusiest(j1.Name, api.Faults{})}, {20 * time.Second, "heal", clear}},
		"jurisdiction-down": {{8 * time.Second, "every " + j1.Name + " site down", set(api.Faults{Down: t.Sites(j1.Name)})},
			{20 * time.Second, "heal", clear}},
		"brownout": {{8 * time.Second, "brownout of the busiest " + j0.Name + " leader site", brownout},
			{20 * time.Second, "blackout of the same site", blackout}, {32 * time.Second, "heal", clear}},
		"demo": {{8 * time.Second, "slow link", set(api.Faults{Links: []api.LinkFault{slow}})},
			{20 * time.Second, "site down, slow link kept", downBusiest(j1.Name, api.Faults{Links: []api.LinkFault{slow}})},
			{32 * time.Second, "heal", clear}},
	}
}

// busiest is the site leading the most partitions of jurisdiction j (first in file order on ties).
func busiest(ctx context.Context, t *topo.Topology, j string) string {
	leads := map[string]int{}
	for _, s := range sdk.States(ctx, t) {
		for _, g := range s.State.Groups {
			if g.Role == "leader" && t.Allowed(j, s.Site) {
				leads[s.Site]++
			}
		}
	}
	best := t.Sites(j)[0]
	for _, s := range t.Sites(j) {
		if leads[s] > leads[best] {
			best = s
		}
	}
	return best
}

func describe(f api.Faults) string {
	if len(f.Links) == 0 && len(f.Down) == 0 {
		return "no faults"
	}
	var parts []string
	for _, l := range f.Links {
		parts = append(parts, fmt.Sprintf("%s⇄%s +%g ms %g%% loss", l.A, l.B, l.DelayMS, l.LossPct))
	}
	if len(f.Down) > 0 {
		parts = append(parts, "down "+strings.Join(f.Down, ","))
	}
	return strings.Join(parts, "; ")
}

// --- verdict ---

func report(t *topo.Topology, acked map[string]ack, unknown map[string]bool, found map[string][]int64,
	all []*partStats, probes []probe, states []sdk.SiteState, maxPause time.Duration, started time.Time) {
	var lost, dups, wrongOffset, phantom []string
	for tag, a := range acked {
		offs := found[tag]
		switch {
		case len(offs) == 0:
			lost = append(lost, tag)
		case len(offs) > 1:
			dups = append(dups, tag)
		case a.offset >= 0 && offs[0] != a.offset:
			wrongOffset = append(wrongOffset, tag)
		}
	}
	for tag, offs := range found {
		if _, ok := acked[tag]; !ok && !unknown[tag] {
			phantom = append(phantom, tag)
		}
		if _, ok := acked[tag]; !ok && len(offs) > 1 {
			dups = append(dups, tag)
		}
	}
	// Order: each producer's records sit at increasing offsets in send order.
	type key struct{ site, p string }
	seqs := map[key][][2]int64{} // (seq, offset)
	for tag, offs := range found {
		parts := strings.Split(tag, "/")
		seq, _ := strconv.ParseInt(parts[3], 10, 64)
		k := key{parts[1], parts[2]}
		seqs[k] = append(seqs[k], [2]int64{seq, offs[0]})
	}
	var disorder []string
	for k, xs := range seqs {
		sort.Slice(xs, func(i, j int) bool { return xs[i][0] < xs[j][0] })
		for i := 1; i < len(xs); i++ {
			if xs[i][1] <= xs[i-1][1] {
				disorder = append(disorder, fmt.Sprintf("%s/%s seq %d", k.site, k.p, xs[i][0]))
				break
			}
		}
	}
	var leak int64
	unreachable := 0
	for _, s := range states {
		if s.Err != nil {
			unreachable++
			continue
		}
		for label, n := range s.State.Counters.StoredBytesByLabel {
			if label != t.Site(s.Site).Jurisdiction {
				leak += n
			}
		}
	}
	var worst time.Duration
	var worstID string
	var worstAt time.Time
	for _, st := range all {
		st.mu.Lock()
		if st.longest > worst {
			worst, worstID, worstAt = st.longest, st.id, st.longestAt
		}
		st.mu.Unlock()
	}
	probesOK := true
	var probeNames []string
	for _, p := range probes {
		probesOK = probesOK && p.ok()
		probeNames = append(probeNames, strings.Fields(p.name)[0])
	}

	w := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
	pass := true
	row := func(ok bool, name, detail string) {
		verdict := "PASS"
		if !ok {
			verdict, pass = "FAIL", false
		}
		fmt.Fprintf(w, "%s\t%s\t%s\n", name, verdict, detail)
	}
	fmt.Println()
	fmt.Fprintln(w, "PROPERTY\tRESULT\tDETAIL")
	row(len(lost) == 0, "acknowledged writes are stored", fmt.Sprintf("%d of %d%s", len(acked)-len(lost), len(acked), sample(lost)))
	row(len(dups) == 0, "no duplicates", fmt.Sprintf("%d duplicated%s", len(dups), sample(dups)))
	row(len(wrongOffset) == 0, "acks report the stored offset", fmt.Sprintf("%d mismatches%s", len(wrongOffset), sample(wrongOffset)))
	row(len(phantom) == 0, "nothing stored that was never sent", fmt.Sprintf("%d phantom records%s", len(phantom), sample(phantom)))
	row(len(disorder) == 0, "per-producer order", fmt.Sprintf("%d producers out of order%s", len(disorder), sample(disorder)))
	row(leak == 0 && unreachable == 0, "residency matrix", fmt.Sprintf("%d bytes outside their jurisdiction, %d brokers unreachable", leak, unreachable))
	row(probesOK && len(probes) > 0, "forbidden paths refused", fmt.Sprintf("%s refused where expected", strings.Join(probeNames, ", ")))
	row(worst <= maxPause, "longest write pause", fmt.Sprintf("%.2fs (%s, ended at t=%.1fs), limit %v", worst.Seconds(), worstID, worstAt.Sub(started).Seconds(), maxPause))
	fmt.Fprintf(w, "unknown outcomes\t-\t%d sends timed out or were cut short; excluded from the loss check\n", len(unknown))
	w.Flush()
	if pass {
		fmt.Println("\nVERDICT: PASS")
		return
	}
	fmt.Println("\nVERDICT: FAIL")
	os.Exit(1)
}

func sample(xs []string) string {
	if len(xs) == 0 {
		return ""
	}
	slices.Sort(xs)
	return " (e.g. " + strings.Join(xs[:min(3, len(xs))], ", ") + ")"
}
