package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"slices"
	"strings"
	"sync"
	"syscall"
	"text/tabwriter"
	"time"

	"hydra/internal/api"
	"hydra/internal/sdk"
	"hydra/internal/topo"
)

// partStats tracks one producer worker: one client site writing to one partition.
type partStats struct {
	id    string // partition id
	label string

	mu        sync.Mutex
	acked     int
	errors    int
	window    []time.Duration // latencies since the last report
	all       []time.Duration
	lastAck   time.Time
	longest   time.Duration // longest gap between consecutive acknowledgments
	longestAt time.Time     // when that gap ended
	sendStart time.Time     // zero when no send is in flight
}

func (s *partStats) begin() {
	s.mu.Lock()
	s.sendStart = time.Now()
	s.mu.Unlock()
}

func (s *partStats) end(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	lat := now.Sub(s.sendStart)
	s.sendStart = time.Time{}
	if err != nil {
		s.errors++
		return
	}
	s.acked++
	s.window = append(s.window, lat)
	s.all = append(s.all, lat)
	if gap := now.Sub(s.lastAck); !s.lastAck.IsZero() && gap > s.longest {
		s.longest, s.longestAt = gap, now
	}
	s.lastAck = now
}

// stalled is how long this partition has gone without an acknowledgment while a send is in flight.
func (s *partStats) stalled(now time.Time) time.Duration {
	if s.sendStart.IsZero() || s.lastAck.IsZero() {
		return 0
	}
	return now.Sub(s.lastAck)
}

// runLoad drives producers at several sites, each writing its own jurisdiction's data,
// and reports throughput, latency and write pauses every second.
func runLoad(args []string) {
	fs, path := flags()
	sitesFlag := fs.String("sites", "", "comma-separated client sites (default: the first site of each jurisdiction)")
	rate := fs.Float64("rate", 10, "records per second to each partition, per client site")
	duration := fs.Duration("duration", 0, "stop after this long (0 = until Ctrl-C)")
	topic := fs.String("topic", "payments", "topic")
	size := fs.Int("size", 64, "value size in bytes")
	fs.Parse(args)
	t := load(*path)
	tp := t.Topic(*topic)
	if tp == nil {
		fatal(fmt.Errorf("unknown topic %q", *topic))
	}
	var sites []string
	if *sitesFlag != "" {
		sites = strings.Split(*sitesFlag, ",")
	} else {
		for _, j := range t.Jurisdictions {
			sites = append(sites, j.Sites[0].Name)
		}
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if *duration > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, *duration)
		defer cancel()
	}

	var all []*partStats
	var wg sync.WaitGroup
	for _, site := range sites {
		c, err := sdk.New(t, site)
		if err != nil {
			fatal(err)
		}
		label := t.Site(site).Jurisdiction
		for p := range tp.Partitions {
			st := &partStats{id: topo.PartitionID{Topic: *topic, Jurisdiction: label, Index: p}.String(), label: label}
			all = append(all, st)
			wg.Add(1)
			go func() {
				defer wg.Done()
				produceLoop(ctx, c, *topic, label, p, site, *rate, *size, "load", st, nil)
			}()
		}
	}
	fmt.Printf("load: %v at %g records/s per partition each; Ctrl-C to stop\n", sites, *rate)

	started := time.Now()
	report := time.NewTicker(time.Second)
	defer report.Stop()
loop:
	for {
		select {
		case <-ctx.Done():
			break loop
		case now := <-report.C:
			fmt.Printf("%4.0fs %s\n", now.Sub(started).Seconds(), window(t, all, now))
		}
	}
	wg.Wait()
	summary(all)
}

// produceLoop sends one record per tick to partition p until ctx ends. Each value starts with
// the tag "<run>/<site>/<p>/<seq>" so a reader can match stored records to sends. onResult, if
// set, hears every outcome; a send cut short by shutdown reports ctx.Err() (outcome unknown).
func produceLoop(ctx context.Context, c *sdk.Client, topic, label string, p int, site string, rate float64, size int,
	run string, st *partStats, onResult func(tag string, resp api.ProduceResponse, err error)) {
	tick := time.NewTicker(time.Duration(float64(time.Second) / rate))
	defer tick.Stop()
	pad := strings.Repeat("x", max(0, size-32))
	for seq := 0; ; seq++ {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
		tag := fmt.Sprintf("%s/%s/%d/%d", run, site, p, seq)
		rec := api.Record{Key: []byte(fmt.Sprintf("%s-%d", site, seq)), Value: []byte(tag + "/" + pad)}
		st.begin()
		sctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		resp, err := c.Send(sctx, topic, label, p, []api.Record{rec})
		cancel()
		if ctx.Err() != nil {
			if onResult != nil {
				onResult(tag, resp, ctx.Err())
			}
			return // shutting down: this send's outcome does not count toward the stats
		}
		st.end(err)
		if onResult != nil {
			onResult(tag, resp, err)
		}
	}
}

// window summarizes the last second per jurisdiction and resets the latency windows.
func window(t *topo.Topology, all []*partStats, now time.Time) string {
	var parts []string
	for _, j := range t.Jurisdictions {
		var lat []time.Duration
		errs := 0
		var worst string
		var worstGap time.Duration
		found := false
		for _, s := range all {
			if s.label != j.Name {
				continue
			}
			found = true
			s.mu.Lock()
			lat = append(lat, s.window...)
			s.window = s.window[:0]
			errs += s.errors
			if g := s.stalled(now); g > worstGap {
				worstGap, worst = g, s.id
			}
			s.mu.Unlock()
		}
		if !found {
			continue
		}
		line := fmt.Sprintf("%s %4d/s p50 %5s p99 %5s err %d", j.Name, len(lat), pct(lat, 50), pct(lat, 99), errs)
		if worstGap > 500*time.Millisecond {
			line += fmt.Sprintf(" STALLED %s %.1fs", worst, worstGap.Seconds())
		}
		parts = append(parts, line)
	}
	return strings.Join(parts, " | ")
}

func summary(all []*partStats) {
	fmt.Println()
	w := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
	fmt.Fprintln(w, "PARTITION\tACKED\tERRORS\tP50\tP99\tLONGEST GAP")
	for _, s := range all {
		s.mu.Lock()
		fmt.Fprintf(w, "%s\t%d\t%d\t%s\t%s\t%.2fs\n", s.id, s.acked, s.errors, pct(s.all, 50), pct(s.all, 99), s.longest.Seconds())
		s.mu.Unlock()
	}
	w.Flush()
}

func pct(d []time.Duration, p int) string {
	if len(d) == 0 {
		return "-"
	}
	s := slices.Clone(d)
	slices.Sort(s)
	return s[min(len(s)-1, len(s)*p/100)].Round(time.Millisecond).String()
}
