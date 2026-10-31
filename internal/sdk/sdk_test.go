package sdk

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/hashicorp/go-hclog"

	"hydra/internal/api"
	"hydra/internal/broker"
	"hydra/internal/testkit"
	"hydra/internal/topo"
)

func startEU(t *testing.T) (*topo.Topology, map[string]*broker.Broker) {
	tp := testkit.Topology(t, `{"EU/EU":4,"US/US":4,"EU/US":30}`, `[{"name":"payments","partitions":2}]`,
		testkit.Juris{Name: "EU", Sites: []string{"eu-a", "eu-b", "eu-c"}}, testkit.Juris{Name: "US", Sites: []string{"us-a"}})
	dir := t.TempDir()
	bs := map[string]*broker.Broker{}
	for _, s := range tp.Sites("EU") {
		b, err := broker.New(tp, s, dir, hclog.NewNullLogger())
		if err != nil {
			t.Fatal(err)
		}
		if err := b.Start(); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(b.Close)
		bs[s] = b
	}
	return tp, bs
}

func leaderOf(t *testing.T, tp *topo.Topology, site, id string) string {
	resp, err := http.Get("http://" + tp.Site(site).API + "/v1/metadata")
	if err != nil {
		return ""
	}
	defer resp.Body.Close()
	var md api.MetadataResponse
	json.NewDecoder(resp.Body).Decode(&md)
	for _, p := range md.Partitions {
		if p.ID == id {
			return p.Leader
		}
	}
	return ""
}

func TestProduceRidesThroughFailoverExactlyOnce(t *testing.T) {
	tp, bs := startEU(t)
	c, err := New(tp, "eu-b")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	produce := func(from, to int) {
		for i := from; i < to; i++ {
			if _, err := c.Produce(ctx, "payments", "EU", []byte(fmt.Sprintf("user-%d", i)), []byte(fmt.Sprint(i))); err != nil {
				t.Fatalf("record %d: %v", i, err)
			}
		}
	}

	produce(0, 20)
	var victim string
	testkit.Eventually(t, "a leader for payments.EU.0", 5*time.Second, func() bool {
		victim = leaderOf(t, tp, "eu-c", "payments.EU.0")
		return victim != ""
	})
	bs[victim].Close()
	produce(20, 40) // the SDK must hide the failover: no error reaches the application

	// Exactly once: 40 acknowledged records, 40 stored, no duplicates, contiguous offsets.
	testkit.Eventually(t, "all 40 records readable", 10*time.Second, func() bool {
		seen := map[string]bool{}
		for p := range 2 {
			fr, err := c.Fetch(ctx, "payments", "EU", p, 0, 1000)
			if err != nil {
				return false
			}
			for i, r := range fr.Records {
				if r.Offset != int64(i) || seen[string(r.Value)] {
					t.Fatalf("partition %d: offset %d at position %d, duplicate=%v", p, r.Offset, i, seen[string(r.Value)])
				}
				seen[string(r.Value)] = true
			}
		}
		return len(seen) == 40
	})

	// Commit and read back a consumer offset.
	if err := c.Commit(ctx, "billing", "payments", "EU", 0, 5); err != nil {
		t.Fatal(err)
	}
	testkit.Eventually(t, "committed offset 5", 5*time.Second, func() bool {
		o, err := c.Committed(ctx, "billing", "payments", "EU", 0)
		return err == nil && o == 5
	})

	// R4 fails closed in the SDK: a US client cannot even ask for EU data.
	us, _ := New(tp, "us-a")
	var e *api.Error
	if _, err := us.Fetch(ctx, "payments", "EU", 0, 0, 10); !errors.As(err, &e) || e.Code != api.ErrResidencyDenied {
		t.Errorf("EU read from us-a: %v", err)
	}
}

// A client whose own site's broker sits behind slow links hedges to a healthy broker of the same
// jurisdiction: writes stay fast and are still stored exactly once.
func TestHedgingAroundASlowEntryBroker(t *testing.T) {
	tp, _ := startEU(t)
	var leader string
	testkit.Eventually(t, "a leader for payments.EU.0", 5*time.Second, func() bool {
		leader = leaderOf(t, tp, "eu-a", "payments.EU.0")
		return leader != "" && leaderOf(t, tp, "eu-b", "payments.EU.0") == leader && leaderOf(t, tp, "eu-c", "payments.EU.0") == leader
	})
	var slow string // a follower site: everything it forwards crosses its slow links
	var faults api.Faults
	for _, s := range tp.Sites("EU") {
		if slow == "" && s != leader {
			slow = s
		}
	}
	for _, s := range tp.Sites("EU") {
		if s != slow {
			faults.Links = append(faults.Links, api.LinkFault{A: slow, B: s, DelayMS: 300})
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for site, err := range SetFaults(ctx, tp, faults) {
		if tp.Allowed("EU", site) { // us-a is not running in this test
			t.Fatalf("set faults at %s: %v", site, err)
		}
	}

	c, _ := New(tp, slow)
	var took []time.Duration
	for i := range 20 {
		start := time.Now()
		if _, err := c.Send(ctx, "payments", "EU", 0, []api.Record{{Value: []byte(fmt.Sprint("h", i))}}); err != nil {
			t.Fatal(err)
		}
		took = append(took, time.Since(start))
	}
	slices.Sort(took)
	t.Logf("client at %s (links +300 ms each way), leader %s: median write %v, slowest %v", slow, leader, took[10].Round(time.Millisecond), took[19].Round(time.Millisecond))
	if took[10] > 150*time.Millisecond {
		t.Errorf("median write took %v; without hedging every write pays about 600 ms", took[10])
	}

	other, _ := New(tp, leader) // read where replication is fast
	testkit.Eventually(t, "20 records stored once each", 10*time.Second, func() bool {
		fr, err := other.Fetch(ctx, "payments", "EU", 0, 0, 1000)
		if err != nil {
			return false
		}
		seen := map[string]int{}
		for _, r := range fr.Records {
			seen[string(r.Value)]++
		}
		for v, n := range seen {
			if n > 1 {
				t.Fatalf("%s stored %d times", v, n)
			}
		}
		return len(seen) == 20
	})
}

// With every EU broker down, an EU client keeps accepting writes into its local spool, then
// drains them in order once the brokers return. A US client never spools EU data (R6).
func TestSpoolThroughAJurisdictionOutage(t *testing.T) {
	tp, _ := startEU(t)
	dir := t.TempDir()
	c, _ := New(tp, "eu-a")
	c.Spool = dir
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	send := func(i int) api.ProduceResponse {
		t.Helper()
		r, err := c.Send(ctx, "payments", "EU", 0, []api.Record{{Value: []byte(fmt.Sprint("s", i))}})
		if err != nil {
			t.Fatalf("record %d: %v", i, err)
		}
		return r
	}
	setFaults := func(f api.Faults) {
		for site, err := range SetFaults(ctx, tp, f) {
			if tp.Allowed("EU", site) {
				t.Fatalf("faults at %s: %v", site, err)
			}
		}
	}
	for i := range 5 {
		if r := send(i); r.Spooled {
			t.Fatalf("record %d spooled while the brokers are up", i)
		}
	}

	setFaults(api.Faults{Down: tp.Sites("EU")}) // the whole jurisdiction goes dark
	start := time.Now()
	if r := send(5); !r.Spooled {
		t.Fatalf("record 5 not spooled during the outage: %+v", r)
	}
	t.Logf("first spooled write after %v", time.Since(start).Round(time.Millisecond))
	start = time.Now()
	for i := 6; i < 15; i++ {
		if r := send(i); !r.Spooled {
			t.Fatalf("record %d not spooled behind the earlier ones", i)
		}
	}
	if took := time.Since(start); took > time.Second {
		t.Errorf("9 writes behind a non-empty spool took %v; they should not wait for the brokers", took)
	}
	if files, _ := os.ReadDir(dir); len(files) != 1 || c.SpoolLen() != 10 {
		t.Fatalf("spool holds %d batches in %d files, want 10 in 1", c.SpoolLen(), len(files))
	}

	us, _ := New(tp, "us-a") // outside EU: must fail, never park EU data abroad
	us.Spool = t.TempDir()
	uctx, ucancel := context.WithTimeout(ctx, 3*time.Second)
	if r, err := us.Send(uctx, "payments", "EU", 0, []api.Record{{Value: []byte("x")}}); err == nil || r.Spooled {
		t.Errorf("a US client spooled EU data: %+v, %v", r, err)
	}
	ucancel()

	setFaults(api.Faults{})
	testkit.Eventually(t, "the spool to drain", 20*time.Second, func() bool { return c.SpoolLen() == 0 })
	testkit.Eventually(t, "15 records in order, once each", 10*time.Second, func() bool {
		fr, err := c.Fetch(ctx, "payments", "EU", 0, 0, 1000)
		if err != nil || len(fr.Records) != 15 {
			return false
		}
		for i, r := range fr.Records {
			if string(r.Value) != fmt.Sprint("s", i) {
				t.Fatalf("offset %d holds %q, want s%d", i, r.Value, i)
			}
		}
		return true
	})
	if files, _ := os.ReadDir(dir); len(files) != 0 {
		t.Errorf("spool files left after draining: %d", len(files))
	}
}
