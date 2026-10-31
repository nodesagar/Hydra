package broker

import (
	"bytes"
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"hydra/internal/api"
	"hydra/internal/testkit"
)

// With producers at us-a, a partition led from the far side (us-c) moves its leadership to us-a:
// score(us-a) = 0 + 25 ms to its fastest follower, score(us-c) = 65 ms from us-a + 40 ms = 105 ms.
func TestPlacementMovesLeaderToProducers(t *testing.T) {
	every, cooldown, minProduces := placeEvery, placeCooldown, placeMinProduces
	t.Cleanup(func() { placeEvery, placeCooldown, placeMinProduces = every, cooldown, minProduces }) // after the brokers stop
	placeEvery, placeCooldown, placeMinProduces = 300*time.Millisecond, time.Second, 1               // faster rounds

	tp := testkit.Topology(t, `{"us-a/us-b":25,"us-a/us-c":65,"us-b/us-c":40}`, `[{"name":"payments","partitions":1}]`,
		testkit.Juris{Name: "US", Sites: []string{"us-a", "us-b", "us-c"}})
	bs := startBrokers(t, tp, "US")
	const pid = "payments.US.0"
	leader := func() string { return bs["us-b"].groups[pid].leader() }
	testkit.Eventually(t, "a leader", 5*time.Second, func() bool { return leader() != "" })
	if l := leader(); l != "us-c" { // start from the worst place for a producer at us-a
		if err := bs[l].groups[pid].raft.LeadershipTransferToServer("us-c", "us-c").Error(); err != nil {
			t.Fatal(err)
		}
	}
	testkit.Eventually(t, "us-c to lead", 5*time.Second, func() bool { return leader() == "us-c" })

	stop := make(chan struct{})
	defer close(stop)
	go func() { // a producer at us-a, writing through its own site's broker
		url := "http://" + tp.Site("us-a").API + "/v1/produce"
		for seq := int64(0); ; seq++ {
			select {
			case <-stop:
				return
			default:
			}
			body, _ := json.Marshal(api.ProduceRequest{Topic: "payments", Label: "US", ProducerID: "p", BaseSeq: seq, Records: []api.Record{{Value: []byte("v")}}})
			req, _ := http.NewRequest(http.MethodPost, url, bytes.NewReader(body))
			req.Header.Set(api.HeaderClientSite, "us-a")
			if resp, err := http.DefaultClient.Do(req); err == nil {
				resp.Body.Close()
			}
			time.Sleep(20 * time.Millisecond)
		}
	}()

	testkit.Eventually(t, "leadership to move next to the producer", 15*time.Second, func() bool {
		return leader() == "us-a"
	})
	if n := bs["us-c"].transfers.Load(); n != 1 {
		t.Errorf("us-c handed leadership off %d times, want 1", n)
	}
	testkit.Eventually(t, "us-a to score itself best", 5*time.Second, func() bool {
		sc := bs["us-a"].groups[pid].state().Scores
		return sc["us-a"] > 0 && sc["us-a"] < sc["us-b"] && sc["us-b"] < sc["us-c"]
	})
	t.Logf("scores at us-a: %v", bs["us-a"].groups[pid].state().Scores)
	time.Sleep(2 * time.Second) // stays put: no move away from the best place
	if l := leader(); l != "us-a" {
		t.Errorf("leader moved on to %s", l)
	}
}
