package observer

import (
	"errors"
	"testing"
	"time"

	"hydra/internal/api"
	"hydra/internal/sdk"
	"hydra/internal/testkit"
)

func TestDerive(t *testing.T) {
	tp := testkit.Topology(t, `{"EU/EU":4,"US/US":4,"EU/US":30}`, `[{"name":"payments","partitions":1}]`,
		testkit.Juris{Name: "EU", Sites: []string{"eu-a", "eu-b", "eu-c"}}, testkit.Juris{Name: "US", Sites: []string{"us-a"}})
	now := time.UnixMilli(100_000)
	group := func(role string, term, commit, applied uint64, pauses ...api.Pause) []api.GroupState {
		return []api.GroupState{{ID: "payments.EU.0", Role: role, Term: term, CommitIndex: commit, AppliedIndex: applied, LastWriteMS: 99_900, Pauses: pauses}}
	}
	states := []sdk.SiteState{
		// eu-a was cut off and still believes it leads term 2; eu-b leads term 3.
		{Site: "eu-a", State: api.State{Groups: group("leader", 2, 40, 40), Counters: api.Counters{StoredBytesByLabel: map[string]int64{"EU": 100}}}},
		{Site: "eu-b", State: api.State{Groups: group("leader", 3, 50, 50, api.Pause{EndMS: 95_000, GapMS: 2_100}, api.Pause{EndMS: 10_000, GapMS: 9_000}),
			Counters: api.Counters{StoredBytesByLabel: map[string]int64{"EU": 100}, ResidencyDenied: 2}}},
		{Site: "eu-c", State: api.State{Groups: group("follower", 3, 50, 47), Counters: api.Counters{StoredBytesByLabel: map[string]int64{"EU": 90, "US": 7}, FirewallBlocked: 1}}},
		{Site: "us-a", Err: errors.New("connection refused")},
	}
	v := New(tp).derive(states, api.Faults{}, now)

	p := v.Partitions[0]
	if p.Leader != "eu-b" || p.Term != 3 {
		t.Errorf("leader = %s term %d, want eu-b term 3 (highest term wins)", p.Leader, p.Term)
	}
	if p.Lag["eu-c"] != 3 || p.Lag["eu-a"] != 10 {
		t.Errorf("lag = %v, want eu-c 3, eu-a 10", p.Lag)
	}
	if p.WorstPauseMS != 2_100 {
		t.Errorf("worst pause = %d, want 2100 (the 9 s pause is older than the window)", p.WorstPauseMS)
	}
	if r := v.Residency; r.Violations != 7 || r.Denied != 2 || r.Blocked != 1 {
		t.Errorf("residency = %+v, want 7 violating bytes (US data at eu-c), 2 denied, 1 blocked", r)
	}
	if s := v.Sites[3]; s.Reachable || s.Site != "us-a" {
		t.Errorf("us-a = %+v, want unreachable", s)
	}
	if v.Baseline["eu-a/eu-b"] != 4 {
		t.Errorf("baseline = %v", v.Baseline)
	}
}
