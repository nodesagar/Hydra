// Package observer serves the live dashboard (docs/CONTRACTS.md §3, §9): it polls
// every broker's management plane, derives what the demo shows (routes, residency
// matrix, leaders, replica lag, write pauses) and fans fault changes out to all brokers.
package observer

import (
	"context"
	_ "embed"
	"encoding/json"
	"net/http"
	"sync"
	"time"

	"hydra/internal/api"
	"hydra/internal/sdk"
	"hydra/internal/topo"
)

//go:embed web/index.html
var index []byte

const (
	pollEvery   = 500 * time.Millisecond
	pauseWindow = 60 * time.Second // the dashboard shows the worst pause of the last minute
)

// View is GET /api/state: everything the dashboard draws.
type View struct {
	NowMS         int64              `json:"now_ms"`
	Jurisdictions []JurisdictionView `json:"jurisdictions"`
	Baseline      map[string]float64 `json:"baseline_rtt"` // "a/b" -> simulated RTT, same-jurisdiction pairs
	Sites         []SiteView         `json:"sites"`
	Partitions    []PartitionView    `json:"partitions"`
	Residency     ResidencyView      `json:"residency"`
	Faults        api.Faults         `json:"faults"`
}

type JurisdictionView struct {
	Name  string   `json:"name"`
	Sites []string `json:"sites"`
}

type SiteView struct {
	Site         string                   `json:"site"`
	City         string                   `json:"city"`
	Jurisdiction string                   `json:"jurisdiction"`
	Reachable    bool                     `json:"reachable"`
	Down         bool                     `json:"down"`
	Leads        int                      `json:"leads"`
	Links        map[string]api.LinkState `json:"links"`
	Counters     api.Counters             `json:"counters"`
}

type PartitionView struct {
	ID           string             `json:"id"`
	Jurisdiction string             `json:"jurisdiction"`
	Leader       string             `json:"leader"` // "" while no reachable replica leads
	Term         uint64             `json:"term"`
	LogEnd       int64              `json:"log_end"`
	Lag          map[string]int64   `json:"lag"` // follower -> entries behind the leader's commit index
	LastWriteMS  int64              `json:"last_write_ms"`
	WorstPauseMS int64              `json:"worst_pause_ms"` // longest pause that ended within pauseWindow
	Pauses       []api.Pause        `json:"pauses"`
	Scores       map[string]float64 `json:"scores"` // the leader's placement scores (CONTRACTS §6.4)
}

// ResidencyView is the residency matrix (invariants R1–R3) plus refusal totals.
type ResidencyView struct {
	Labels     []string                    `json:"labels"`
	Bytes      map[string]map[string]int64 `json:"bytes"`      // site -> label -> stored bytes
	Violations int64                       `json:"violations"` // bytes stored outside their jurisdiction
	Denied     int64                       `json:"denied"`     // API refusals (R3, R4)
	Blocked    int64                       `json:"blocked"`    // mesh refusals (M1–M3)
	Relayed    int64                       `json:"relayed"`
}

type Observer struct {
	t    *topo.Topology
	mu   sync.Mutex
	view View
}

func New(t *topo.Topology) *Observer { return &Observer{t: t} }

// Run polls the brokers and serves the dashboard on addr until the server fails.
func (o *Observer) Run(addr string) error {
	go o.poll()
	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Write(index)
	})
	mux.HandleFunc("GET /api/state", func(w http.ResponseWriter, r *http.Request) {
		o.mu.Lock()
		v := o.view
		o.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(v)
	})
	mux.HandleFunc("POST /api/faults", func(w http.ResponseWriter, r *http.Request) {
		var f api.Faults
		if err := json.NewDecoder(r.Body).Decode(&f); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
		defer cancel()
		failed := map[string]string{}
		for site, err := range sdk.SetFaults(ctx, o.t, f) {
			failed[site] = err.Error()
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{"failed": failed})
	})
	return http.ListenAndServe(addr, mux)
}

func (o *Observer) poll() {
	for {
		ctx, cancel := context.WithTimeout(context.Background(), 900*time.Millisecond)
		states := sdk.States(ctx, o.t)
		faults, _ := sdk.Faults(ctx, o.t)
		v := o.derive(states, faults, time.Now())
		cancel()
		o.mu.Lock()
		o.view = v
		o.mu.Unlock()
		time.Sleep(pollEvery)
	}
}

// derive turns raw broker states into the dashboard view. Pure, so it is easy to test.
func (o *Observer) derive(states []sdk.SiteState, faults api.Faults, now time.Time) View {
	v := View{NowMS: now.UnixMilli(), Baseline: map[string]float64{}, Faults: faults}
	v.Residency.Bytes = map[string]map[string]int64{}
	for _, j := range o.t.Jurisdictions {
		v.Jurisdictions = append(v.Jurisdictions, JurisdictionView{Name: j.Name, Sites: o.t.Sites(j.Name)})
		v.Residency.Labels = append(v.Residency.Labels, j.Name)
		for i, a := range j.Sites {
			for _, b := range j.Sites[i+1:] {
				v.Baseline[a.Name+"/"+b.Name] = o.t.RTT(a.Name, b.Name)
			}
		}
	}

	type replica struct {
		site string
		g    api.GroupState
	}
	byID := map[string][]replica{}
	var ids []string
	for _, s := range states {
		site := o.t.Site(s.Site)
		sv := SiteView{Site: s.Site, City: site.City, Jurisdiction: site.Jurisdiction, Reachable: s.Err == nil}
		if s.Err == nil {
			st := s.State
			sv.Down, sv.Links, sv.Counters = st.Down, st.Links, st.Counters
			for _, g := range st.Groups {
				if g.Role == "leader" {
					sv.Leads++
				}
				if byID[g.ID] == nil {
					ids = append(ids, g.ID)
				}
				byID[g.ID] = append(byID[g.ID], replica{s.Site, g})
			}
			v.Residency.Bytes[s.Site] = st.Counters.StoredBytesByLabel
			for label, n := range st.Counters.StoredBytesByLabel {
				if label != site.Jurisdiction {
					v.Residency.Violations += n
				}
			}
			v.Residency.Denied += st.Counters.ResidencyDenied
			v.Residency.Blocked += st.Counters.FirewallBlocked
			v.Residency.Relayed += st.Counters.RelayedStreams
		}
		v.Sites = append(v.Sites, sv)
	}

	for _, id := range ids {
		reps := byID[id]
		pv := PartitionView{ID: id, Jurisdiction: o.t.Site(reps[0].site).Jurisdiction, Lag: map[string]int64{}}
		var lead *replica
		for i, r := range reps {
			// A cut-off old leader may still claim the role for a moment: trust the highest term.
			if r.g.Role == "leader" && (lead == nil || r.g.Term > lead.g.Term) {
				lead = &reps[i]
			}
			pv.LastWriteMS = max(pv.LastWriteMS, r.g.LastWriteMS)
			if len(r.g.Pauses) > len(pv.Pauses) {
				pv.Pauses = r.g.Pauses
			}
		}
		if lead != nil {
			pv.Leader, pv.Term, pv.LogEnd, pv.Scores = lead.site, lead.g.Term, lead.g.LogEndOffset, lead.g.Scores
			for _, r := range reps {
				if r.site != lead.site {
					pv.Lag[r.site] = max(0, int64(lead.g.CommitIndex)-int64(r.g.AppliedIndex))
				}
			}
		}
		for _, p := range pv.Pauses {
			if now.UnixMilli()-p.EndMS <= pauseWindow.Milliseconds() {
				pv.WorstPauseMS = max(pv.WorstPauseMS, p.GapMS)
			}
		}
		v.Partitions = append(v.Partitions, pv)
	}
	return v
}
