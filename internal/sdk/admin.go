package sdk

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
	"time"

	"hydra/internal/api"
	"hydra/internal/topo"
)

// Management-plane helpers shared by the CLI and the observer (CONTRACTS §4.3.6–4.3.7, §8).
// These endpoints stay reachable on a down site, so the observer can show and heal it.

var admin = &http.Client{Timeout: 3 * time.Second}

// SiteState is one broker's GET /v1/state, or why it could not be read.
type SiteState struct {
	Site  string
	State api.State
	Err   error
}

// States reads every broker's state concurrently, in topology order.
func States(ctx context.Context, t *topo.Topology) []SiteState {
	sites := t.AllSites()
	out := make([]SiteState, len(sites))
	var wg sync.WaitGroup
	for i, s := range sites {
		wg.Add(1)
		go func() {
			defer wg.Done()
			out[i] = SiteState{Site: s.Name}
			out[i].Err = adminDo(ctx, http.MethodGet, "http://"+s.API+"/v1/state", nil, &out[i].State)
		}()
	}
	wg.Wait()
	return out
}

// SetFaults replaces the fault state on every broker. It returns the brokers it could not update.
func SetFaults(ctx context.Context, t *topo.Topology, f api.Faults) map[string]error {
	body, _ := json.Marshal(f)
	var mu sync.Mutex
	failed := map[string]error{}
	var wg sync.WaitGroup
	for _, s := range t.AllSites() {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := adminDo(ctx, http.MethodPost, "http://"+s.API+"/v1/faults", body, nil); err != nil {
				mu.Lock()
				failed[s.Name] = err
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	return failed
}

// Faults reads the fault state from the first broker that answers.
func Faults(ctx context.Context, t *topo.Topology) (api.Faults, error) {
	var f api.Faults
	var err error
	for _, s := range t.AllSites() {
		if err = adminDo(ctx, http.MethodGet, "http://"+s.API+"/v1/faults", nil, &f); err == nil {
			return f, nil
		}
	}
	return f, err
}

// Hop asks the broker at addr to try one mesh hop (POST /v1/debug/hop).
func Hop(ctx context.Context, addr string, req api.HopRequest, out *api.HopResponse) error {
	body, _ := json.Marshal(req)
	return adminDo(ctx, http.MethodPost, "http://"+addr+"/v1/debug/hop", body, out)
}

func adminDo(ctx context.Context, method, url string, body []byte, out any) error {
	req, err := http.NewRequestWithContext(ctx, method, url, bytes.NewReader(body))
	if err != nil {
		return err
	}
	resp, err := admin.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		var e api.Error
		json.NewDecoder(resp.Body).Decode(&e)
		return fmt.Errorf("%s: %s %s", resp.Status, e.Code, e.Message)
	}
	if out == nil {
		return nil
	}
	return json.NewDecoder(resp.Body).Decode(out)
}
