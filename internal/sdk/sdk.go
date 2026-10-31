// Package sdk is the Hydra client (docs/CONTRACTS.md §4). It only ever talks to
// brokers of a record's own jurisdiction, keeps one batch in flight per
// partition so retries stay idempotent, hedges slow requests to the next broker,
// and retries UNAVAILABLE with backoff.
package sdk

import (
	"bytes"
	"cmp"
	"context"
	crand "crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"math"
	"math/rand/v2"
	"net/http"
	"slices"
	"sync"
	"time"

	"hydra/internal/api"
	"hydra/internal/topo"
)

const (
	requestTimeout = 4 * time.Second // CONTRACTS §6.1: longer than the broker's 3.5 s forward
	backoffStart   = 50 * time.Millisecond
	backoffCap     = 250 * time.Millisecond // retries stay inside one jurisdiction, so they are cheap

	// Hedging (CONTRACTS §4.2): a request that has not answered within hedgeFactor times its
	// broker's smoothed latency (at least hedgeMin) is also sent to the next broker.
	hedgeFactor = 2
	hedgeMin    = 30 * time.Millisecond
	serviceMS   = 20   // assumed broker work per request, added to the RTT for unknown brokers
	latHalfLife = 10.0 // seconds for a broker's latency estimate to drift back to its baseline
)

// Client acts for one application running at one site.
type Client struct {
	// Pin, when set, sends every request to that one broker and skips the SDK's own
	// residency checks. It is a demo and test hook that shows brokers refuse on their own.
	Pin string

	// Spool, when set to a directory, lets Send park a batch locally when every broker of its
	// jurisdiction has been unreachable for spoolAfter, and drain it later (CONTRACTS §4.4).
	// Only used when this client sits inside the batch's jurisdiction.
	Spool string
	spool spool

	t          *topo.Topology
	site       string
	producerID string
	http       *http.Client

	mu   sync.Mutex
	next map[string]int64       // partition id -> next base sequence
	lock map[string]*sync.Mutex // partition id -> one batch in flight
	lat  map[string]latency     // broker site -> smoothed request latency
}

// latency is a broker's smoothed request latency in ms, and when it was last observed.
type latency struct {
	ms float64
	at time.Time
}

// New returns a client located at site (sent as Hydra-Client-Site).
func New(t *topo.Topology, site string) (*Client, error) {
	if t.Site(site) == nil {
		return nil, fmt.Errorf("sdk: unknown site %q", site)
	}
	id := make([]byte, 8)
	crand.Read(id)
	return &Client{
		t: t, site: site, producerID: hex.EncodeToString(id),
		http: &http.Client{Timeout: requestTimeout, Transport: &http.Transport{MaxIdleConnsPerHost: 16}},
		next: map[string]int64{}, lock: map[string]*sync.Mutex{}, lat: map[string]latency{},
	}, nil
}

// Partition picks the partition for a key inside the label's jurisdiction: FNV-1a of the key, random if no key.
func (c *Client) Partition(topic string, key []byte) (int, error) {
	tp := c.t.Topic(topic)
	if tp == nil {
		return 0, fmt.Errorf("sdk: unknown topic %q", topic)
	}
	if len(key) == 0 {
		return rand.IntN(tp.Partitions), nil
	}
	h := fnv.New32a()
	h.Write(key)
	return int(h.Sum32() % uint32(tp.Partitions)), nil
}

// Produce writes one record; the key picks the partition.
func (c *Client) Produce(ctx context.Context, topic, label string, key, value []byte) (api.ProduceResponse, error) {
	p, err := c.Partition(topic, key)
	if err != nil {
		return api.ProduceResponse{}, err
	}
	return c.Send(ctx, topic, label, p, []api.Record{{Key: key, Value: value}})
}

// Send writes a batch to one partition and retries until ctx ends. Retries reuse the
// batch's sequence number, so the broker stores it once (CONTRACTS §6.3). After an
// error the outcome is unknown: the batch may or may not have been stored.
func (c *Client) Send(ctx context.Context, topic, label string, partition int, recs []api.Record) (api.ProduceResponse, error) {
	id := topo.PartitionID{Topic: topic, Jurisdiction: label, Index: partition}.String()
	c.mu.Lock()
	l := c.lock[id]
	if l == nil {
		l = &sync.Mutex{}
		c.lock[id] = l
	}
	c.mu.Unlock()

	l.Lock()
	defer l.Unlock()
	c.mu.Lock()
	seq := c.next[id]
	c.next[id] = seq + int64(len(recs)) // advance even on failure, so a new batch never reuses this sequence
	c.mu.Unlock()

	req := api.ProduceRequest{Topic: topic, Label: label, Partition: partition, ProducerID: c.producerID, BaseSeq: seq, Records: recs}
	canSpool := c.Spool != "" && c.t.Allowed(label, c.site) // R6: never spool another jurisdiction's data
	if canSpool && c.spool.queued(id) > 0 {
		return c.enqueue(id, req) // keep order: later batches wait behind spooled ones
	}
	sctx := ctx
	if canSpool {
		var cancel context.CancelFunc
		sctx, cancel = context.WithTimeout(ctx, spoolAfter)
		defer cancel()
	}
	var resp api.ProduceResponse
	err := c.do(sctx, label, "/v1/produce", req, &resp)
	if err != nil && canSpool && ctx.Err() == nil && errors.Is(err, context.DeadlineExceeded) {
		return c.enqueue(id, req) // the whole jurisdiction has been unreachable for spoolAfter
	}
	return resp, err
}

// Fetch reads committed records from the nearest replica of the label's jurisdiction.
func (c *Client) Fetch(ctx context.Context, topic, label string, partition int, offset int64, max int) (api.FetchResponse, error) {
	var resp api.FetchResponse
	if err := c.readCheck(label); err != nil {
		return resp, err
	}
	req := api.FetchRequest{Topic: topic, Label: label, Partition: partition, Offset: offset, Max: max}
	return resp, c.do(ctx, label, "/v1/fetch", req, &resp)
}

// Commit stores a consumer group's next offset for a partition.
func (c *Client) Commit(ctx context.Context, group, topic, label string, partition int, offset int64) error {
	if err := c.readCheck(label); err != nil {
		return err
	}
	req := api.CommitRequest{Group: group, Topic: topic, Label: label, Partition: partition, Offset: offset}
	return c.do(ctx, label, "/v1/commit", req, nil)
}

// Committed returns a group's committed offset for a partition, -1 if none.
func (c *Client) Committed(ctx context.Context, group, topic, label string, partition int) (int64, error) {
	var resp api.OffsetsResponse
	if err := c.readCheck(label); err != nil {
		return 0, err
	}
	req := api.OffsetsRequest{Group: group, Topic: topic, Label: label, Partition: partition}
	return resp.Offset, c.do(ctx, label, "/v1/offsets", req, &resp)
}

// readCheck fails closed before any network call when this client may not read the label (R4).
func (c *Client) readCheck(label string) error {
	if c.Pin == "" && !c.t.Allowed(label, c.site) {
		return &api.Error{Code: api.ErrResidencyDenied, Message: fmt.Sprintf("%s data may not be read from %s", label, c.site)}
	}
	return nil
}

// brokers lists the label's sites, fastest first by smoothed latency (nearest first while
// nothing is measured). The SDK never contacts any other site.
func (c *Client) brokers(label string) []string {
	sites := slices.Clone(c.t.Sites(label))
	c.mu.Lock()
	defer c.mu.Unlock()
	slices.SortStableFunc(sites, func(a, b string) int { return cmp.Compare(c.latencyLocked(a), c.latencyLocked(b)) })
	return sites
}

// latencyLocked is a broker's expected request latency in ms. A measurement drifts back to the
// broker's baseline (RTT plus serviceMS) with a 10 s half-life, so a broker that was slow once
// is tried again later.
func (c *Client) latencyLocked(site string) float64 {
	base := c.t.RTT(c.site, site) + serviceMS
	l, ok := c.lat[site]
	if !ok {
		return base
	}
	return base + (l.ms-base)*math.Pow(0.5, time.Since(l.at).Seconds()/latHalfLife)
}

// observe folds one request's latency into the broker's estimate.
func (c *Client) observe(site string, took time.Duration) {
	ms := float64(took.Microseconds()) / 1000
	c.mu.Lock()
	defer c.mu.Unlock()
	c.lat[site] = latency{ms: 0.7*c.latencyLocked(site) + 0.3*ms, at: time.Now()}
}

func (c *Client) hedgeDelay(site string) time.Duration {
	c.mu.Lock()
	defer c.mu.Unlock()
	return max(hedgeMin, time.Duration(hedgeFactor*c.latencyLocked(site)*float64(time.Millisecond)))
}

// do posts to the label's brokers, fastest first, hedging a slow attempt to the next broker and
// rotating on failure, with jittered exponential backoff on network errors and UNAVAILABLE,
// until ctx ends. Every request kind is safe to send twice (CONTRACTS §4.2).
func (c *Client) do(ctx context.Context, label, path string, body, out any) error {
	sites := c.brokers(label)
	if c.Pin != "" {
		sites = []string{c.Pin}
	}
	if len(sites) == 0 {
		return &api.Error{Code: api.ErrBadRequest, Message: fmt.Sprintf("unknown label %q", label)}
	}
	payload, _ := json.Marshal(body)
	backoff := backoffStart
	for attempt := 0; ; attempt++ {
		reply, err := c.attempt(ctx, sites, attempt, path, payload)
		if err == nil {
			if out == nil {
				return nil
			}
			return json.Unmarshal(reply, out)
		}
		var apiErr *api.Error
		if errors.As(err, &apiErr) && !api.Retriable(apiErr.Code) {
			return err
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("sdk: %s: %w (last error: %v)", path, ctx.Err(), err)
		case <-time.After(backoff/2 + rand.N(backoff/2+1)):
		}
		backoff = min(2*backoff, backoffCap)
	}
}

// attempt sends to sites[i] and, if that broker is slower than its hedge delay, also to the next
// one. The first success wins and cancels the other; a broker that lost the race is recorded as
// slow, so the next request starts elsewhere.
func (c *Client) attempt(ctx context.Context, sites []string, i int, path string, payload []byte) ([]byte, error) {
	type result struct {
		site  string
		reply []byte
		err   error
	}
	actx, cancel := context.WithCancel(ctx)
	defer cancel()
	results := make(chan result, 2)
	start := time.Now()
	launch := func(site string) {
		go func() {
			reply, err := c.post(actx, site, path, payload)
			results <- result{site, reply, err}
		}()
	}
	primary := sites[i%len(sites)]
	launch(primary)
	inflight := 1
	var hedge <-chan time.Time
	if len(sites) > 1 {
		hedge = time.After(c.hedgeDelay(primary))
	}
	var lastErr error
	for inflight > 0 {
		select {
		case <-hedge:
			hedge = nil
			launch(sites[(i+1)%len(sites)])
			inflight++
		case r := <-results:
			inflight--
			took := time.Since(start)
			if r.err == nil {
				c.observe(r.site, took)
				if r.site != primary {
					c.observe(primary, took) // it lost to the hedge: at least this slow
				}
				return r.reply, nil
			}
			c.observe(r.site, max(took, time.Second)) // failed: push it down the order
			lastErr = r.err
			var apiErr *api.Error
			if errors.As(r.err, &apiErr) && !api.Retriable(apiErr.Code) {
				return nil, r.err
			}
			hedge = nil // a failure is retried by do, after backoff
		}
	}
	return nil, lastErr
}

// post sends one request and returns the raw 200 body, or the request's error.
func (c *Client) post(ctx context.Context, site, path string, payload []byte) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+c.t.Site(site).API+path, bytes.NewReader(payload))
	if err != nil {
		return nil, err
	}
	req.Header.Set(api.HeaderClientSite, c.site)
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		apiErr := &api.Error{}
		if json.NewDecoder(resp.Body).Decode(apiErr) != nil || apiErr.Code == "" {
			apiErr = &api.Error{Code: api.ErrUnavailable, Message: resp.Status}
		}
		return nil, apiErr
	}
	return io.ReadAll(resp.Body)
}
