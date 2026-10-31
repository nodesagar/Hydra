package sdk

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"time"

	"hydra/internal/api"
)

// The spool (CONTRACTS §4.4): when a whole jurisdiction is unreachable, a client inside it keeps
// accepting writes into a local file, so the application does not freeze and the data never
// leaves the jurisdiction (R6). A background loop drains each partition's spool in order, with
// the batches' original producer id and sequence, so a batch the brokers already have is
// deduplicated.
const (
	spoolAfter = 2 * time.Second        // unreachable this long: spool (normal failovers take less)
	spoolRetry = 500 * time.Millisecond // how often the drainer tries again
)

type spool struct {
	mu       sync.Mutex
	queues   map[string][]api.ProduceRequest // partition id -> batches, oldest first
	draining map[string]bool                 // partitions with a drain in progress
	files    map[string]*sync.Mutex          // partition id -> serializes writes of its spool file
	start    sync.Once
}

func (s *spool) queued(id string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.queues[id])
}

// SpoolLen is how many batches wait in this client's spool.
func (c *Client) SpoolLen() int {
	c.spool.mu.Lock()
	defer c.spool.mu.Unlock()
	n := 0
	for _, q := range c.spool.queues {
		n += len(q)
	}
	return n
}

// enqueue appends a batch to its partition's spool and persists the queue. Caller holds the
// partition lock.
func (c *Client) enqueue(id string, req api.ProduceRequest) (api.ProduceResponse, error) {
	c.spool.mu.Lock()
	if c.spool.queues == nil {
		c.spool.queues = map[string][]api.ProduceRequest{}
	}
	c.spool.queues[id] = append(c.spool.queues[id], req)
	c.spool.mu.Unlock()
	if err := c.persist(id); err != nil {
		return api.ProduceResponse{}, err
	}
	c.spool.start.Do(func() { go c.drain() })
	return api.ProduceResponse{PartitionID: id, BaseOffset: -1, Count: len(req.Records), Spooled: true}, nil
}

// persist writes a partition's current queue to disk and fsyncs it. Writers of one partition's
// file take turns, and each writes the queue as it stands when its turn comes, so the file never
// goes back to an older state.
// ponytail: rewrites the file per change and does not replay it after a restart; append-only
// segments plus replay on start when spools outgrow a demo.
func (c *Client) persist(id string) error {
	c.spool.mu.Lock()
	if c.spool.files == nil {
		c.spool.files = map[string]*sync.Mutex{}
	}
	fm := c.spool.files[id]
	if fm == nil {
		fm = &sync.Mutex{}
		c.spool.files[id] = fm
	}
	c.spool.mu.Unlock()
	fm.Lock()
	defer fm.Unlock()
	c.spool.mu.Lock()
	q := slices.Clone(c.spool.queues[id])
	c.spool.mu.Unlock()

	path := filepath.Join(c.Spool, c.producerID+"-"+id+".spool")
	if len(q) == 0 {
		if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
			return err
		}
		return nil
	}
	if err := os.MkdirAll(c.Spool, 0o700); err != nil {
		return err
	}
	b, err := json.Marshal(q)
	if err != nil {
		return err
	}
	f, err := os.Create(path + ".tmp")
	if err != nil {
		return err
	}
	if _, err := f.Write(b); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	f.Close()
	return os.Rename(path+".tmp", path)
}

// drain resends spooled batches, oldest first per partition and partitions in parallel, until
// the client process exits.
func (c *Client) drain() {
	for {
		time.Sleep(spoolRetry)
		c.spool.mu.Lock()
		if c.spool.draining == nil {
			c.spool.draining = map[string]bool{}
		}
		for id, q := range c.spool.queues {
			if len(q) > 0 && !c.spool.draining[id] {
				c.spool.draining[id] = true
				go c.drainPartition(id)
			}
		}
		c.spool.mu.Unlock()
	}
}

// drainPartition sends one partition's spooled batches in order. It takes no partition lock:
// while the queue is non-empty, Send only appends to it, so order holds and the application
// keeps writing during the drain. A batch leaves the queue only once the brokers acknowledged it.
func (c *Client) drainPartition(id string) {
	defer func() {
		c.spool.mu.Lock()
		c.spool.draining[id] = false
		c.spool.mu.Unlock()
	}()
	for {
		c.spool.mu.Lock()
		if len(c.spool.queues[id]) == 0 {
			c.spool.mu.Unlock()
			return
		}
		req := c.spool.queues[id][0]
		c.spool.mu.Unlock()

		ctx, cancel := context.WithTimeout(context.Background(), spoolAfter)
		err := c.do(ctx, req.Label, "/v1/produce", req, nil)
		cancel()
		var apiErr *api.Error
		if err != nil && !(errors.As(err, &apiErr) && !api.Retriable(apiErr.Code)) {
			return // still unreachable: try again later
		}
		if err != nil { // can never succeed (a bug, not an outage): drop it loudly
			log.Printf("sdk: dropping spooled batch %s seq %d: %v", id, req.BaseSeq, err)
		}
		c.spool.mu.Lock()
		c.spool.queues[id] = c.spool.queues[id][1:]
		c.spool.mu.Unlock()
		if err := c.persist(id); err != nil {
			log.Printf("sdk: spool %s: %v", id, err)
		}
	}
}
