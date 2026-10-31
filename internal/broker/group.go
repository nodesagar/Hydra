package broker

import (
	"net"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/hashicorp/go-hclog"
	"github.com/hashicorp/raft"
	raftboltdb "github.com/hashicorp/raft-boltdb/v2"

	"hydra/internal/api"
	"hydra/internal/mesh"
	"hydra/internal/topo"
)

// Raft timing (CONTRACTS §6.1).
const (
	electionTimeout = 500 * time.Millisecond
	transferWindow  = 2 * time.Second // ElectionTimeout while handing leadership off (D18)
	applyTimeout    = time.Second
	// A write through a browned-out site takes about 1.2 s (+300 ms on every hop). Deadlines must
	// outlast that, or slowness turns into retries. Failover does not wait on them: Raft detects a
	// dead leader, and a down site's connections close at once.
	forwardTimeout = 3500 * time.Millisecond
)

// group is this site's replica of one partition: a Raft instance plus its state machine.
type group struct {
	pid   topo.PartitionID
	id    string
	raft  *raft.Raft
	fsm   *fsm
	trans *raft.NetworkTransport
	store *raftboltdb.BoltStore
	place placement
}

// streamLayer carries one group's Raft traffic over the mesh (CONTRACTS §5.2, kind raft).
type streamLayer struct {
	net.Listener
	m            *mesh.Mesh
	group, label string
}

func (s *streamLayer) Dial(addr raft.ServerAddress, timeout time.Duration) (net.Conn, error) {
	return s.m.Dial(string(addr), mesh.KindRaft, s.group, s.label, timeout)
}

func openGroup(dataDir string, t *topo.Topology, m *mesh.Mesh, self string, pid topo.PartitionID, fsync bool, log hclog.Logger) (*group, error) {
	id := pid.String()
	dir := filepath.Join(dataDir, id)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	store, err := raftboltdb.New(raftboltdb.Options{Path: filepath.Join(dir, "raft.db"), NoSync: !fsync})
	if err != nil {
		return nil, err
	}
	snaps, err := raft.NewFileSnapshotStoreWithLogger(dir, 2, log)
	if err != nil {
		store.Close()
		return nil, err
	}
	trans := raft.NewNetworkTransportWithConfig(&raft.NetworkTransportConfig{
		Stream:  &streamLayer{Listener: m.Listen(mesh.KindRaft, id), m: m, group: id, label: pid.Jurisdiction},
		MaxPool: 3,
		Timeout: 2 * time.Second,
		Logger:  log,
	})

	c := raft.DefaultConfig()
	c.LocalID = raft.ServerID(self)
	c.HeartbeatTimeout = 500 * time.Millisecond // how fast followers notice a dead leader
	// The election timeout is how long a candidate waits before retrying a split or refused vote,
	// so it bounds the failover tail; placement lengthens it only during its own hand-offs (D18).
	c.ElectionTimeout = electionTimeout
	// The lease equals the heartbeat timeout, the most hashicorp/raft allows. A shorter lease made a
	// leader step down the moment a brownout raised its round trips past it (D18).
	c.LeaderLeaseTimeout = 500 * time.Millisecond
	c.CommitTimeout = 20 * time.Millisecond
	c.SnapshotThreshold = 8192
	c.TrailingLogs = 4096
	c.Logger = log

	has, err := raft.HasExistingState(store, store, snaps)
	if err != nil {
		trans.Close()
		store.Close()
		return nil, err
	}
	f := newFSM(pid)
	r, err := raft.NewRaft(c, f, store, store, snaps, trans)
	if err != nil {
		trans.Close()
		store.Close()
		return nil, err
	}
	if !has { // CONTRACTS §6.1: every voter bootstraps with the identical voter list
		var servers []raft.Server
		for _, v := range t.Voters(pid) {
			servers = append(servers, raft.Server{ID: raft.ServerID(v), Address: raft.ServerAddress(v)})
		}
		r.BootstrapCluster(raft.Configuration{Servers: servers})
	}
	return &group{pid: pid, id: id, raft: r, fsm: f, trans: trans, store: store, place: newPlacement()}, nil
}

func (g *group) leader() string {
	addr, _ := g.raft.LeaderWithID()
	return string(addr)
}

// apply proposes a command and waits until it is committed and applied here (A1).
func (g *group) apply(c command) (produceResult, error) {
	fut := g.raft.Apply(c.encode(), applyTimeout)
	if err := fut.Error(); err != nil {
		return produceResult{}, err
	}
	return fut.Response().(produceResult), nil
}

func (g *group) state() api.GroupState {
	logEnd, lastWrite, _, pauses := g.fsm.stats()
	return api.GroupState{
		ID: g.id, Role: strings.ToLower(g.raft.State().String()), Leader: g.leader(),
		Term: g.raft.CurrentTerm(), CommitIndex: g.raft.CommitIndex(), AppliedIndex: g.raft.AppliedIndex(),
		LogEndOffset: logEnd, LastWriteMS: lastWrite, Pauses: pauses, Scores: g.place.report(),
	}
}

func (g *group) close() {
	g.raft.Shutdown().Error()
	g.trans.Close()
	g.store.Close()
}
