// Package mesh is the broker-to-broker network (docs/CONTRACTS.md §5): one JSON
// header line per TCP stream, dispatch by kind and group, residency checks
// M1–M3, single-relay forwarding, probes, simulated latency and faults.
package mesh

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"net"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"hydra/internal/api"
	"hydra/internal/topo"
)

// Stream kinds (CONTRACTS §5.2).
const (
	KindProbe = "probe"
	KindRaft  = "raft"
	KindHTTP  = "http"
)

const (
	maxHeader   = 1024
	pingEvery   = 250 * time.Millisecond
	rowEvery    = time.Second
	minSuspect  = time.Second
	lossPenalty = 200 // ms, CONTRACTS §5.5
	ewmaAlpha   = 0.2

	// Routing (CONTRACTS §5.6).
	relayPenalty = 1.0 // ms added to a relayed path
	switchRatio  = 0.8 // a new path must cost at most 80% of the current one...
	switchRounds = 3   // ...for 3 consecutive rounds
	staleRow     = 3 * time.Second
)

var (
	ErrResidency = errors.New("mesh: residency check failed")
	ErrDown      = errors.New("mesh: site down")
)

// Header opens every mesh stream (CONTRACTS §5.1).
type Header struct {
	V     int    `json:"v"`
	Kind  string `json:"kind"`
	Src   string `json:"src"`
	Dst   string `json:"dst"`
	Label string `json:"label"`
	Group string `json:"group"`
	Via   string `json:"via"`
}

// Row is one site's measured view of its links (CONTRACTS §5.4).
type Row struct {
	Site    string
	RTT     map[string]float64
	Suspect []string
	At      time.Time // when this site received it
}

// route is how this site reaches one peer of its own jurisdiction.
type route struct {
	via    string // relay site, "" = direct
	better int    // consecutive rounds a cheaper path won by the switch margin
}

type link struct {
	rtt      float64 // EWMA ms, -1 before the first pong
	lastPong time.Time
}

// Mesh is one broker's endpoint on the mesh.
type Mesh struct {
	t     *topo.Topology
	self  string
	start time.Time
	ln    net.Listener
	done  chan struct{}

	mu        sync.Mutex
	listeners map[string]*listener // kind + "/" + group
	conns     map[*conn]struct{}
	faults    api.Faults
	links     map[string]*link  // peer -> what this site measures
	rows      map[string]Row    // peer -> latest row it sent us
	routes    map[string]*route // same-jurisdiction peer -> current path

	FirewallBlocked atomic.Int64
	RelayedStreams  atomic.Int64
}

func New(t *topo.Topology, self string) *Mesh {
	m := &Mesh{
		t: t, self: self, start: time.Now(), done: make(chan struct{}),
		listeners: map[string]*listener{}, conns: map[*conn]struct{}{},
		links: map[string]*link{}, rows: map[string]Row{}, routes: map[string]*route{},
	}
	for _, s := range t.AllSites() {
		if s.Name != self {
			m.links[s.Name] = &link{rtt: -1, lastPong: m.start}
		}
	}
	for _, peer := range t.Sites(t.Site(self).Jurisdiction) {
		if peer != self {
			m.routes[peer] = &route{}
		}
	}
	return m
}

// Start listens on the site's mesh address and starts probing every peer.
func (m *Mesh) Start() error {
	ln, err := net.Listen("tcp", m.t.Site(m.self).Mesh)
	if err != nil {
		return err
	}
	m.ln = ln
	go m.acceptLoop()
	go m.routeLoop()
	for peer := range m.links {
		go m.probe(peer)
	}
	return nil
}

func (m *Mesh) Close() {
	m.mu.Lock()
	select {
	case <-m.done: // already closed
		m.mu.Unlock()
		return
	default:
	}
	close(m.done)
	if m.ln != nil {
		m.ln.Close()
	}
	conns := make([]*conn, 0, len(m.conns))
	for c := range m.conns {
		conns = append(conns, c)
	}
	for _, l := range m.listeners {
		l.Close()
	}
	m.mu.Unlock()
	for _, c := range conns {
		c.Close()
	}
}

// Listen returns the listener for streams of one kind and group, e.g. ("raft", "payments.EU.2").
// Its Addr is the site name, which is also the Raft server address.
func (m *Mesh) Listen(kind, group string) net.Listener {
	l := &listener{c: make(chan net.Conn), done: make(chan struct{}), addr: siteAddr(m.self)}
	m.mu.Lock()
	m.listeners[kind+"/"+group] = l
	m.mu.Unlock()
	return l
}

// Dial opens a stream to dst carrying data labelled label (CONTRACTS §5), over
// the current route (§5.6). If the chosen relay is unreachable it tries direct.
func (m *Mesh) Dial(dst, kind, group, label string, timeout time.Duration) (net.Conn, error) {
	via := m.via(dst)
	c, err := m.dialVia(dst, via, kind, group, label, timeout)
	if err != nil && via != "" && !errors.Is(err, ErrResidency) {
		return m.dialVia(dst, "", kind, group, label, timeout)
	}
	return c, err
}

func (m *Mesh) dialVia(dst, via, kind, group, label string, timeout time.Duration) (net.Conn, error) {
	if m.t.Site(dst) == nil || via != "" && m.t.Site(via) == nil {
		return nil, fmt.Errorf("mesh: unknown site %q/%q", dst, via)
	}
	// M1: data only goes to, and through, sites allowed for its label; only probes go unlabelled.
	if label == "" && kind != KindProbe || label != "" && (!m.t.Allowed(label, dst) || via != "" && !m.t.Allowed(label, via)) {
		m.FirewallBlocked.Add(1)
		return nil, ErrResidency
	}
	next := dst
	if via != "" {
		next = via
	}
	return m.dialRaw(next, Header{V: 1, Kind: kind, Src: m.self, Dst: dst, Label: label, Group: group, Via: via}, timeout)
}

func (m *Mesh) dialRaw(next string, h Header, timeout time.Duration) (*conn, error) {
	if m.isDown(m.self) || m.isDown(next) {
		return nil, ErrDown
	}
	raw, err := net.DialTimeout("tcp", m.t.Site(next).Mesh, timeout)
	if err != nil {
		return nil, err
	}
	b, _ := json.Marshal(h)
	if _, err := raw.Write(append(b, '\n')); err != nil {
		raw.Close()
		return nil, err
	}
	return m.wrap(raw, next, &h), nil
}

func (m *Mesh) acceptLoop() {
	for {
		raw, err := m.ln.Accept()
		if err != nil {
			return
		}
		go m.handle(raw)
	}
}

func (m *Mesh) handle(raw net.Conn) {
	raw.SetReadDeadline(time.Now().Add(2 * time.Second))
	h, err := readHeader(raw)
	raw.SetReadDeadline(time.Time{})
	if err != nil || h.V != 1 || m.isDown(m.self) || m.t.Site(h.Src) == nil {
		raw.Close()
		return
	}
	if h.Dst != m.self {
		m.relay(raw, h)
		return
	}
	// M3: accept data only if this site is allowed for its label; only probes go unlabelled.
	if h.Label == "" && h.Kind != KindProbe || h.Label != "" && !m.t.Allowed(h.Label, m.self) {
		m.block(raw)
		return
	}
	peer := h.Src
	if h.Via != "" {
		peer = h.Via
	}
	if m.t.Site(peer) == nil {
		raw.Close()
		return
	}
	c := m.wrap(raw, peer, nil)
	if h.Kind == KindProbe {
		m.serveProbe(c, h.Src)
		return
	}
	m.mu.Lock()
	l := m.listeners[h.Kind+"/"+h.Group]
	m.mu.Unlock()
	if l == nil {
		c.Close()
		return
	}
	l.deliver(c)
}

// relay forwards a stream for which this site is the named relay (M2).
func (m *Mesh) relay(raw net.Conn, h Header) {
	if h.Via != m.self || h.Kind == KindProbe || m.t.Site(h.Dst) == nil {
		raw.Close()
		return
	}
	if !m.t.Allowed(h.Label, m.self) || !m.t.Allowed(h.Label, h.Dst) {
		m.block(raw)
		return
	}
	in := m.wrap(raw, h.Src, nil)
	out, err := m.dialRaw(h.Dst, h, 2*time.Second)
	if err != nil {
		in.Close()
		return
	}
	m.RelayedStreams.Add(1)
	go func() {
		io.Copy(out, in)
		out.Close()
		in.Close()
	}()
	io.Copy(in, out)
	in.Close()
	out.Close()
}

func (m *Mesh) block(c net.Conn) {
	m.FirewallBlocked.Add(1)
	c.Close()
}

func readHeader(c net.Conn) (Header, error) {
	var h Header
	buf := make([]byte, 0, 256)
	one := make([]byte, 1)
	for len(buf) < maxHeader {
		if _, err := c.Read(one); err != nil {
			return h, err
		}
		if one[0] == '\n' {
			return h, json.Unmarshal(buf, &h)
		}
		buf = append(buf, one[0])
	}
	return h, errors.New("mesh: header too long")
}

// --- probes (CONTRACTS §5.4) ---

type probeMsg struct {
	T       string             `json:"t"`
	Seq     int                `json:"seq,omitempty"`
	NS      int64              `json:"ns,omitempty"`
	Site    string             `json:"site,omitempty"`
	RTT     map[string]float64 `json:"rtt,omitempty"`
	Suspect []string           `json:"suspect,omitempty"`
}

func (m *Mesh) probe(peer string) {
	for {
		select {
		case <-m.done:
			return
		default:
		}
		c, err := m.dialRaw(peer, Header{V: 1, Kind: KindProbe, Src: m.self, Dst: peer}, time.Second)
		if err == nil {
			m.runProbe(c, peer)
			c.Close()
		}
		select {
		case <-m.done:
			return
		case <-time.After(pingEvery):
		}
	}
}

func (m *Mesh) runProbe(c *conn, peer string) {
	ended := make(chan struct{})
	go func() {
		defer close(ended)
		sc := bufio.NewScanner(c)
		for sc.Scan() {
			var msg probeMsg
			if json.Unmarshal(sc.Bytes(), &msg) == nil && msg.T == "pong" {
				m.observe(peer, time.Duration(m.now()-msg.NS))
			}
		}
	}()
	enc := json.NewEncoder(c)
	ping, row := time.NewTicker(pingEvery), time.NewTicker(rowEvery)
	defer ping.Stop()
	defer row.Stop()
	for seq := 1; ; seq++ {
		var err error
		select {
		case <-ping.C:
			err = enc.Encode(probeMsg{T: "ping", Seq: seq, NS: m.now()})
		case <-row.C:
			r := m.ownRow()
			err = enc.Encode(probeMsg{T: "row", Site: m.self, RTT: r.RTT, Suspect: r.Suspect})
		case <-ended:
			return
		case <-m.done:
			return
		}
		if err != nil {
			return
		}
	}
}

func (m *Mesh) serveProbe(c *conn, src string) {
	defer c.Close()
	sc := bufio.NewScanner(c)
	enc := json.NewEncoder(c)
	for sc.Scan() {
		var msg probeMsg
		if json.Unmarshal(sc.Bytes(), &msg) != nil {
			return
		}
		switch msg.T {
		case "ping":
			msg.T = "pong"
			if enc.Encode(msg) != nil {
				return
			}
		case "row":
			m.mu.Lock()
			m.rows[src] = Row{Site: src, RTT: msg.RTT, Suspect: msg.Suspect, At: time.Now()}
			m.mu.Unlock()
		}
	}
}

func (m *Mesh) now() int64 { return int64(time.Since(m.start)) }

func (m *Mesh) observe(peer string, d time.Duration) {
	ms := float64(d.Microseconds()) / 1000
	m.mu.Lock()
	defer m.mu.Unlock()
	l := m.links[peer]
	if l.rtt < 0 {
		l.rtt = ms
	} else {
		l.rtt = (1-ewmaAlpha)*l.rtt + ewmaAlpha*ms
	}
	l.lastPong = time.Now()
}

func suspect(l *link) bool {
	window := max(minSuspect, time.Duration(4*l.rtt*float64(time.Millisecond)))
	return time.Since(l.lastPong) > window
}

// Links reports what this site measures to every peer (for GET /v1/state).
func (m *Mesh) Links() map[string]api.LinkState {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make(map[string]api.LinkState, len(m.links))
	for p, l := range m.links {
		ls := api.LinkState{RTTms: math.Round(l.rtt*10) / 10, Suspect: suspect(l)}
		if r := m.routes[p]; r != nil {
			ls.Via = r.via
		}
		out[p] = ls
	}
	return out
}

func (m *Mesh) ownRow() Row {
	m.mu.Lock()
	defer m.mu.Unlock()
	r := Row{Site: m.self, RTT: map[string]float64{}}
	for p, l := range m.links {
		if suspect(l) {
			r.Suspect = append(r.Suspect, p)
		} else if l.rtt >= 0 {
			r.RTT[p] = math.Round(l.rtt*10) / 10
		}
	}
	return r
}

// Rows returns the latest row each peer sent (Phase 2 routing input).
func (m *Mesh) Rows() map[string]Row {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make(map[string]Row, len(m.rows))
	for k, v := range m.rows {
		out[k] = v
	}
	return out
}

// TryHop opens a header-only stream with label to dst (through via, if set) and reports
// which check refused it: "sender" (M1), "relay" (M2), "receiver" (M3), or "" if accepted.
// bypass skips this site's own M1 check, as a buggy sender would. No record data is sent.
func (m *Mesh) TryHop(dst, via, label string, bypass bool) (string, error) {
	if m.t.Site(dst) == nil || via != "" && m.t.Site(via) == nil {
		return "", fmt.Errorf("unknown site %q/%q", dst, via)
	}
	var c net.Conn
	var err error
	if bypass {
		next := dst
		if via != "" {
			next = via
		}
		c, err = m.dialRaw(next, Header{V: 1, Kind: KindHTTP, Src: m.self, Dst: dst, Label: label, Via: via}, time.Second)
	} else {
		c, err = m.dialVia(dst, via, KindHTTP, "", label, time.Second)
	}
	if errors.Is(err, ErrResidency) {
		return "sender", nil
	}
	if err != nil {
		return "", err
	}
	defer c.Close()
	// A refusing hop closes the stream at once; an accepted one waits for an HTTP request.
	c.SetReadDeadline(time.Now().Add(500 * time.Millisecond))
	if _, err := c.Read(make([]byte, 1)); err != nil && !errors.Is(err, os.ErrDeadlineExceeded) {
		if via != "" {
			return "relay", nil
		}
		return "receiver", nil
	}
	return "", nil
}

// --- routing (CONTRACTS §5.6) ---

func (m *Mesh) via(dst string) string {
	m.mu.Lock()
	defer m.mu.Unlock()
	if r := m.routes[dst]; r != nil {
		return r.via
	}
	return ""
}

func (m *Mesh) routeLoop() {
	t := time.NewTicker(rowEvery)
	defer t.Stop()
	for {
		select {
		case <-m.done:
			return
		case <-t.C:
			m.reroute()
		}
	}
}

// reroute runs one routing round: for every same-jurisdiction peer, compare the
// current path with the cheapest one and switch with hysteresis. A broken current
// path switches at once. Streams dialled on an abandoned path are closed so their
// owners (Raft transport, HTTP client) redial over the new one.
func (m *Mesh) reroute() {
	m.mu.Lock()
	var cut []*conn
	for dst, r := range m.routes {
		bestVia, best := m.bestPathLocked(dst)
		if m.faults.NoDetours { // demo switch: every path direct, at once
			bestVia, best = "", 0
		}
		if bestVia == r.via {
			r.better = 0
			continue
		}
		cur := m.pathCostLocked(dst, r.via)
		broken := math.IsInf(cur, 1) && !math.IsInf(best, 1) || m.faults.NoDetours
		if best <= switchRatio*cur {
			r.better++
		} else {
			r.better = 0
		}
		if !broken && r.better < switchRounds {
			continue
		}
		for c := range m.conns {
			if c.dialed && c.dst == dst && c.via == r.via {
				cut = append(cut, c)
			}
		}
		r.via, r.better = bestVia, 0
	}
	m.mu.Unlock()
	for _, c := range cut {
		c.Close()
	}
}

// bestPathLocked returns the cheapest path to dst: direct, or one relay among the
// sites allowed for dst's jurisdiction (the only label this site sends to dst).
func (m *Mesh) bestPathLocked(dst string) (string, float64) {
	bestVia, best := "", m.pathCostLocked(dst, "")
	for _, r := range m.t.Sites(m.t.Site(dst).Jurisdiction) {
		if r == m.self || r == dst {
			continue
		}
		if c := m.pathCostLocked(dst, r); c < best {
			bestVia, best = r, c
		}
	}
	return bestVia, best
}

// pathCostLocked is the measured round trip of a path in ms; +Inf if any hop is suspect or unknown.
func (m *Mesh) pathCostLocked(dst, via string) float64 {
	if via == "" {
		return m.linkCostLocked(dst)
	}
	row, ok := m.rows[via]
	if !ok || time.Since(row.At) > staleRow || slices.Contains(row.Suspect, dst) {
		return math.Inf(1)
	}
	b, ok := row.RTT[dst]
	if !ok {
		return math.Inf(1)
	}
	return m.linkCostLocked(via) + b + relayPenalty
}

// Cost is the best measured round trip in ms between sites a and b of one jurisdiction:
// direct, or through one relay of that jurisdiction (CONTRACTS §5.6, §6.4). It combines this
// site's own links with the rows its peers send; +Inf when a needed hop is unknown or suspect.
func (m *Mesh) Cost(a, b string) float64 {
	if a == b {
		return 0
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	best := m.rttLocked(a, b)
	for _, r := range m.t.Sites(m.t.Site(b).Jurisdiction) {
		if r != a && r != b {
			best = min(best, m.rttLocked(a, r)+m.rttLocked(r, b)+relayPenalty)
		}
	}
	return best
}

// rttLocked is the measured RTT of one link: this site's own measurement when it is an end, else x's row.
func (m *Mesh) rttLocked(x, y string) float64 {
	switch m.self {
	case x:
		return m.linkCostLocked(y)
	case y:
		return m.linkCostLocked(x)
	}
	row, ok := m.rows[x]
	if !ok || time.Since(row.At) > staleRow || slices.Contains(row.Suspect, y) {
		return math.Inf(1)
	}
	if v, ok := row.RTT[y]; ok {
		return v
	}
	return math.Inf(1)
}

func (m *Mesh) linkCostLocked(peer string) float64 {
	l := m.links[peer]
	if l == nil || l.rtt < 0 || suspect(l) {
		return math.Inf(1)
	}
	return l.rtt
}

// --- faults (CONTRACTS §5.5, §8) ---

// SetFaults replaces the fault state and cuts connections that a down site must lose.
func (m *Mesh) SetFaults(f api.Faults) {
	m.mu.Lock()
	m.faults = f
	selfDown := slices.Contains(f.Down, m.self)
	var cut []*conn
	for c := range m.conns {
		if selfDown || slices.Contains(f.Down, c.peer) {
			cut = append(cut, c)
		}
	}
	m.mu.Unlock()
	for _, c := range cut {
		c.Close()
	}
}

func (m *Mesh) Faults() api.Faults {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.faults
}

// Down reports whether this site is down.
func (m *Mesh) Down() bool { return m.isDown(m.self) }

func (m *Mesh) isDown(site string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Contains(m.faults.Down, site)
}

// linkDelay is the simulated one-way delay from peer to this site; false if either is down.
func (m *Mesh) linkDelay(peer string) (time.Duration, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if slices.Contains(m.faults.Down, m.self) || slices.Contains(m.faults.Down, peer) {
		return 0, false
	}
	ms := m.t.RTT(m.self, peer) / 2
	for _, lf := range m.faults.Links {
		if lf.A == m.self && lf.B == peer || lf.B == m.self && lf.A == peer {
			ms += lf.DelayMS
			if lf.LossPct > 0 && rand.Float64()*100 < lf.LossPct {
				ms += lossPenalty
			}
		}
	}
	return time.Duration(ms * float64(time.Millisecond)), true
}

// --- listener: a net.Listener fed by the mesh dispatcher ---

type siteAddr string

func (a siteAddr) Network() string { return "hydra-mesh" }
func (a siteAddr) String() string  { return string(a) }

type listener struct {
	c    chan net.Conn
	done chan struct{}
	once sync.Once
	addr siteAddr
}

func (l *listener) Accept() (net.Conn, error) {
	select {
	case c := <-l.c:
		return c, nil
	case <-l.done:
		return nil, net.ErrClosed
	}
}

func (l *listener) Close() error {
	l.once.Do(func() { close(l.done) })
	return nil
}

func (l *listener) Addr() net.Addr { return l.addr }

func (l *listener) deliver(c net.Conn) {
	select {
	case l.c <- c:
	case <-l.done:
		c.Close()
	case <-time.After(5 * time.Second):
		c.Close()
	}
}

// --- conn: simulated link delay on the receiving side of each hop ---

type chunk struct {
	b   []byte
	at  time.Time
	err error
}

// conn delays every chunk it receives by the link's simulated one-way delay.
// Writes go straight to TCP, so a sender's Close never drops data in flight.
type conn struct {
	net.Conn
	m    *Mesh
	peer string // immediate TCP peer

	// set when this site dialled a data stream, so routing can retire it (§5.6)
	dialed   bool
	dst, via string

	ch   chan chunk
	done chan struct{}
	once sync.Once

	// reader state: one reader at a time, as with any net.Conn
	cur     []byte
	err     error
	pending *chunk

	dmu      sync.Mutex
	deadline time.Time
}

// wrap adds simulated delay to raw; h is the header when this site dialled the stream.
func (m *Mesh) wrap(raw net.Conn, peer string, h *Header) *conn {
	c := &conn{Conn: raw, m: m, peer: peer, ch: make(chan chunk, 64), done: make(chan struct{})}
	if h != nil && h.Kind != KindProbe {
		c.dialed, c.dst, c.via = true, h.Dst, h.Via
	}
	m.mu.Lock()
	m.conns[c] = struct{}{}
	m.mu.Unlock()
	go c.fill()
	return c
}

func (c *conn) fill() {
	var last time.Time
	for {
		buf := make([]byte, 32<<10)
		n, err := c.Conn.Read(buf)
		d, ok := c.m.linkDelay(c.peer)
		if !ok {
			err = ErrDown
		}
		at := time.Now().Add(d)
		if at.Before(last) {
			at = last // keep order when a fault shortens the delay
		}
		last = at
		select {
		case c.ch <- chunk{buf[:n], at, err}:
		case <-c.done:
			return
		}
		if err != nil {
			return
		}
	}
}

func (c *conn) Read(p []byte) (int, error) {
	if len(c.cur) == 0 && c.err == nil {
		var timeout <-chan time.Time
		if dl := c.readDeadline(); !dl.IsZero() {
			t := time.NewTimer(time.Until(dl))
			defer t.Stop()
			timeout = t.C
		}
		for len(c.cur) == 0 && c.err == nil {
			var ch chunk
			if c.pending != nil {
				ch, c.pending = *c.pending, nil
			} else {
				select {
				case ch = <-c.ch:
				case <-c.done:
					return 0, net.ErrClosed
				case <-timeout:
					return 0, os.ErrDeadlineExceeded
				}
			}
			if wait := time.Until(ch.at); wait > 0 {
				t := time.NewTimer(wait)
				select {
				case <-t.C:
				case <-c.done:
					t.Stop()
					return 0, net.ErrClosed
				case <-timeout:
					t.Stop()
					c.pending = &ch
					return 0, os.ErrDeadlineExceeded
				}
			}
			c.cur, c.err = ch.b, ch.err
		}
	}
	if len(c.cur) == 0 {
		return 0, c.err
	}
	n := copy(p, c.cur)
	c.cur = c.cur[n:]
	return n, nil
}

func (c *conn) Close() error {
	c.once.Do(func() {
		close(c.done)
		c.m.mu.Lock()
		delete(c.m.conns, c)
		c.m.mu.Unlock()
		c.Conn.Close()
	})
	return nil
}

// Read deadlines apply to the delayed stream, not the raw socket.
func (c *conn) SetReadDeadline(t time.Time) error {
	c.dmu.Lock()
	c.deadline = t
	c.dmu.Unlock()
	return nil
}

func (c *conn) SetDeadline(t time.Time) error {
	c.SetReadDeadline(t)
	return c.Conn.SetWriteDeadline(t)
}

func (c *conn) readDeadline() time.Time {
	c.dmu.Lock()
	defer c.dmu.Unlock()
	return c.deadline
}
