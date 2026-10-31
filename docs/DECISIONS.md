# Decisions

Where the build differs from, or pins down, the blueprint (https://claude.ai/artifact/RFsaKAAaW5gUKXLTyNWRvw). Newest first. Each entry: decision, why, and what it affects.

## D20 · 2026-10-31 · The unrestricted topic is deferred

A topic whose data may live anywhere (label `*`, voters across jurisdictions) would show label-dependent routing side by side. It would also put a wildcard into the residency predicate that guards R1–R4, and add cross-jurisdiction Raft groups with 85–210 ms commits, which contradicts A2 isolation. The same point is already shown by the routing test (a faster foreign relay is never chosen) and by the hop probes. Revisit only if a judge asks for global data. State: deferred.

## D19 · 2026-10-31 · A residency-aware spool keeps apps writing when a whole jurisdiction is dark

When every site of a jurisdiction is down, no broker may legally take its data. Without help, an app inside it freezes: the checker measured a 12.6 s write pause for a 12 s India outage. The SDK spool (CONTRACTS §4.4) appends such batches to a local fsynced file after 2 s, acknowledges them as spooled, keeps later batches behind them, and drains in order with the original producer id and sequences, so brokers deduplicate anything they already held. R6 restricts spooling to clients inside the batch's jurisdiction.

Three bugs were found and fixed on the way:
- A drain that held the partition lock froze the app for 7.7 s after the heal; the drain is now lock-free, with partitions in parallel.
- Concurrent rewrites of one spool file raced; writes to each partition's file now take turns.
- The checker stopped reading at the last broker-acknowledged offset and missed drained records; it now reads to the replica's end.

Measured: `check -scenario jurisdiction-down -spool` stored 4,708 of 4,708 records (1,039 batches spooled and drained), longest pause 2.08 s. The narrated demo, which now includes "all of India goes dark", stored 16,969 of 16,969 records. Affects CONTRACTS §4.4, §9 R6; `internal/sdk/spool.go`; `hydra check -spool`.

## D18 · 2026-10-31 · Brownouts move leaders gracefully; failover stays fast

The checker's brownout scenario (+300 ms, later +200 ms, on every link of the busiest EU leader site, then a blackout of that site) exposed a chain of problems:
1. A 250 ms leader lease made leaders step down the instant round trips grew. The election that followed sometimes re-elected the slow site, which stepped down again: a 4.9 s pause.
2. Placement only counted rounds with at least 5 produces, but a brownout slows writes, so evacuation stalled until the blackout hit.
3. hashicorp/raft bounds each leadership-transfer phase by `ElectionTimeout`. 500 ms is too short to catch a target up and send TimeoutNow over 400 ms round trips, so hand-offs failed with "leadership transfer timeout".
4. One steady `ElectionTimeout` cannot serve both needs. Transfers want 1.5 s or more. The failover tail wants it short, because a refused or split vote retries after [ET, 2ET); with ET 1.5 s one site-down run paused 3.05 s.

The fix:
- Leader lease 500 ms, equal to the heartbeat timeout, the library maximum.
- Placement runs every 1 s, and any round with traffic counts.
- An evacuation fast path: a voter at ≤40% of the leader's score that saves ≥100 ms wins after 1 round, with a 2 s cooldown.
- `ElectionTimeout` stays 500 ms and is raised to 2 s through `ReloadConfig` on a leader only while its own hand-off runs. A failed hand-off retries after 3 s.
- Demo brownouts use +200 ms per hop, inside the lease. Beyond the lease, a leader steps down and an election runs.

Results:
- Brownout 8 of 8 PASS (1.12–2.25 s), with 0 failed transfers and 0 lease step-downs.
- Site-down 5 of 5 PASS (1.38–1.80 s).
- Narrated demo 2 of 2 PASS (15,616 and 15,705 records, longest pause 1.8 s).

Affects CONTRACTS §6.1, §6.4; `internal/broker/group.go`, `placement.go`; the brownout scenarios.

## D17 · 2026-10-31 · The SDK hedges slow requests inside the jurisdiction

Routing (§5.6) and placement (§6.4) fix broker-to-broker paths, but not the first hop: an app whose own site's broker sits behind slow links paid about 600 ms per write. The SDK now sends a request that is slower than 2× its broker's smoothed latency to the next broker of the same jurisdiction, takes the first answer, and remembers the loser as slow. This is "The Tail at Scale" hedging, made safe by idempotent produce. Measured (`TestHedgingAroundASlowEntryBroker`): client at a site with +300 ms on its links, median write 13 ms, slowest 58 ms, every record stored once. Affects CONTRACTS §4.2, `internal/sdk`.

## D16 · 2026-10-31 · The checker is the demo's load and its proof

`hydra check` writes tagged records (`<run>/<site>/<partition>/<seq>`), runs a built-in fault scenario (`none`, `slow-link`, `site-down`, `brownout`, `demo`), then reads every partition back. It verifies: acknowledged writes are stored, no duplicates, acknowledgments report the stored offset, no phantom records, per-producer order, a clean residency matrix, every forbidden path refused (R3, R4, M1–M3), and the longest client-side pause. `scripts/demo.sh` runs the checker as the demo's load and stops it with Ctrl-C for the final proof, so the closing slide is a live PASS, not a screenshot. Affects `cmd/hydra/check.go`, `scripts/demo.sh`.

## D15 · 2026-10-31 · Deadlines outlast a brownout; retries stay quick

A write through a browned-out site (+300 ms on every hop) takes about 1.2 s. With a 1.5 s forward timeout and a 2 s client timeout, slowness turned into retries, and the narrated demo measured a 3.07 s pause. The forward timeout is now 3.5 s and the client request timeout 4 s; failover never waited on them, because Raft detects a dead leader and a down site closes its connections at once. The SDK backoff cap fell from 1 s to 250 ms, so a client stops sleeping through the moment a new leader is ready: the checker's brownout pause went from 3.09 s to 2.36 s. Affects CONTRACTS §4.2, §6.1.

## D14 · 2026-10-31 · Each leader places itself

Placement runs inside every partition leader (CONTRACTS §6.4), not in a central service: nothing extra can fail, and the leader is the only replica that sees where writes enter. The score is the blueprint's `C(L)`. Hysteresis (80% for 3 rounds, 10 s cooldown) prevents ping-pong. Each move costs that partition up to about 0.4 s of writes while Raft hands over. Measured on 9 sites with producers at eu-par, in-hyd and us-east: every leader moved next to its producers within 15 s; p50 went from 19 to 11 ms (EU) and 50 to 20 ms (IN); US p99 went from 115 to 27 ms.

## D13 · 2026-10-31 · The dashboard is one embedded file with no dependencies

`hydra observer` embeds `internal/observer/web/index.html`: vanilla JavaScript plus SVG, no CDN, no build step, so the demo works offline. The observer derives every view server-side (`derive`, unit-tested), and the page only draws, diffs consecutive views into an event log, and posts faults. Clicking a site toggles it down; clicking a link toggles +300 ms and 5% loss.

## D12 · 2026-10-31 · Write pauses are measured inside the state machine, per producer

Polling `last_write_ms` would blur pauses by the 500 ms poll interval. Each produce already carries the leader's clock (`NowMS`), so the state machine measures gaps exactly and identically on every replica. A first version counted any 0.3–30 s gap in a partition as a pause, and showed the idle time between two load runs as a 29 s pause on every partition. Gaps are now judged per producer against its own rhythm (at least 4× its smoothed gap). A new or stopped producer is idle, not paused. The load generator still reports client-side gaps; the checker uses those. Affects CONTRACTS §6.3, §7.

## D11 · 2026-10-31 · A pinned SDK client and a hop probe exist for the demo

`sdk.Client.Pin` (CLI `-broker`) sends to one broker and skips the SDK's own residency checks, and `POST /v1/debug/hop` (CLI `hydra hop`) opens header-only streams, optionally skipping M1. Both exist to show that each layer refuses on its own, not only the first one. Neither carries record data across a border. Affects CONTRACTS §4.3.8 and §3.

## D10 · 2026-10-31 · Routing decides per destination, not per label

A site only ever sends data to peers of its own jurisdiction, and M1 forces the label to be the destination's jurisdiction. One route per peer is therefore enough, with candidate relays taken from that jurisdiction. Affects CONTRACTS §5.6.

## D9 · 2026-10-31 · Fsync is opt-in

On macOS every Raft log append paid a full fsync (Go uses `F_FULLFSYNC`), which added about 40–50 ms per commit. Measured on the 9-site cluster at 10 records/s per partition, EU p50 dropped from about 70 ms to 10–20 ms with fsync off, so latency now matches the simulated network. All demo sites share one machine, so fsync adds no safety there: a killed process loses nothing, because its writes sit in the OS page cache. `hydra broker -fsync` restores per-append durability for real deployments. Affects CONTRACTS §6.1.

## D8 · 2026-10-31 · HTTP forwarding rides the mesh

A follower forwards produce and commit to the leader as plain HTTP over a mesh stream (`kind: http`). Routing, residency checks and fault injection then apply to forwarding with no extra protocol. Affects CONTRACTS §4.3, §5.2.

## D7 · 2026-10-31 · Latency is simulated at the receiver of each hop

Each mesh hop delays received data by `RTT/2` plus the injected delay for that link. Client requests pay one simulated RTT at the broker. One laptop then behaves like a WAN, deterministically. The delay sits on the receiving side so a sender's Close can never drop queued bytes; a first draft that delayed writes would have lost data on close. Affects CONTRACTS §4.1, §5.5.

## D6 · 2026-10-31 · JSON outside, gob inside

The edge API and mesh headers use JSON (debuggable with curl). Raft log entries and snapshots use gob (binary, stdlib). Affects CONTRACTS §4, §6.2.

## D5 · 2026-10-31 · Client location comes from a declared header

`Hydra-Client-Site` is trusted in the MVP. Production would bind it to an mTLS identity. This is stated openly in the pitch. Affects CONTRACTS §4.1.

## D4 · 2026-10-31 · Raft uses the mesh from day one

The blueprint started Raft on hashicorp's stock TCP transport so two people could work in parallel. With one builder that split buys nothing and costs a port per group. A minimal mesh (header plus dispatch) comes first, and Raft uses it through `raft.NetworkTransport` with a mesh stream layer. Affects PLAN Phase 1 order and CONTRACTS §5, §6.1.

## D3 · 2026-10-31 · Voters are all sites of the home jurisdiction

There is no replica-count knob. The demo has exactly 3 sites per jurisdiction. Add a count plus rotation when a jurisdiction has more sites than replicas. Affects CONTRACTS §2.5.

## D2 · 2026-10-31 · Topology file is JSON

The blueprint sketched YAML. JSON needs no dependency (stdlib `encoding/json`) and matches the API. Affects `topology.json`, CONTRACTS §2.

## D1 · 2026-10-31 · Stack from the blueprint

Go 1.27 (Homebrew), `hashicorp/raft` with `raft-boltdb/v2`, stdlib for everything else. Module path `hydra`. A Kafka wire gateway via franz-go `kmsg` stays a P2 stretch goal.
