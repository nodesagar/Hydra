# Plan and status

Blueprint (why, architecture, demo script): https://claude.ai/artifact/RFsaKAAaW5gUKXLTyNWRvw

This file is the single source of build status. Update the checkboxes, **Now** and the session log at the end of every work session.

## Now

- **Phase:** 4 in progress: 4.1 P1 done (hedging, brownout hardening, spool; unrestricted topic deferred) and 3.5 pitch deck done, 2026-10-31. Still open from Phase 3: 3.4, the backup video, which needs your screen recording.
- **Next action:** 4.2 P2: Kafka wire gateway via kmsg (blueprint backlog row 16). kmsg (franz-go) is not an allowed dependency yet, so a DECISIONS.md entry comes first.
- **Open questions for the user:** none blocking. Assumed: 36 h, Go, demo on one laptop.

Legend: `[x]` done · `[~]` in progress · `[ ]` not started. "G1 check" lines are the exact commands that prove a gate.

## Phase 0 · Contracts · gate G0: contracts frozen

- [x] 0.1 Repo scaffold: `go.mod` (module `hydra`), `cmd/hydra`, `internal/topo`, `internal/api`
- [x] 0.2 `topology.json`: EU, IN, US × 3 sites; simulated RTT matrix; topic `payments` with 4 partitions per jurisdiction
- [x] 0.3 `docs/CONTRACTS.md`: identifiers, topology, edge API, mesh, Raft commands, state, faults, invariants
- [x] 0.4 `hydra topo` prints the topology; `topo` tests cover lookup, fallback, residency predicate, placement, rejections

G0 check: `go vet ./... && go test ./... && go run ./cmd/hydra topo`

## Phase 1 · Skeleton · gate G1: three brokers produce, commit and fetch; a leader kill is survived

- [x] 1.1 Mesh v0: header line, dispatch by kind and group, `Dial`/`Listen`, M1–M3 checks, direct links only (CONTRACTS §5.1–5.3)
- [x] 1.2 Mesh probes and faults: ping/pong, EWMA RTT, suspicion, rows; simulated latency, loss, down (§5.4–5.5)
- [x] 1.3 Partition group: hashicorp/raft over a mesh stream layer, boltdb, state machine with offsets, idempotence, group offsets, retention (§6)
- [x] 1.4 Edge API: produce (forward to leader), fetch, commit, offsets, metadata, state, faults; R3/R4 checks (§4)
- [x] 1.5 SDK v0 (`internal/sdk`): partitioner, entry broker choice, idempotent producer, retries with backoff, fetch
- [x] 1.6 `hydra broker`, `scripts/up.sh` for nine brokers, and an integration test: 3 EU brokers, produce and fetch, kill the leader, produce again

G1 check: `go test -race ./...` (broker and SDK integration tests kill a leader), then `scripts/up.sh`, `bin/hydra produce -site eu-par -label EU -key k -value v`, `bin/hydra fetch -site eu-ams -label EU -partition 0`, `scripts/down.sh`.

G1 result (2026-10-31): in-process leader kill, writes resume in 1.16 s; real `kill -9` of the EU.0 leader process, the next CLI write lands after 1.93 s including CLI start; the restarted broker caught up from its boltdb log; measured RTTs match the matrix (eu-fra to eu-ams 8.7 ms vs 8 simulated).

## Phase 2 · Three challenges · gate G2: all three challenges work from the CLI

- [x] 2.1 Mesh routing: one-relay detours with hysteresis (20% better for 3 rounds), `via` in state. Relay splice already exists (1.1). When a route changes, close the pooled streams on the old path (Raft and HTTP pools redial).
- [x] 2.2 Nine brokers; site isolation through faults (`hydra faults`); `hydra status` shows routes, suspects, residency matrix, replica lag
- [x] 2.3 `hydra load`: per-site producers through the SDK; per-second p50/p99 and stalls; per-partition longest gap
- [x] 2.4 Residency paths from the CLI: `produce -broker us-east` (R3), `fetch -broker eu-fra` from a US client (R4), `hydra hop` (M1, M2, M3), all counted
- [x] 2.5 `hydra observer` v1 (started by `scripts/up.sh`, http://127.0.0.1:7100/): live map with link health and detours, residency matrix with refusal totals, partitions with leader, term, replica lag, live write gap and worst pause, event log, click-to-fault controls

G2 check: `scripts/up.sh`; in another terminal `bin/hydra load -sites eu-par,in-hyd,us-east`; then `bin/hydra faults -link eu-fra,eu-par,300,5`, `bin/hydra faults -link eu-fra,eu-par,300,5 -down <IN leader>`, `bin/hydra faults -clear`; residency: `bin/hydra produce -site eu-par -label EU -value x -broker us-east`, `bin/hydra fetch -site us-east -label EU -broker eu-fra`, `bin/hydra hop -site eu-fra -dst us-east -label EU [-via eu-ams] [-bypass]`; watch `bin/hydra status` or the dashboard.

G2 result (2026-10-31, fsync off, 10 records/s per partition from eu-par, in-hyd, us-east; log `data/logs/g2-load.log` of that run):
- Slow link eu-fra⇄eu-par +300 ms, 5% loss: EU p99 spiked to 825 ms for 4 s, then held at 30 ms on the detour through eu-ams; worst EU gap 0.90 s. No errors.
- Site down, in-del leading 3 of 4 IN partitions: those partitions paused 1.75, 1.88 and 2.17 s (target 3 s); IN.2 on in-hyd 0.25 s; EU and US p99 unchanged. After failover, IN p50 fell from 50 to 20 ms because the new leaders sit next to the producer.
- Residency: R3 and R4 refused at the brokers; M1, M2 and M3 refused by hop probes; observer totals denied 2, blocked 3, violations 0 bytes.
- Baseline p50 now matches the simulated network: EU 11–28 ms, IN 20–50 ms, US 27–108 ms. The 108 ms US partition is led from Oregon, far from the producer: the Phase 3 optimizer's first target.

## Phase 3 · Brains and proof · gate G3: checker passes three runs in a row; backup video recorded

- [x] 3.1 Leadership placement (CONTRACTS §6.4, D14): each leader scores its voters from entry shares and mesh costs; moves on 80% for 3 rounds, 10 s cooldown; slow leader sites lose their leaders through their own scores. Dashboard shows the scores. Live: all leaders moved next to their producers within 15 s; EU p50 19→11 ms, IN 50→20 ms, US p99 115→27 ms; longest write gap during a move 0.43 s. Pause tracking moved to per-producer rhythm (D12) after idle gaps showed up as false pauses.
- [x] 3.2 `hydra check` (D16): tagged producers, built-in fault scenarios, read-back verification of 8 properties, exit code 0 only on PASS. Found and fixed on the way: double-reading partitions with two producer sites in one jurisdiction (checker bug), and slowness-driven retries (D15).
- [x] 3.3 Scenarios: `hydra check -scenario none|slow-link|site-down|brownout|demo`; `scripts/demo.sh` walks demo steps 0–7 (Enter to advance, `AUTO=1` for rehearsal or recording) with the checker as load and proof; detours A/B switch (`no_detours` in §8, `hydra faults -no-detours`, dashboard button).
- [ ] 3.4 Backup video: **needs you.** Run `scripts/up.sh`, open http://127.0.0.1:7100/, screen-record while `AUTO=1 scripts/demo.sh` runs (about 2 minutes) in a terminal beside the dashboard.
- [x] 3.5 Pitch deck (blueprint backlog row 11): `docs/hydra-stream-pitch.pptx`, 12 wide slides with speaker notes: problem, the one-live-graph idea, architecture, one slide per challenge with native charts of the gate numbers, demo steps 0–8, proof (abridged `data/logs/demo-check.log`: 8 of 8 PASS, 16,969 records), differentiation, real vs simulated, next steps and SDG 9.1. Colors match the dashboard. Built with a pptxgenjs script kept outside the repo; edit the .pptx directly.

G3 check: `scripts/up.sh`, then `bin/hydra check -scenario demo` three times (each about 45 s); the full narrative is `AUTO=1 scripts/demo.sh`.

G3 result (2026-10-31): `check -scenario demo` passed 3 of 3 runs on the final build: 4,683, 4,687 and 4,721 acknowledged records, all stored once, in order, offsets as acknowledged; residency clean; R3, R4, M1, M2, M3 refused; longest pauses 1.62, 1.61 and 1.60 s (the site-down failover). The narrated demo (`AUTO=1 scripts/demo.sh`: slow link, detours off and on, brownout then blackout of the busiest EU leader site, sudden blackout of the busiest IN leader site, heal) passed with 13,902 records and a longest pause of 2.36 s at the brownout onset. A flaky test was found by running 10× and fixed: it wrote through a follower before every replica knew the leader.

## Phase 4 · Harden and stretch · gate G4: code freeze

- [x] 4.1 P1:
    - [x] Hedged requests in the SDK (D17): median write 13 ms instead of about 600 ms for a client behind slow links
    - [x] Nearest-replica reads: built in since Phase 1 (fetch serves the local replica; SDK orders brokers by latency, now hedged too)
    - [x] Hardening found by the checker (D18): brownout evacuation and failover timing; brownout 8/8, site-down 5/5, narrated demo 2/2 PASS
    - [x] Residency-aware spool (CONTRACTS §4.4, R6, D19): `check -scenario jurisdiction-down -spool data/spool` passes, 4,708 of 4,708 stored with 1,039 batches spooled, longest pause 2.08 s; the narrated demo now has "all of India goes dark" (step 6)
    - [x] Safety nets: `hydra broker` exits within 5 s of SIGTERM; `down.sh` waits, then SIGKILLs; `up.sh` reports processes that die at start (busy port)
    - [—] Unrestricted topic: deferred (D20)
- [ ] 4.2 P2: Kafka gateway via kmsg, real multi-region run, design slides

## Blueprint backlog sync

The blueprint's Backlog table has a Status dropdown per row. Keep it in step with this file at the end of each step.
Ids: doc `c46ee87e-62ed-4aea-b818-ca61f74c0b70`, body node `508b20ee-e2e2`, table `my8p62d66y5.22225`, Status column 4, enum `28b6bb39-bc85` (index 0 Not started, 1 In progress, 2 Done). Rows count from 1 below the header, in backlog order.
How: `read` the body with `{"kind":"view","sinceRev":<last rev>}`, then `update` with one `replace` per cell, target `{"kind":"cell","table":…,"row":n,"col":4}`, `ifRev` = that read's rev, content `<?claude block x?>` with `x` a dropdown chip.
Last sync: doc rev 30 (2026-10-31). Rows 1–10 and 12–14 Done; row 11 In progress; rows 15 (unrestricted topic, deferred, D20) and 16–18 Not started. Row 11 (scenario scripts, pitch, backup video) stays In progress until 3.4 is recorded.

Notion mirror ("Hydra Stream — Build HQ", ids in the `notion-build-hq` memory) is secondary to this file. Last sync 2026-10-31: roadmap rows match the checkboxes here (3.4 and 4.2 Not started), decisions D1–D20, and the HQ page body (status callouts, challenge table, measurements, diagrams, commands, layout), which goes stale unless refreshed with the rows. In auto mode, Notion writes go through when you ask for the sync; unrequested ones were denied. Notion's SQL query tool needs a Business plan; find rows with `notion-search` scoped to the data source.

## Session log (newest first)

- **2026-10-31 · 3.5 pitch deck done; Phases 2–4 committed.** Eight commits on `main` by area (api, mesh, broker, sdk, observer, cmd, scripts, docs), each building and vetting on its own, after `go vet` and `go test -race` passed; you push. Deck `docs/hydra-stream-pitch.pptx` (format: .pptx, your choice) validated and visually checked slide by slide. Allow rules for Notion create-pages and blueprint updates added to `.claude/settings.local.json` (git-ignored). Next: 4.2.
- **2026-10-31 · Notion synced.** Roadmap rows 2.1, 2.2, 3.1–3.3 and 4.1 set Done with notes; 3.4 got recording instructions; new row and step 3.5, pitch deck; decisions D9–D20 added (checked for duplicates); HQ page body refreshed, it still said Phase 1. Checkbox 4.1 closed here. Next: 3.5, format pending your answer.
- **2026-10-31 · 4.1 P1 done.** Residency-aware spool with lock-free parallel drain (D19); the checker learned `-spool` and the `jurisdiction-down` scenario; the demo got step 6, all of India dark; safety nets for orphaned brokers after an orphan held a port; unrestricted topic deferred (D20). Final checks: demo 4,737 of 4,737 (1.72 s), brownout 6,219 of 6,219 (1.39 s), jurisdiction-down with spool 4,708 of 4,708 (2.08 s), narrated demo 16,969 of 16,969.
- **2026-10-31 · Phase 4 started.** SDK hedging (D17). The checker drove a hardening pass (D18): leader lease, placement cadence and traffic rule, an evacuation fast path, a per-hand-off election timeout via `ReloadConfig`, retries after failed transfers; demo script heals between faults. Next: spool.
- **2026-10-31 · Phase 3 done except the video.** Leadership placement (§6.4, D14) with a mesh `Cost` estimator; per-producer pause rhythm (D12); `hydra check` with five scenarios (D16); detours A/B switch; `scripts/demo.sh`; deadlines and backoff tuned after the checker caught a 3.09 s brownout pause (D15). Blueprint backlog synced (rows 8, 10, 14 Done; 11 In progress). Notion still pending. Next: 3.4 video (you), then Phase 4.
- **2026-10-31 · Phase 2 done.** Routing with in-jurisdiction detours and hysteresis (§5.6, test proves a faster foreign relay is never used); `hydra faults`, `status`, `load`, `hop`; pinned SDK client for demos (D11); fsync made opt-in after measuring a 40–50 ms fsync cost per commit on macOS (D9); state-machine pause tracking (D12); observer and dashboard (D13). Gate G2 passed with the numbers above. Next: 3.1.
- **2026-10-31 · Phase 1 done.** Built `internal/mesh` (header, dispatch, M1–M3, relay splice, probes, receiver-side delay, faults), `internal/broker` (Raft per partition over the mesh, gob FSM with idempotence and retention, edge API with R3/R4, follower forwarding over mesh HTTP, down-site management plane), `internal/sdk` (nearest-first brokers, one batch in flight per partition, jittered backoff, fail-closed reads), `internal/testkit`, `hydra broker|produce|fetch`, `scripts/up.sh` and `down.sh`. Tests: FSM unit, mesh residency and faults, 3-broker failover, SDK exactly-once through failover. Next: 2.1.
- **2026-10-31 · Phase 0 done.** Installed Go 1.27.3 (Homebrew). Wrote `topology.json`, `internal/topo` (parse, validate, RTT lookup, residency predicate, placement) with tests, `internal/api` wire types, `hydra topo`, and the CONTRACTS, DECISIONS and PLAN docs. Decisions D1–D8 recorded. Next: 1.1.
