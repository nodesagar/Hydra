# Hydra Stream

Hackathon build of a Kafka-style broker that keeps every record inside its legal jurisdiction, routes around slow links, and survives a site outage without freezing.

## Start every session here

1. `docs/PLAN.md`: current phase, next action, session log. Update it before ending a session.
2. `docs/CONTRACTS.md`: every interface between components. Code must match it; cite sections as "CONTRACTS §n".
3. `docs/DECISIONS.md`: where and why the build differs from the blueprint.

Blueprint (architecture rationale, roadmap, demo script, backlog with status dropdowns): https://claude.ai/artifact/RFsaKAAaW5gUKXLTyNWRvw, a Claude Docs doc read through the docs connector.

## Rules

- Change an interface only together with CONTRACTS.md and a DECISIONS.md entry.
- The residency predicate exists once: `topo.Topology.Allowed(label, site)`. Never re-implement it.
- Never log, expose or gossip record keys or values (invariant R5).
- Stdlib first. Allowed dependencies: `hashicorp/raft`, `hashicorp/raft-boltdb/v2`, `hashicorp/go-hclog` (raft's logger type). Anything else needs a DECISIONS.md entry first.
- Every non-trivial piece of logic leaves one runnable check; `go test ./...` stays green.
- Mark deliberate shortcuts with `// ponytail:` plus the ceiling and the upgrade path.
- Build in PLAN.md step order; finish a step, with its check, before starting the next.

## Commands

- `go vet ./... && go test -race ./...`: unit tests plus in-process clusters that kill leaders
- `go run ./cmd/hydra topo` validates and prints `topology.json`
- `scripts/up.sh` builds `bin/hydra`, starts one broker per site and the observer (dashboard http://127.0.0.1:7100/; logs in `data/logs/`); `scripts/down.sh` stops them; `rm -rf data` resets all state
- `bin/hydra produce -site eu-par -label EU -key k -value v` and `bin/hydra fetch -site eu-ams -label EU -partition 0`
- `bin/hydra status` (text view of all brokers), `bin/hydra load -sites eu-par,in-hyd,us-east`, `bin/hydra faults -link eu-fra,eu-par,300,5 -down in-del [-no-detours]` / `-clear`, `bin/hydra hop -site eu-fra -dst us-east -label EU [-via eu-ams] [-bypass]`
- `bin/hydra check -scenario demo|brownout|site-down|slow-link|jurisdiction-down [-spool data/spool] [-sites ...]` (tagged run through a fault scenario, then PASS/FAIL on 8 properties; exit code 1 on FAIL); `AUTO=1 scripts/demo.sh` runs the narrated demo, steps 0–8 (drop `AUTO=1` to advance with Enter)
- `curl -s 127.0.0.1:7101/v1/state | jq` shows one broker's links, groups and counters

## Layout

- `internal/topo`: topology, placement, residency predicate, simulated RTT
- `internal/api`: edge HTTP API wire types (CONTRACTS §4, §7, §8)
- `internal/mesh`: broker-to-broker streams, M1–M3, relays, probes, simulated latency, faults (§5)
- `internal/broker`: one site; `fsm.go` state machine (§6.3), `group.go` Raft per partition (§6.1), `placement.go` leadership placement (§6.4), `broker.go` edge API (§4)
- `internal/sdk`: client used by the CLI, load generator and checker: hedging, latency-ordered brokers, `spool.go` (residency-aware spool, §4.4), `admin.go` (management-plane fan-out: states, faults, hop)
- `internal/observer`: dashboard backend (`derive`) and `web/index.html` (embedded, no dependencies)
- `internal/testkit`: throwaway topologies on free ports for tests
- `cmd/hydra`: `main.go` (dispatch, topo, broker, produce/fetch, observer), `ops.go` (faults, status, hop), `load.go` (load generator, shared produce loop), `check.go` (checker, scenarios, residency probes)
- `scripts/`: `up.sh`, `down.sh`, `demo.sh`
- `topology.json`: demo deployment, EU, IN and US × 3 sites; ports 7100 observer, 7101–7109 API, 7201–7209 mesh

## Glossary

- **Jurisdiction**: a legal boundary (EU). Its name is the residency **label**.
- **Site**: a failure domain inside one jurisdiction (eu-fra). One broker per site.
- **Partition id**: `topic.JURISDICTION.index`, for example `payments.EU.2`. One Raft group per partition, voters on every site of its jurisdiction.
