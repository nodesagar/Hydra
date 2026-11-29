# Hydra Stream

A Kafka-style message broker that keeps every record inside its legal jurisdiction and keeps working when a site goes down.

Built in Go for a hackathon. Standard library plus `hashicorp/raft` only.

## The problem

Data-residency laws (GDPR and others) say some records must never leave a region. Most streaming systems replicate across regions by default, so teams end up running a separate cluster per region by hand. Hydra makes residency part of the broker itself: a record labelled `EU` is stored, replicated and served only on EU sites.

## How it works

- **Topology.** `topology.json` defines jurisdictions (EU, IN, US), each with 3 sites. One broker runs per site.
- **Partitions.** Each partition id looks like `payments.EU.2`. Every partition is its own Raft group, and its voters are the sites of its home jurisdiction only.
- **Residency check.** A single rule (`topo.Topology.Allowed`) decides whether a label may live on a site. Wrong-label writes, foreign reads and foreign hops are refused and counted.
- **Mesh.** Brokers talk over a custom broker-to-broker stream layer with ping probes, RTT tracking, relays and fault injection (latency, packet loss, link down). Raft and request forwarding both run over it.
- **Edge API.** JSON over HTTP: produce (forwarded to the leader), fetch, commit, offsets, metadata, live state, faults.
- **Client SDK.** Partitioner, idempotent producer, retries with backoff.

```
client ──HTTP──> any broker in the jurisdiction ──mesh──> partition leader
                                                         │ Raft
                                    ┌────────────────────┼────────────────────┐
                                  eu-fra               eu-ams               eu-par
```

## Results so far

Measured 2026-10-31 on one laptop, with the WAN latencies simulated:

- Leader killed in-process: writes resume in **1.16 s**.
- Real `kill -9` of a partition leader process: the next write lands in **1.93 s**, including CLI start-up.
- The restarted broker catches up from its on-disk Raft log.
- Measured RTTs match the simulated matrix (eu-fra to eu-ams: 8.7 ms measured, 8 ms simulated).

## Run it

Requires Go.

```bash
go vet ./... && go test -race ./...     # unit tests plus clusters that kill leaders
go run ./cmd/hydra topo                 # validate and print the topology

scripts/up.sh                           # build and start one broker per site
bin/hydra produce -site eu-par -label EU -key k -value v
bin/hydra fetch   -site eu-ams -label EU -partition 0
curl -s 127.0.0.1:7101/v1/state | jq    # links, Raft groups, counters
scripts/down.sh                         # stop; rm -rf data to reset
```

## Layout

| Path | What it holds |
|---|---|
| `cmd/hydra` | single binary and its subcommands |
| `internal/topo` | topology, placement, residency rule, simulated RTT |
| `internal/mesh` | broker-to-broker streams, relays, probes, faults |
| `internal/broker` | Raft group per partition, state machine, edge API |
| `internal/api` | edge API wire types |
| `internal/sdk` | client used by the CLI and tests |
| `docs/` | `CONTRACTS.md` (interfaces), `DECISIONS.md` (design choices), `PLAN.md` (status) |

## Status

Phase 1 is done: brokers produce, commit and fetch, and the cluster survives a leader kill. Next up: latency-aware relay routing, a load generator, a live observer and an end-to-end checker. See `docs/PLAN.md`.
