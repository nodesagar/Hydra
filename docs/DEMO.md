# Hydra Stream demo

Everything runs on one laptop: nine brokers (one per city) plus a live dashboard. Simulated delays make the laptop behave like a worldwide network.

## 0. Prerequisites

- Go 1.27+ and `jq` (`brew install go jq`)
- Run every command from the repo root.

```bash
go vet ./... && go test -race ./...   # optional: everything green before a demo
go run ./cmd/hydra topo               # check topology.json and print the 9 sites
```

## 1. Start and stop

```bash
scripts/up.sh      # builds bin/hydra, starts 9 brokers + the observer
                   # dashboard: http://127.0.0.1:7100/   logs: data/logs/
scripts/down.sh    # stop everything
rm -rf data        # wipe all stored data (fresh start)
```

Open **http://127.0.0.1:7100/** and keep it on screen the whole time.

## 2. One-command demo (recommended)

```bash
scripts/up.sh
scripts/demo.sh            # press Enter to move to the next step
AUTO=1 scripts/demo.sh     # or let it advance on its own (rehearsals, recording)
```

The script narrates steps 0–8 below and ends with the checker's verdict.

## 3. Manual demo, step by step

Use this to drive the demo by hand, or if the script fails mid-way.

### Step 0 · Start producers (the fake shops)

```bash
# Shops in Frankfurt, Paris, Mumbai, Virginia write stamped records and verify them at the end
bin/hydra check -scenario none -duration 30m -sites eu-fra,eu-par,in-mum,us-east -spool data/spool > data/logs/demo-check.log 2>&1 &

# Or a simple live load with per-second throughput, p99 and stalls
bin/hydra load -sites eu-par,in-hyd,us-east -rate 20
```

### Step 1 · Baseline

```bash
bin/hydra status          # sites, routes, residency matrix, partition leaders
```

Say: *three regions, three offices each; every country's data sits only on its own row of the matrix.*

### Step 2 · Problem 1: data stays in its country

Each command below is **supposed to fail**. The output names the check that refused it.

```bash
bin/hydra produce -site eu-par -label EU -value x -broker us-east   # EU data handed to a US office: refused
bin/hydra fetch   -site us-east -label EU -broker eu-fra            # US client reads EU data: refused
bin/hydra hop -site eu-fra -dst us-east -label EU                   # EU stream sent to the US: sender refuses
bin/hydra hop -site eu-fra -dst us-east -via eu-ams -label EU -bypass   # buggy sender: the relay refuses
bin/hydra hop -site eu-fra -dst us-east -label EU -bypass           # buggy sender, direct: the receiver refuses
```

Say: *three independent locks; even a buggy broker can't leak data.*

### Step 3 · Problem 2: slow roads, detour

```bash
bin/hydra faults -link eu-fra,eu-par,300,5               # Frankfurt⇄Paris +300 ms, 5% loss
# watch: traffic reroutes through Amsterdam (still inside the EU)
bin/hydra faults -link eu-fra,eu-par,300,5 -no-detours   # A/B: detours off, latency jumps
bin/hydra faults -link eu-fra,eu-par,300,5               # detours back on
bin/hydra faults -clear                                  # heal
```

`faults` replaces the whole fault state each time, so every command lists all the faults you want active.

### Step 4 · Brownout, then blackout of a busy EU site

```bash
bin/hydra status          # pick the site leading the most EU partitions, e.g. eu-fra
bin/hydra faults -link eu-fra,eu-par,200 -link eu-fra,eu-ams,200              # it gets slow: leaders move away
bin/hydra faults -link eu-fra,eu-par,200 -link eu-fra,eu-ams,200 -down eu-fra # then it dies: EU barely notices
```

### Step 5 · Problem 3: sudden site outage

```bash
bin/hydra faults -down in-mum      # a busy India office dies without warning
```

Say: *India's writes pause for under 3 seconds and carry on; EU and US never notice.*

### Step 6 · A whole country goes dark

```bash
bin/hydra faults -down in-mum,in-hyd,in-del
```

Say: *no office outside India may legally hold India's data, so the Mumbai app saves to a local spool on its own machine, inside India.*

### Step 7 · Heal

```bash
bin/hydra faults -clear            # every site rejoins and catches up; the spool drains in order
```

### Step 8 · Proof

```bash
kill -INT %1                       # stop the checker started in step 0 (or: kill -INT <pid>)
sed -n '/^PROPERTY/,$p' data/logs/demo-check.log
```

The checker reads everything back and reports: **no loss, no duplicates, order kept, residency clean, pauses within budget.**

## 4. Handy commands

```bash
bin/hydra produce -site eu-par -label EU -key k -value v      # send one record
bin/hydra produce -site eu-par -label EU -value v -n 100      # send 100
bin/hydra fetch   -site eu-ams -label EU -partition 0         # read them back
bin/hydra faults                                              # show current faults
bin/hydra check -scenario demo -duration 40s                  # self-verifying run through every fault
                                                              # scenarios: none, slow-link, site-down,
                                                              # brownout, jurisdiction-down, demo
curl -s 127.0.0.1:7101/v1/state | jq                          # one broker's raw state (7101–7109)
tail -f data/logs/eu-fra.log                                  # one broker's log
```

## 5. Sites and ports

| Region | Sites (API port) |
|---|---|
| EU | eu-fra 7101 · eu-par 7102 · eu-ams 7103 |
| IN | in-mum 7104 · in-hyd 7105 · in-del 7106 |
| US | us-east 7107 · us-cen 7108 · us-west 7109 |

Dashboard 7100 · broker-to-broker mesh 7201–7209.

## 6. If something goes wrong

| Symptom | Fix |
|---|---|
| `FAILED to start …` from `up.sh` | A port is busy: `scripts/down.sh`, then retry. The reason is in `data/logs/<site>.log` |
| Weird leftover state | `scripts/down.sh && rm -rf data && scripts/up.sh` |
| A fault is stuck | `bin/hydra faults -clear` |
| Live demo breaks | Play the backup video (PLAN step 3.4) |
