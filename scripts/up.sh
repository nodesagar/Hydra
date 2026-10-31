#!/usr/bin/env bash
# Build hydra and start one broker per site in topology.json.
# Logs: data/logs/<site>.log. Pids: data/<site>.pid. Stop with scripts/down.sh.
set -euo pipefail
cd "$(dirname "$0")/.."
go build -o bin/hydra ./cmd/hydra
mkdir -p data/logs
for site in $(bin/hydra topo -names); do
  if [ -e "data/$site.pid" ] && kill -0 "$(cat "data/$site.pid")" 2>/dev/null; then
    echo "$site already running"; continue
  fi
  bin/hydra broker -site "$site" >"data/logs/$site.log" 2>&1 &
  echo $! >"data/$site.pid"
done
if ! { [ -e data/observer.pid ] && kill -0 "$(cat data/observer.pid)" 2>/dev/null; }; then
  bin/hydra observer >data/logs/observer.log 2>&1 &
  echo $! >data/observer.pid
fi
sleep 1
for f in data/*.pid; do # a process that died at once (busy port, bad flag) is reported, not hidden
  kill -0 "$(cat "$f")" 2>/dev/null || { echo "FAILED to start $(basename "$f" .pid): $(tail -1 "data/logs/$(basename "$f" .pid).log")"; status=1; }
done
[ "${status:-0}" = 0 ] || exit 1
echo "brokers and observer started; dashboard http://$(jq -r .observer topology.json)/ ; logs in data/logs/; stop with scripts/down.sh"
