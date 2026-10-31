#!/usr/bin/env bash
# Stop every broker and the observer started by scripts/up.sh. Data in data/ is kept.
# Waits for each process to exit (SIGKILL after 5 s) so a restart never meets a busy port.
cd "$(dirname "$0")/.."
pids=()
for f in data/*.pid; do
  [ -e "$f" ] || continue
  pid=$(cat "$f")
  kill "$pid" 2>/dev/null && pids+=("$pid")
  rm -f "$f"
done
for _ in $(seq 50); do
  alive=0
  for pid in "${pids[@]}"; do kill -0 "$pid" 2>/dev/null && alive=1; done
  [ "$alive" = 0 ] && break
  sleep 0.1
done
for pid in "${pids[@]}"; do kill -9 "$pid" 2>/dev/null && echo "killed $pid after 5 s"; done
echo "brokers stopped"
