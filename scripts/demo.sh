#!/usr/bin/env bash
# Narrated demo of the three challenges (blueprint "Demo script", PLAN 3.3).
# Start the cluster first (scripts/up.sh) and open the dashboard. Press Enter to advance;
# AUTO=1 advances on its own, for rehearsals and recordings.
set -uo pipefail
cd "$(dirname "$0")/.."
H=bin/hydra
OBS="http://$(jq -r .observer topology.json)"

say()  { printf '\n\033[1m%s\033[0m\n' "$*"; }
run()  { printf '\033[2m$ %s\033[0m\n' "$*"; "$@" || true; }
next() { if [ "${AUTO:-}" = 1 ]; then sleep "${1:-8}"; else read -r -p "  [Enter] " _; fi; }
sites_of() { jq -r --arg j "$1" '.jurisdictions[] | select(.name==$j) | .sites[].name' topology.json; }
busiest()  { # site leading the most partitions of jurisdiction $1
  curl -s "$OBS/api/state" | jq -r --arg j "$1" \
    '[.partitions[] | select(.jurisdiction==$j and .leader != "") | .leader] | group_by(.) | max_by(length) | .[0]'
}
links_from() { # -link flags slowing every link from site $1 to the rest of jurisdiction $2 (+200 ms, D18)
  for p in $(sites_of "$2"); do [ "$p" != "$1" ] && printf -- '-link %s,%s,200 ' "$1" "$p"; done
}

say "0. Producers in Frankfurt, Paris, Mumbai and Virginia write tagged records. The checker is the load: it verifies everything at the end."
$H check -scenario none -duration 30m -sites eu-fra,eu-par,in-mum,us-east -spool data/spool >data/logs/demo-check.log 2>&1 &
CHECK=$!
next 6

say "1. Baseline — dashboard $OBS/ : three jurisdictions, leaders placed near producers, residency matrix diagonal."
run $H status
next

say "2. Residency: every forbidden path is refused by the layer that owns it."
run $H produce -site eu-par -label EU -value x -broker us-east
run $H fetch -site us-east -label EU -broker eu-fra
run $H hop -site eu-fra -dst us-east -label EU
run $H hop -site eu-fra -dst us-east -via eu-ams -label EU -bypass
run $H hop -site eu-fra -dst us-east -label EU -bypass
next

say "3. Slow link Frankfurt⇄Paris (+300 ms, 5% loss): traffic detours through Amsterdam, never through another jurisdiction."
run $H faults -link eu-fra,eu-par,300,5
next 10
say "   A/B: detours off. Paris⇄Frankfurt traffic pays the slow link; watch replica lag and p99."
run $H faults -link eu-fra,eu-par,300,5 -no-detours
next 10
say "   Detours back on."
run $H faults -link eu-fra,eu-par,300,5
next 8
say "   Heal the link before the next fault: one fault at a time."
run $H faults -clear
next 6

S=$(busiest EU)
say "4. Brownout of $S (busiest EU leader site): its leaders move away. Then the blackout costs EU nothing."
# shellcheck disable=SC2046
run $H faults $(links_from "$S" EU)
next 16
# shellcheck disable=SC2046
run $H faults $(links_from "$S" EU) -down "$S"
next 10

S=$(busiest IN)
say "5. Sudden blackout of $S (busiest India leader site): its partitions pause under 3 s; EU and US never notice."
run $H faults -down "$S"
next 10

say "6. All of India goes dark: no broker may legally take India's data. The Mumbai app keeps writing into a local spool on its own machine, inside India; nothing crosses a border."
run $H faults -down "$(sites_of IN | paste -sd, -)"
next 10

say "7. Heal: every site rejoins and catches up from the log; Mumbai's spool drains in order."
run $H faults -clear
next 10

say "8. Proof: stop the producers; the checker reads every partition back and verifies."
kill -INT "$CHECK" 2>/dev/null
wait "$CHECK"
sed -n '/^PROPERTY/,$p' data/logs/demo-check.log
