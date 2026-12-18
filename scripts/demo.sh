#!/usr/bin/env bash
# MiniRaft demo: 3 nodes, leader crash, failover, restart.
# Safe to run repeatedly; uses ports 7001-7003.
set -euo pipefail
cd "$(dirname "$0")/.."

PEERS="n1=127.0.0.1:7001,n2=127.0.0.1:7002,n3=127.0.0.1:7003"
DATA="$(mktemp -d /tmp/miniraft-demo.XXXXXX)"
PIDS=()

cleanup() { kill "${PIDS[@]}" 2>/dev/null || true; }
trap cleanup EXIT

echo "==> starting 3 nodes (data dir: $DATA)"
for id in n1 n2 n3; do
  ./bin/node -id "$id" -peers "$PEERS" -data "$DATA" >"$DATA/$id.log" 2>&1 &
  PIDS+=($!)
done
sleep 2
./bin/miniraftctl status

echo
echo "==> writing two keys"
./bin/miniraftctl set course mca
./bin/miniraftctl set project miniraft

echo
echo "==> killing the LEADER mid-traffic"
LEADER_ID="$(./bin/miniraftctl status | grep state=leader | grep -o 'id=n[0-9]' | cut -d= -f2)"
LEADER_PID_IDX=$(( ${LEADER_ID#n} - 1 ))
kill "${PIDS[$LEADER_PID_IDX]}"
unset "PIDS[$LEADER_PID_IDX]"
sleep 3
./bin/miniraftctl status

echo
echo "==> data survived the crash:"
echo "    course  = $(./bin/miniraftctl get course)"
echo "    project = $(./bin/miniraftctl get project)"

echo
echo "==> writing through the NEW leader"
./bin/miniraftctl set after failover
echo "    after   = $(./bin/miniraftctl get after)"

echo
echo "==> restarting the crashed node; it must rejoin and catch up"
./bin/node -id "$LEADER_ID" -peers "$PEERS" -data "$DATA" >>"$DATA/$LEADER_ID.log" 2>&1 &
PIDS+=($!)
sleep 3
./bin/miniraftctl status

echo
echo "==> done. (dashboard: http://127.0.0.1:7001/)"
