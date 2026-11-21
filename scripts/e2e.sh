#!/usr/bin/env bash
# End-to-end run against a real uvicorn process:
#   1. start server, submit a racing job, confirm the retry wins
#   2. submit a slow job, SIGKILL the server mid-flight, restart, check state
#   3. confirm the published ZIP and winner record survive
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
PORT="${PORT:-8765}"
DATA="$(mktemp -d /tmp/ci-e2e-XXXXXX)"
export PYTHONPATH="$ROOT/.pylibs:$ROOT"
export CI_PACKAGER_DATA_DIR="$DATA"
BASE="http://127.0.0.1:$PORT"
PID=""

cleanup() {
  [ -n "$PID" ] && kill "$PID" 2>/dev/null || true
  wait 2>/dev/null || true
}
trap cleanup EXIT

start_server() {
  python3 -m uvicorn app.main:app --host 127.0.0.1 --port "$PORT" --no-access-log \
    >"$DATA/server.log" 2>&1 &
  PID=$!
  for _ in $(seq 1 100); do
    if curl -fsS "$BASE/healthz" >/dev/null 2>&1; then return 0; fi
    sleep 0.1
  done
  echo "server failed to start"; cat "$DATA/server.log"; exit 1
}

submit() { # files... via form
  curl -fsS -X POST "$BASE/jobs" "$@"
}

echo "== data dir: $DATA"
start_server
echo "server pid=$PID"

printf 'alpha\n' >"$DATA/a.txt"
mkdir -p "$DATA/in/src"
printf 'print(1)\n' >"$DATA/in/src/m.py"

echo "-- 1) race: slow round 1 vs fast retry"
JOB=$(submit \
  -F "files=@$DATA/a.txt;filename=a.txt" \
  -F "files=@$DATA/in/src/m.py;filename=src/m.py" \
  -F "first_delay_seconds=3" \
  -F "retry_delay_seconds=0.1" \
  -F "first_wait_seconds=0.5" | jq -r .job_id)
echo "job=$JOB"
sleep 1.2
curl -fsS "$BASE/jobs/$JOB" | jq -c '{state,winner_round,attempts:[.attempts[]|{round,state}]}'
sleep 3.5
MID=$(curl -fsS "$BASE/jobs/$JOB")
echo "$MID" | jq -c '{state,winner_round,attempts:[.attempts[]|{round,state}],sha:.artifact.sha256}'
SHA=$(echo "$MID" | jq -r .artifact.sha256)
curl -fsS "$BASE/jobs/$JOB/artifact" -o "$DATA/winner.zip"
unzip -l "$DATA/winner.zip" | sed -n '1,10p'
python3 - "$DATA/winner.zip" "$SHA" <<'PY'
import hashlib, sys, zipfile
path, expected = sys.argv[1], sys.argv[2]
digest = hashlib.sha256(open(path,'rb').read()).hexdigest()
assert digest == expected, (digest, expected)
assert zipfile.ZipFile(path).testzip() is None
print("zip verified, sha ok")
PY

echo "-- 2) restart durability: submit slow job, SIGKILL, restart"
SLOW=$(submit -F "files=@$DATA/a.txt;filename=a.txt" \
  -F "first_delay_seconds=30" -F "retry_delay_seconds=30" \
  -F "first_wait_seconds=5" -F "max_runtime_seconds=60" | jq -r .job_id)
echo "slow job=$SLOW"
sleep 0.7
kill -9 "$PID"; wait "$PID" 2>/dev/null || true
echo "killed server"
start_server
echo "server restarted pid=$PID"
for _ in $(seq 1 50); do
  ST=$(curl -fsS "$BASE/jobs/$SLOW" | jq -r .state)
  [ "$ST" != "running" ] && break
  sleep 0.1
done
curl -fsS "$BASE/jobs/$SLOW" | jq -c '{state,detail,attempts:[.attempts[]|{round,state}]}'
[ "$ST" = "interrupted" ] || { echo "expected interrupted, got $ST"; exit 1; }

echo "-- 3) published artifact + winner record survive restart"
curl -fsS "$BASE/jobs/$JOB" | jq -c '{state,winner_round,sha:.artifact.sha256}'
curl -fsS "$BASE/jobs/$JOB/artifact" -o "$DATA/after-restart.zip"
cmp "$DATA/winner.zip" "$DATA/after-restart.zip" && echo "zip identical after restart"
curl -fsS "$BASE/jobs/$JOB/winner" | jq -c .
curl -fsS "$BASE/winners" | jq -c '[.[]|{job_id,round,sha256}]'
[ "$(curl -fsS "$BASE/jobs/$JOB" | jq -r .artifact.sha256)" = "$SHA" ] || exit 1

echo "-- 4) docs + openapi reachable"
curl -fsS -o /dev/null -w 'docs=%{http_code}\n' "$BASE/docs"
curl -fsS -o /dev/null -w 'openapi=%{http_code}\n' "$BASE/openapi.json"

echo "-- 5) absolute runtime cap: no late retry, no post-cap ZIP, procs reaped"
CAP=$(submit -F "files=@$DATA/a.txt;filename=a.txt" \
  -F "first_fail=true" -F "retry_delay_seconds=30" \
  -F "first_wait_seconds=0.1" -F "max_runtime_seconds=1" | jq -r .job_id)
echo "cap job=$CAP"
for _ in $(seq 1 100); do
  CAP_STATE=$(curl -fsS "$BASE/jobs/$CAP" | jq -r .state)
  [ "$CAP_STATE" != "running" ] && break
  sleep 0.1
done
curl -fsS "$BASE/jobs/$CAP" | jq -c '{state,detail,attempts:[.attempts[]|{round,state}]}'
[ "$CAP_STATE" = "failed" ] || { echo "expected failed, got $CAP_STATE"; exit 1; }
curl -fsS "$BASE/jobs/$CAP" | jq -e '.detail | test("runtime limit")' >/dev/null
curl -fsS "$BASE/jobs/$CAP" | jq -e '[.attempts[].state] | all(. == "failed")' >/dev/null
[ "$(curl -s -o /dev/null -w '%{http_code}' "$BASE/jobs/$CAP/artifact")" = "404" ] \
  || { echo "cap job must not publish an artifact"; exit 1; }
# A still-running executor at the cap must be terminated and reaped.
SLOW_CAP=$(submit -F "files=@$DATA/a.txt;filename=a.txt" \
  -F "first_delay_seconds=30" -F "retry_delay_seconds=30" \
  -F "first_wait_seconds=0.1" -F "max_runtime_seconds=1" | jq -r .job_id)
for _ in $(seq 1 100); do
  ST=$(curl -fsS "$BASE/jobs/$SLOW_CAP" | jq -r .state)
  [ "$ST" != "running" ] && break
  sleep 0.1
done
[ "$ST" = "failed" ] || { echo "expected slow-cap job failed, got $ST"; exit 1; }
for _ in $(seq 1 50); do
  # Scope to this job's own executors; the SIGKILL restart test above leaves
  # orphans of a different job behind on purpose (SIGKILL cannot run cleanup).
  pgrep -f "[a]pp.executor.*$SLOW_CAP" >/dev/null || break
  sleep 0.1
done
if pgrep -af "[a]pp.executor.*$SLOW_CAP"; then
  echo "executor process leaked past the runtime cap"; exit 1
fi
echo "runtime cap enforced, executors reaped"

echo "-- 6) ZIP published before the cap stays downloadable afterwards"
EARLY=$(submit -F "files=@$DATA/a.txt;filename=a.txt" \
  -F "first_delay_seconds=0.1" -F "retry_delay_seconds=30" \
  -F "first_wait_seconds=0.05" -F "max_runtime_seconds=1" | jq -r .job_id)
for _ in $(seq 1 100); do
  EST=$(curl -fsS "$BASE/jobs/$EARLY" | jq -r .state)
  [ "$EST" != "running" ] && break
  sleep 0.1
done
[ "$EST" = "succeeded" ] || { echo "expected early job succeeded, got $EST"; exit 1; }
EARLY_SHA=$(curl -fsS "$BASE/jobs/$EARLY" | jq -r .artifact.sha256)
sleep 1.3  # past the absolute cap; the straggler retry is stood down
curl -fsS "$BASE/jobs/$EARLY" | jq -c '{state,winner_round,sha:.artifact.sha256}'
[ "$(curl -fsS "$BASE/jobs/$EARLY" | jq -r .artifact.sha256)" = "$EARLY_SHA" ] \
  || { echo "published artifact changed after the cap"; exit 1; }
curl -fsS "$BASE/jobs/$EARLY/artifact" -o "$DATA/early.zip"
[ "$(sha256sum "$DATA/early.zip" | cut -d' ' -f1)" = "$EARLY_SHA" ] \
  || { echo "downloaded zip hash mismatch after the cap"; exit 1; }
curl -fsS "$BASE/jobs/$EARLY/winner" | jq -e '.sha256 == $sha' --arg sha "$EARLY_SHA" >/dev/null
echo "pre-cap publication survives the cap"

echo "E2E OK ($DATA)"
