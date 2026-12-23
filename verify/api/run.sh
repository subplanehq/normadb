#!/bin/sh
# End to end: the real program on RustFS in Docker, driven through its HTTP API, while the engine is
# killed again and again. Needs Docker.
#
#     verify/api/run.sh [SEEDS] [STEPS] [calm]
#
# "calm" leaves out the kills.
set -eu
cd "$(dirname "$0")/../.."
export PATH="$HOME/.blood/bin:$PATH" BLOOD_QUERY_V2_COLD=1
RUSTFS=rustfs/rustfs@sha256:2b7ab5b97481d4670de29826b09999ec809ad94e1825cec39642023477742620   # 1.1.0
SEEDS=${1:-4}
STEPS=${2:-300}
MODE=${3:-rough}
PORT=${PORT:-19530}
API=$((PORT + 1))

tmp=$(mktemp -d)
name="norma-api-$$"
db=
clean() {
    [ -z "$db" ] || kill "$db" 2>/dev/null || true
    docker rm -f "$name" >/dev/null 2>&1 || true
    rm -rf "$tmp"
}
trap clean EXIT
trap 'exit 1' INT TERM
export AWS_ACCESS_KEY_ID=testkey AWS_SECRET_ACCESS_KEY=testsecret

blood build --release engine/app -o "$tmp/normadb" >/dev/null
blood build --release verify/api -o "$tmp/api" >/dev/null
"$tmp/normadb" new-key > "$tmp/key"
NORMA_KEY=$(sed -n 's/^key[^:]*: *//p' "$tmp/key"); export NORMA_KEY
mkdir "$tmp/data"
cat > "$tmp/norma.toml" <<J
listen = "127.0.0.1:$API"
node = "node-1"
data = "$tmp/data"
[bucket]
endpoint = "http://127.0.0.1:$PORT"
name = "norma"
[[key]]
name = "verify"
digest = "$(sed -n 's/^digest[^:]*: *//p' "$tmp/key")"
rights = ["read", "write", "branch", "merge", "snapshot", "permissions", "ontology", "purge", "declare_destroyed", "admin"]
all_namespaces = true
names_callers = true
J

docker run -d --name "$name" -p 127.0.0.1:$PORT:9000 -e RUSTFS_ACCESS_KEY=testkey -e RUSTFS_SECRET_KEY=testsecret \
    -e RUSTFS_CONSOLE_ENABLE=false "$RUSTFS" >/dev/null
n=0
until curl -sS -f -m 5 -o /dev/null --aws-sigv4 aws:amz:us-east-1:s3 -u testkey:testsecret -X PUT "http://127.0.0.1:$PORT/norma" 2>/dev/null; do
    n=$((n + 1)); [ $n -lt 60 ] || { echo "WRONG: the storage didn't start"; exit 1; }
    sleep 0.5
done

"$tmp/normadb" run "$tmp/norma.toml" 2> "$tmp/log" & db=$!
n=0
# Any HTTP answer will do, also a refusal.
until curl -s -m 2 -o /dev/null "http://127.0.0.1:$API/v1/me"; do
    n=$((n + 1)); [ $n -lt 60 ] || { echo "WRONG: the engine didn't start"; tail -20 "$tmp/log"; exit 1; }
    sleep 0.5
done

bad=0
seed=1
while [ "$seed" -le "$SEEDS" ]; do
    "$tmp/api" "http://127.0.0.1:$API" "$seed" "$STEPS" & pid=$!
    kills=0
    if [ "$MODE" != calm ]; then
        while sleep 3; kill -0 $pid 2>/dev/null; do
            pkill -KILL -P "$db" -f 'normadb engine' && kills=$((kills + 1)) || true
        done
    fi
    wait $pid || bad=1
    echo "seed $seed: the engine was killed $kills times"
    seed=$((seed + 1))
done
"$tmp/api" "http://127.0.0.1:$API" 1 twins || bad=1
[ $bad = 0 ] && echo "No violations" || { echo "THERE WERE VIOLATIONS"; tail -20 "$tmp/log"; }
exit $bad
