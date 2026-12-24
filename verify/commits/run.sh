#!/bin/sh
# Gate C on this machine: commits against RustFS and SeaweedFS in Docker, while replies get lost and
# the server stalls, dies or loses its power. Needs root, Docker, ext4 and Python 3.
#
#     verify/commits/run.sh [SECONDS_PER_RUN] [RustFS|SeaweedFS] [races]
#
# The server's files live on their own ext4 file system. The power cut shuts that file system down
# without writing anything back, so whatever the server hasn't synced is gone, as after a real one. The
# cache inside a disk isn't covered.
set -eu
cd "$(dirname "$0")/../.."
export PATH="$HOME/.blood/bin:$PATH" BLOOD_QUERY_V2_COLD=1
RUSTFS=rustfs/rustfs@sha256:2b7ab5b97481d4670de29826b09999ec809ad94e1825cec39642023477742620   # 1.1.0
HAPROXY=haproxy@sha256:b0277d2d1dd31051fc74fe5f81b3ed1c9df10046b43a5ec3cf7eb3ce1e7a7d62 # 3.2.29
WEED=chrislusf/seaweedfs@sha256:99e4fa17c0e5e449e75faa67957a6216b4c342f9c5ab868474c25d5f028c3aef # 4.59
SECS=${1:-30}
ONLY=${2:-}
PORT=${PORT:-19330}
# "races" leaves out the timing runs.
WHAT=${3:-all}

tmp=$(mktemp -d)
name="norma-commits-$$"
clean() {
    docker rm -f "$name" "$name-tls" >/dev/null 2>&1 || true
    umount "$tmp/disk" 2>/dev/null || true
    rm -rf "$tmp"
}
trap clean EXIT
trap 'exit 1' INT TERM
export AWS_ACCESS_KEY_ID=testkey AWS_SECRET_ACCESS_KEY=testsecret
cat > "$tmp/s3.json" <<J
{"identities":[{"name":"t","credentials":[{"accessKey":"testkey","secretKey":"testsecret"}],"actions":["Admin","Read","Write","List","Tagging"]}]}
J
chmod 755 "$tmp"; chmod 644 "$tmp/s3.json"
mkdir "$tmp/tls"
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -days 2 -subj /CN=localhost -keyout "$tmp/tls/k" -out "$tmp/tls/c" 2>/dev/null
cat "$tmp/tls/k" "$tmp/tls/c" > "$tmp/tls/pem"; chmod 755 "$tmp/tls"; chmod 644 "$tmp/tls"/*
cat > "$tmp/tls/haproxy.cfg" <<J
defaults
    mode http
    timeout connect 2s
    timeout client 30s
    timeout server 30s
listen to_tls
    bind 127.0.0.1:$((PORT + 2))
    server s 127.0.0.1:$((PORT + 3)) ssl verify required ca-file /tls/c verifyhost localhost
listen from_tls
    bind 127.0.0.1:$((PORT + 3)) ssl crt /tls/pem
    server s 127.0.0.1:$PORT
J
blood build --release verify/commits -o "$tmp/commits" >/dev/null

s3() { curl -sS -f -m 5 -o /dev/null --aws-sigv4 aws:amz:us-east-1:s3 -u testkey:testsecret "$@"; }

create() {
    case "$1" in
    RustFS) docker create --name "$name" -p 127.0.0.1:$PORT:9000 -v "$tmp/disk:/data" -e RUSTFS_ACCESS_KEY=testkey \
        -e RUSTFS_SECRET_KEY=testsecret -e RUSTFS_CONSOLE_ENABLE=false "$RUSTFS" ;;
    SeaweedFS*) docker create --name "$name" -p 127.0.0.1:$PORT:8333 -v "$tmp/disk:/data" -v "$tmp/s3.json:/etc/s3.json:ro" "$WEED" \
        server -s3 -s3.config=/etc/s3.json -dir=/data -volume.max=0 -master.volumeSizeLimitMB=64 ;;
    esac >/dev/null
}
up() {
    docker start "$name" >/dev/null
    n=0
    # SeaweedFS lists objects some seconds before it can read or write them.
    until s3 -X PUT --data-binary ready "http://127.0.0.1:$PORT/gate-c/ready" 2>/dev/null && s3 "http://127.0.0.1:$PORT/gate-c/ready" 2>/dev/null; do
        [ "${1:-}" != new ] || s3 -X PUT "http://127.0.0.1:$PORT/gate-c" 2>/dev/null || true
        n=$((n + 1)); [ $n -lt 120 ] || { echo "WRONG: the server didn't start"; docker logs "$name" 2>&1 | tail -5; return 1; }
        sleep 0.5
    done
}
# Everything on the disk that isn't synced is lost.
power_cut() {
    # A new name each time: ext4 syncs a file that is cut to nothing and written again.
    cuts=$((cuts + 1)); mark="$tmp/disk/unsynced-$cuts"
    echo unsynced > "$mark"
    python3 -I -c 'import fcntl, os, struct, sys
fcntl.ioctl(os.open(sys.argv[1], os.O_RDONLY), 0x8004587D, struct.pack("I", 2))' "$tmp/disk"
    docker kill -s KILL "$name" >/dev/null
    umount "$tmp/disk"
    mount -o loop "$tmp/disk.img" "$tmp/disk"
    # Proof that the cut was one.
    if [ -s "$mark" ]; then echo "WRONG: unsynced data survived the power cut"; bad=1; fi
}
bad=0
cuts=0
# race NAME ENDPOINT: fails the script at the end if anything is wrong with the history.
race() {
    echo "$1"
    "$tmp/commits" race "$2" gate-c 4 "$SECS" 32768 | sed 's/^/  /' > "$tmp/out" &
    pid=$!
    times=0
    if [ -n "${3:-}" ]; then
        sleep 5
        # No faults after the writers' time is up, so that the last look at the root has a server.
        end=$(($(date +%s) + SECS - 5))
        while [ "$(date +%s)" -lt $end ] && kill -0 $pid 2>/dev/null; do "$3"; times=$((times + 1)); sleep 5; done
    fi
    wait $pid || true
    [ $times = 0 ] || echo "  $times times"
    cat "$tmp/out"
    grep -q ' 0 violations' "$tmp/out" || bad=1
}
stall() { docker pause "$name" >/dev/null; sleep 5; docker unpause "$name" >/dev/null; }
die() { docker kill -s KILL "$name" >/dev/null; up; }
cut_power() { power_cut; up; }

for server in RustFS SeaweedFS; do
    [ -z "$ONLY" ] || [ "$ONLY" = "$server" ] || continue
    echo "== $server"
    truncate -s 4G "$tmp/disk.img"; mkdir -p "$tmp/disk"; mkfs.ext4 -q -F "$tmp/disk.img"
    mount -o loop "$tmp/disk.img" "$tmp/disk"; chmod 777 "$tmp/disk"
    create $server
    up new
    # Without this, SeaweedFS confirms uploads that it hasn't synced.
    [ "$server" != SeaweedFS ] || echo "fs.configure -locationPrefix=/buckets/ -fsync -apply" | docker exec -i "$name" weed shell >/dev/null 2>&1
    url=http://127.0.0.1:$PORT
    if [ "$WHAT" = all ]; then
    for shape in "1 $SECS 32768 0" "1 $SECS 262144 0" "1 $SECS 32768 1048576" "8 $SECS 32768 0"; do
        set -- $shape
        echo "speed: $1 namespace(s), root $3 bytes, batch $4 bytes"
        "$tmp/commits" speed $url gate-c "$@" | sed 's/^/  /'
    done
    echo "speed through a TLS proxy, there and back (two hops, so an upper bound): 8 namespaces, root 32768 bytes"
    docker run -d --name "$name-tls" --network host -v "$tmp/tls:/tls:ro" "$HAPROXY" haproxy -f /tls/haproxy.cfg >/dev/null
    sleep 1
    "$tmp/commits" speed http://127.0.0.1:$((PORT + 2)) gate-c 8 "$SECS" 32768 0 | sed 's/^/  /'
    docker rm -f "$name-tls" >/dev/null
    fi
    race "race: 4 writers" $url
    python3 -I verify/commits/rough.py $((PORT + 1)) $PORT 1 & proxy=$!
    race "race: lost, late and doubled requests" http://127.0.0.1:$((PORT + 1))
    kill $proxy; wait $proxy || true
    race "race: the server stalls for 5 s, again and again" $url stall
    race "race: the server is killed, again and again" $url die
    race "race: the power fails, again and again" $url cut_power
    docker rm -f "$name" >/dev/null; umount "$tmp/disk"; rm "$tmp/disk.img"
done
[ $bad = 0 ] && echo "No violations" || echo "THERE WERE VIOLATIONS"
exit $bad
