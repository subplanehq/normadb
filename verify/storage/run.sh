#!/bin/sh
# Runs the S3 client against RustFS and SeaweedFS in Docker, on ports 19310 and 19320. A plain
# bucket must pass, also with the block cache in front of it. Buckets with versioning or Object
# Lock, a wrong secret, a missing bucket and a server that is down must be refused, each for its own
# reason.
set -eu
cd "$(dirname "$0")/../.."
export PATH="$HOME/.blood/bin:$PATH" BLOOD_QUERY_V2_COLD=1
RUSTFS=rustfs/rustfs@sha256:2b7ab5b97481d4670de29826b09999ec809ad94e1825cec39642023477742620   # 1.1.0
WEED=chrislusf/seaweedfs@sha256:99e4fa17c0e5e449e75faa67957a6216b4c342f9c5ab868474c25d5f028c3aef # 4.59

tmp=$(mktemp -d)
trap 'docker rm -f "norma-rustfs-$$" "norma-weed-$$" >/dev/null 2>&1; rm -rf "$tmp"' EXIT
trap 'exit 1' INT TERM
export AWS_ACCESS_KEY_ID=testkey AWS_SECRET_ACCESS_KEY=testsecret
cat > "$tmp/s3.json" <<J
{"identities":[{"name":"t","credentials":[{"accessKey":"testkey","secretKey":"testsecret"}],"actions":["Admin","Read","Write","List","Tagging"]}]}
J
chmod 755 "$tmp"; chmod 644 "$tmp/s3.json"
docker run -d --name "norma-rustfs-$$" -p 127.0.0.1:19310:9000 -e RUSTFS_ACCESS_KEY=testkey \
    -e RUSTFS_SECRET_KEY=testsecret -e RUSTFS_CONSOLE_ENABLE=false "$RUSTFS" >/dev/null
docker run -d --name "norma-weed-$$" -p 127.0.0.1:19320:8333 -v "$tmp:/etc/w:ro" "$WEED" \
    server -s3 -s3.config=/etc/w/s3.json -dir=/data -volume.max=0 -master.volumeSizeLimitMB=64 >/dev/null
blood build verify/storage -o "$tmp/storage" >/dev/null

s3() { curl -sS -f -m 20 -o /dev/null --aws-sigv4 aws:amz:us-east-1:s3 -u testkey:testsecret "$@"; }
versioning() {
    s3 -X PUT --data "<VersioningConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Status>$2</Status></VersioningConfiguration>" "$1?versioning"
}
bad=0
# expect WORDS SERVER BUCKET: the words must be in what the program says.
expect() {
    out=$(timeout 60 "$tmp/storage" "$2" "$3" "$tmp/cache" 2>&1) && code=0 || code=$?
    case "$1" in ok) want=0; words="startup check: ok" ;; *) want=1; words=$1 ;; esac
    if [ "$code" = "$want" ] && printf '%s' "$out" | grep -qF "$words"; then
        echo "ok    $3: $words"
        printf '%s\n' "$out" | grep -E 'overwrites|16 KiB' || true
    else
        echo "WRONG $3: wanted '$words' and exit $want, got exit $code:"; printf '%s\n' "$out"; bad=1
    fi
}
for server in RustFS=http://127.0.0.1:19310 SeaweedFS=http://127.0.0.1:19320; do
    url=${server#*=}
    echo "${server%%=*}"
    n=0
    until s3 -X PUT "$url/plain" 2>/dev/null; do
        n=$((n + 1)); [ $n -lt 60 ] || { echo "it didn't start"; exit 1; }
        sleep 1
    done
    s3 -X PUT "$url/versioned"; versioning "$url/versioned" Enabled
    s3 -X PUT "$url/suspended"; versioning "$url/suspended" Suspended
    s3 -X PUT -H "x-amz-bucket-object-lock-enabled: true" "$url/locked"
    expect ok "$url" plain
    for b in versioned suspended locked; do expect "UNFIT: the bucket has versioning" "$url" "$b"; done
    AWS_SECRET_ACCESS_KEY=wrong expect "FAILED: denied" "$url" plain
    case "$url" in *19310) expect "FAILED: missing" "$url" nosuchbucket ;; esac
done
echo "No server"
expect "FAILED: unknown outcome" http://127.0.0.1:9 plain
exit $bad
