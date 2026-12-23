#!/bin/bash
# cut.sh NAME fsync|plain PORT: 200 confirmed PUTs, power cut, then read them all back.
set -u; kind=$1; mode=$2; P=$3; t=$(mktemp -d /tmp/cut/XXXX); n=cut-$kind-$mode
truncate -s 3G $t/img; mkfs.ext4 -qF $t/img; mkdir $t/disk; mount -o loop $t/img $t/disk; chmod 777 $t/disk
s3() { curl -sS -f -m 5 --aws-sigv4 aws:amz:us-east-1:s3 -u testkey:testsecret "$@"; }
if [ $kind = weed ]; then
 echo '{"identities":[{"name":"t","credentials":[{"accessKey":"testkey","secretKey":"testsecret"}],"actions":["Admin","Read","Write","List"]}]}' > $t/s3.json; chmod 755 $t; chmod 644 $t/s3.json
 docker create --name $n -p 127.0.0.1:$P:8333 -v $t/disk:/data -v $t/s3.json:/etc/s3.json:ro chrislusf/seaweedfs@sha256:99e4fa17c0e5e449e75faa67957a6216b4c342f9c5ab868474c25d5f028c3aef server -s3 -s3.config=/etc/s3.json -dir=/data -volume.max=0 -master.volumeSizeLimitMB=64 >/dev/null
else docker create --name $n -p 127.0.0.1:$P:9000 -v $t/disk:/data -e RUSTFS_ACCESS_KEY=testkey -e RUSTFS_SECRET_KEY=testsecret -e RUSTFS_CONSOLE_ENABLE=false rustfs/rustfs@sha256:2b7ab5b97481d4670de29826b09999ec809ad94e1825cec39642023477742620 >/dev/null; fi
docker start $n >/dev/null
for i in $(seq 120); do s3 -X PUT http://127.0.0.1:$P/b -o /dev/null 2>/dev/null; s3 -X PUT --data-binary x http://127.0.0.1:$P/b/ready -o /dev/null 2>/dev/null && break; sleep .5; done
[ $mode = fsync ] && { echo "fs.configure -locationPrefix=/buckets/ -fsync -apply" | docker exec -i $n weed shell 2>&1 | grep -i -A6 'locat\|err' | head -8; sleep 3; }
ok=0; for i in $(seq 200); do head -c 24000 /dev/urandom | base64 -w0 > $t/o; if s3 -X PUT --data-binary @$t/o http://127.0.0.1:$P/b/o$i -o /dev/null 2>/dev/null; then ok=$((ok+1)); md5sum < $t/o > $t/sum$i; fi; done
echo mark > $t/disk/mark
python3 -I -c 'import fcntl,os,struct,sys
fcntl.ioctl(os.open(sys.argv[1],os.O_RDONLY),0x8004587D,struct.pack("I",2))' $t/disk
docker kill -s KILL $n >/dev/null; umount $t/disk; mount -o loop $t/img $t/disk; [ -s $t/disk/mark ] && echo "NOT A CLEAN CUT"
docker start $n >/dev/null
for i in $(seq 90); do s3 -X PUT --data-binary x http://127.0.0.1:$P/b/ready2 -o /dev/null 2>/dev/null && s3 http://127.0.0.1:$P/b/ready2 -o /dev/null 2>/dev/null && break; sleep .5; done; sleep 10
good=0; missing=0; codes=; for i in $(seq 200); do [ -f $t/sum$i ] || continue; c=$(curl -s -m 5 -w '%{http_code}' -o $t/r --aws-sigv4 aws:amz:us-east-1:s3 -u testkey:testsecret http://127.0.0.1:$P/b/o$i); if [ $c = 200 ] && [ "$(md5sum < $t/r)" = "$(cat $t/sum$i)" ]; then good=$((good+1)); else codes="$codes $c"; fi; done
echo "$kind $mode: $ok confirmed, $good read back whole after the cut; other replies: $(echo $codes | tr ' ' '\n' | sort | uniq -c | tr '\n' ';')"
docker rm -f $n >/dev/null; umount $t/disk; rm -rf $t
