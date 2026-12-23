#!/bin/sh
# Blood issue 2519: after two calls change places, a rebuild still runs the old order.
# Prints 11, then 16 if the rebuild is right, then 16 for a cold build.
set -e; D=$(mktemp -d); cd "$D"; B=$HOME/.blood/bin/blood
echo 'Package { name: "swap", entry: "swap.main" }' > package.blood
cat > main.blood <<'B'
namespace swap

@inline(never)
fn dbl(x: u64) -> u64 { x * 2 }
@inline(never)
fn inc(x: u64) -> u64 { x + 5 }

pub fn main() -> u8 needs { std.sys.Env } {
    let n = std.os.args().len() + 3
    let a = dbl(n)
    inc(a).to_u8()
}
B
run() { "$@" $B build -o app >/dev/null; ./app && c=0 || c=$?; echo "$c"; }
run env; sed -i 's/let a = dbl(n)/let a = inc(n)/; s/inc(a).to_u8/dbl(a).to_u8/' main.blood; run env; run env BLOOD_QUERY_V2_COLD=1
rm -r "$D"
