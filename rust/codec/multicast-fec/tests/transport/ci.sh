#!/usr/bin/env bash
# Run from either the upstream workspace or an unpacked multicast-fec crate.
set -euo pipefail
cd "$(dirname "$0")/../.."
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
cc -std=c11 -D_DEFAULT_SOURCE -O2 -Wall -Wextra -Werror tests/transport/xsk.c -lxdp -lbpf -o "$work/xsk"
clang -target bpf -O2 -g -Wall -Werror -I"/usr/include/$(cc -dumpmachine)" \
    -c tests/transport/redirect.c -o "$work/redirect.o"
cargo test -p multicast-fec --locked --test transport --no-run --message-format=json-render-diagnostics >"$work/build.jsonl"
binary=$(python3 - "$work/build.jsonl" <<'PY'
import json, sys
with open(sys.argv[1]) as lines:
    artifact, = (item for item in map(json.loads, lines)
                 if item.get("executable") and item["target"]["name"] == "transport")
print(artifact["executable"])
PY
)
result=0
sudo env FEC_XSK="$work/xsk" FEC_BPF="$work/redirect.o" \
    "$binary" --include-ignored --exact kernel_and_xsk --nocapture >"$work/result" 2>&1 || result=$?
cat "$work/result"
if ((result != 0)); then exit "$result"; fi
# libtest also exits successfully when its filter selects zero tests.
grep -Fq '1 passed; 0 failed; 0 ignored' "$work/result"
