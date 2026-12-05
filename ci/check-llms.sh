#!/usr/bin/env bash
# Compile every ```rust block in llms-full.txt against the facade with all features, so the
# reference for coding agents can't drift from the public API. Lines starting with "# " are
# hidden setup, as in rustdoc. Blocks that only sketch a type (`pub enum`) are skipped.
set -euo pipefail

cd "$(dirname "$0")/.."
example=crates/quorumfs/examples/zz_llms_check.rs
trap 'rm -f "$example"' EXIT

python3 - "$example" <<'EOF'
import re, sys
text = open("llms-full.txt").read()
mods = ["#![allow(missing_docs, unused, dead_code)]"]
for i, block in enumerate(re.findall(r"```rust\n(.*?)```", text, re.S)):
    if "pub enum " in block:
        continue
    lines = [l[2:] if l.startswith("# ") else ("" if l == "#" else l) for l in block.splitlines()]
    mods.append(f"mod snippet_{i} {{\n" + "\n".join(lines) + "\n}")
mods.append("fn main() {}")
open(sys.argv[1], "w").write("\n".join(mods) + "\n")
print(f"llms-full.txt: {len(mods) - 2} rust blocks")
EOF

cargo check -p quorumfs --example zz_llms_check --all-features --locked
