#!/bin/bash
# mover.c, built into court3d/mover/mover.wasm.ts.
set -e
cd "$(dirname "$0")"
out=../../src/ui/views/LiveGame/court3d/mover/mover.wasm.ts
wasm=$(mktemp)
clang --target=wasm32 -msimd128 -mbulk-memory -O3 -nostdlib \
	-ffp-contract=off -fno-fast-math \
	-Wl,--no-entry -Wl,--strip-all -Wl,-z,stack-size=16384 \
	mover.c -o "$wasm"
{
	echo "// mover.c, built (tools/court3d-mover/). Regenerate after changing it."
	echo "export const MOVER_WASM ="
	printf '\t"%s";\n' "$(base64 -w0 "$wasm")"
} > "$out"
rm "$wasm"
