#!/bin/bash
# moved.c, built into court3d/far/moved.wasm.ts.
set -e
cd "$(dirname "$0")"
out=../../src/ui/views/LiveGame/court3d/far/moved.wasm.ts
wasm=$(mktemp)
clang --target=wasm32 -msimd128 -mbulk-memory -mnontrapping-fptoint -O3 -nostdlib \
	-ffp-contract=off -fno-fast-math \
	-Wl,--no-entry -Wl,--strip-all -Wl,-z,stack-size=16384 \
	moved.c -o "$wasm"
{
	echo "// moved.c, built (tools/court3d-far/). Regenerate after changing it."
	echo "export const MOVED_WASM ="
	printf '\t"%s";\n' "$(base64 -w0 "$wasm")"
} > "$out"
rm "$wasm"
