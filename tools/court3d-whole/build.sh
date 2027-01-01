#!/bin/bash
# whole.c as WebAssembly (pip install ziglang); ball.h as a library for the teaching (ball.so)
cd "$(dirname "$0")" && python3 -m ziglang cc -target wasm32-freestanding -msimd128 -mbulk-memory -O3 -ffreestanding -fno-exceptions -nostdlib -Wl,--no-entry -Wl,--export-memory -Wl,-z,stack-size=65536 -o whole.wasm whole.c && ls -la whole.wasm
