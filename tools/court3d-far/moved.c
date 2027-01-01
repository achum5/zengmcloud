// HOW FAR A LIST HAS MOVED ON SINCE THE LAST FRAME, four numbers at once: what far/follow.ts putMoved writes, word for word
// (quickFollow.test.ts checks the one by the other). Built into far/moved.wasm.ts by build.sh (clang and wasm-ld).
#include <wasm_simd128.h>
typedef unsigned u32; typedef v128_t V;
#define OUT(n) __attribute__((export_name(n)))
#define BLOCK 32
#define FAR 32767
#define SMALL 0x20000000
#define LARGE 0x47000000
extern unsigned char __heap_base;
static u32 top;
// Room for so many bytes (kept).
OUT("room") void *room(u32 bytes) {
	if (!top) top = ((u32)&__heap_base + 15) & ~15u;
	u32 at = top;
	top = (top + bytes + 15) & ~15u;
	u32 have = __builtin_wasm_memory_size(0) << 16;
	if (top > have && __builtin_wasm_memory_grow(0, (top - have + 65535) >> 16) == (u32)-1) __builtin_trap();
	return (void *)at;
}
// `n` of `list`, against how the last frame left them (`was`, and in steps `steps`; `known` of them), into `out`: how many words.
OUT("moved") u32 moved(const int *list, int *was, int *steps, u32 n, u32 known, int *out) {
	signed char *hows = (signed char *)out;
	out[(((n + BLOCK - 1) / BLOCK + 3) >> 2) - 1] = 0; // (Nothing of the last frame's left between.)
	int *to = out + ((((n + BLOCK - 1) / BLOCK) + 3) >> 2);
	V sign = wasm_i32x4_splat(0x7fffffff), zero = wasm_i32x4_splat(0), small = wasm_i32x4_splat(SMALL), large = wasm_i32x4_splat(LARGE), far = wasm_i32x4_splat(FAR), near = wasm_i32x4_splat(-FAR), one = wasm_f32x4_splat(32768.f), half = wasm_f32x4_splat(.5f);
	for (u32 from = 0; from < n; from += BLOCK, hows++, list += BLOCK, was += BLOCK, steps += BLOCK) {
		u32 k = n - from;
		if (k < BLOCK) { // (The last of them, a number at a time.)
			int fits = from + k <= known, off = !fits;
			for (u32 j = 0; j < k; j++) off |= list[j] != was[j];
			if (!off) { *hows = 0; break; }
			for (u32 j = 0; j < k; j++) {
				int as = list[j], size = as & 0x7fffffff;
				int now = __builtin_wasm_trunc_saturate_s_i32_f64(__builtin_floor((double)((const float *)list)[j] * 32768. + .5));
				int by = (int)((u32)now - (u32)steps[j]);
				fits &= (size == 0 || (size > SMALL && size < LARGE)) && by <= FAR && by >= -FAR;
				((short *)to)[j] = by; was[j] = as; steps[j] = now;
			}
			if (fits) { *hows = 1; if (k & 1) ((short *)to)[k] = 0; to += (k + 1) >> 1; }
			else { *hows = 2; for (u32 j = 0; j < k; j++) to[j] = was[j]; to += k; }
			break;
		}
		int fits = from + BLOCK <= known;
		if (fits) {
			V off = zero;
			for (u32 j = 0; j < BLOCK; j += 4) off = wasm_v128_or(off, wasm_v128_xor(wasm_v128_load(list + j), wasm_v128_load(was + j)));
			if (!wasm_v128_any_true(off)) { *hows = 0; continue; }
		}
		V no = zero, last = zero;
		for (u32 j = 0; j < BLOCK; j += 4) {
			V as = wasm_v128_load(list + j), size = wasm_v128_and(as, sign), y = wasm_f32x4_mul(as, one), r = wasm_f32x4_floor(y);
			V now = wasm_i32x4_sub(wasm_i32x4_trunc_sat_f32x4(r), wasm_f32x4_ge(wasm_f32x4_sub(y, r), half));
			V by = wasm_i32x4_sub(now, wasm_v128_load(steps + j));
			V in = wasm_v128_or(wasm_i32x4_eq(size, zero), wasm_v128_and(wasm_i32x4_gt(size, small), wasm_i32x4_lt(size, large)));
			no = wasm_v128_or(no, wasm_v128_or(wasm_v128_not(in), wasm_v128_or(wasm_i32x4_gt(by, far), wasm_i32x4_lt(by, near))));
			if (j & 4) wasm_v128_store((short *)to + j - 4, wasm_i16x8_narrow_i32x4(last, by)); else last = by;
			wasm_v128_store(was + j, as);
			wasm_v128_store(steps + j, now);
		}
		if (fits && !wasm_v128_any_true(no)) { *hows = 1; to += BLOCK / 2; }
		else { *hows = 2; for (u32 j = 0; j < BLOCK; j += 4) wasm_v128_store(to + j, wasm_v128_load(was + j)); to += BLOCK; }
	}
	return to - out;
}
