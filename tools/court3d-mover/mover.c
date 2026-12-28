// THE MOVER'S SUMS (mover.ts): one small network, a block at a time, four numbers at once. No fused sums, nothing of the
// machine's own choosing: the same to the last bit wherever it runs. clang --target=wasm32 -msimd128 -O3 (tools/court3d-mover/).
#include <wasm_simd128.h>
typedef unsigned u32;
typedef v128_t V;
#define OUT(n) __attribute__((export_name(n)))
#define TOK 24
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
// y (T rows of `out`, a whole number of sixteens) = x (T rows of `in`, `sx` apart) W + b. W: sixteen outs of every in, then the next sixteen.
static void mat(const float *x, u32 T, u32 in, u32 sx, const float *W, const float *b, u32 out, float *y, u32 sy) {
	for (u32 o = 0; o < out; o += 16, W += in * 16) {
		V b0 = wasm_f32x4_splat(0), b1 = b0, b2 = b0, b3 = b0;
		if (b) { b0 = wasm_v128_load(b + o); b1 = wasm_v128_load(b + o + 4); b2 = wasm_v128_load(b + o + 8); b3 = wasm_v128_load(b + o + 12); }
		u32 t = 0;
		for (; t + 2 <= T; t += 2) {
			const float *p = x + t * sx, *q = p + sx, *w = W;
			V a0 = b0, a1 = b1, a2 = b2, a3 = b3, c0 = b0, c1 = b1, c2 = b2, c3 = b3;
			for (u32 i = 0; i < in; i++, w += 16) {
				V u = wasm_v128_load32_splat(p + i), v = wasm_v128_load32_splat(q + i);
				V w0 = wasm_v128_load(w), w1 = wasm_v128_load(w + 4), w2 = wasm_v128_load(w + 8), w3 = wasm_v128_load(w + 12);
				a0 = wasm_f32x4_add(a0, wasm_f32x4_mul(u, w0)); c0 = wasm_f32x4_add(c0, wasm_f32x4_mul(v, w0));
				a1 = wasm_f32x4_add(a1, wasm_f32x4_mul(u, w1)); c1 = wasm_f32x4_add(c1, wasm_f32x4_mul(v, w1));
				a2 = wasm_f32x4_add(a2, wasm_f32x4_mul(u, w2)); c2 = wasm_f32x4_add(c2, wasm_f32x4_mul(v, w2));
				a3 = wasm_f32x4_add(a3, wasm_f32x4_mul(u, w3)); c3 = wasm_f32x4_add(c3, wasm_f32x4_mul(v, w3));
			}
			float *r = y + t * sy + o, *s = r + sy;
			wasm_v128_store(r, a0); wasm_v128_store(r + 4, a1); wasm_v128_store(r + 8, a2); wasm_v128_store(r + 12, a3);
			wasm_v128_store(s, c0); wasm_v128_store(s + 4, c1); wasm_v128_store(s + 8, c2); wasm_v128_store(s + 12, c3);
		}
		for (; t < T; t++) {
			const float *p = x + t * sx, *w = W;
			V a0 = b0, a1 = b1, a2 = b2, a3 = b3;
			for (u32 i = 0; i < in; i++, w += 16) {
				V u = wasm_v128_load32_splat(p + i);
				a0 = wasm_f32x4_add(a0, wasm_f32x4_mul(u, wasm_v128_load(w))); a1 = wasm_f32x4_add(a1, wasm_f32x4_mul(u, wasm_v128_load(w + 4)));
				a2 = wasm_f32x4_add(a2, wasm_f32x4_mul(u, wasm_v128_load(w + 8))); a3 = wasm_f32x4_add(a3, wasm_f32x4_mul(u, wasm_v128_load(w + 12)));
			}
			float *r = y + t * sy + o;
			wasm_v128_store(r, a0); wasm_v128_store(r + 4, a1); wasm_v128_store(r + 8, a2); wasm_v128_store(r + 12, a3);
		}
	}
}
// The same, W a byte a number, each `one`: a panel of it at a time made into numbers (PAN).
static float *PAN;
static void mat8(const float *x, u32 T, u32 in, u32 sx, const signed char *W, float one, const float *b, u32 out, float *y, u32 sy) {
	V m = wasm_f32x4_splat(one);
	for (u32 o = 0; o < out; o += 16) {
		for (u32 i = 0; i < in * 16; i += 8, W += 8) {
			V w = wasm_i16x8_load8x8(W);
			wasm_v128_store(PAN + i, wasm_f32x4_mul(wasm_f32x4_convert_i32x4(wasm_i32x4_extend_low_i16x8(w)), m));
			wasm_v128_store(PAN + i + 4, wasm_f32x4_mul(wasm_f32x4_convert_i32x4(wasm_i32x4_extend_high_i16x8(w)), m));
		}
		mat(x, T, in, sx, PAN, b ? b + o : 0, 16, y + o, sy);
	}
}
static float sum4(V v) { return (wasm_f32x4_extract_lane(v, 0) + wasm_f32x4_extract_lane(v, 1)) + (wasm_f32x4_extract_lane(v, 2) + wasm_f32x4_extract_lane(v, 3)); }
// Every row of x to one size, then times w.
static void norm(const float *x, u32 T, u32 D, const float *w, float *y) {
	for (u32 t = 0; t < T; t++, x += D, y += D) {
		V s = wasm_f32x4_splat(0);
		for (u32 i = 0; i < D; i += 4) { V v = wasm_v128_load(x + i); s = wasm_f32x4_add(s, wasm_f32x4_mul(v, v)); }
		V r = wasm_f32x4_splat(1.f / __builtin_sqrtf(sum4(s) / (float)D + 1e-6f));
		for (u32 i = 0; i < D; i += 4) wasm_v128_store(y + i, wasm_f32x4_mul(wasm_f32x4_mul(wasm_v128_load(x + i), r), wasm_v128_load(w + i)));
	}
}
// e to the x, x no more than nought.
static V expn(V x) {
	x = wasm_f32x4_max(x, wasm_f32x4_splat(-60.f));
	V n = wasm_f32x4_floor(wasm_f32x4_add(wasm_f32x4_mul(x, wasm_f32x4_splat(1.44269504f)), wasm_f32x4_splat(.5f)));
	V f = wasm_f32x4_sub(wasm_f32x4_sub(x, wasm_f32x4_mul(n, wasm_f32x4_splat(.693359375f))), wasm_f32x4_mul(n, wasm_f32x4_splat(-2.12194440e-4f)));
	V p = wasm_f32x4_splat(8.3333333e-3f);
	p = wasm_f32x4_add(wasm_f32x4_mul(p, f), wasm_f32x4_splat(4.1666667e-2f));
	p = wasm_f32x4_add(wasm_f32x4_mul(p, f), wasm_f32x4_splat(.16666667f));
	p = wasm_f32x4_add(wasm_f32x4_mul(p, f), wasm_f32x4_splat(.5f));
	p = wasm_f32x4_add(wasm_f32x4_mul(p, f), wasm_f32x4_splat(1.f));
	p = wasm_f32x4_add(wasm_f32x4_mul(p, f), wasm_f32x4_splat(1.f));
	return wasm_f32x4_mul(p, wasm_i32x4_shl(wasm_i32x4_add(wasm_i32x4_trunc_sat_f32x4(n), wasm_i32x4_splat(127)), 23));
}
// What there is of it (set once), and what is being worked on.
static u32 D, HEADS, FF, NIN, NOUT;
static float *cosT, *sinT, *X, *Y, *Q, *A, *KP, *VP, *S, *Z;
OUT("size") void size(u32 d, u32 heads, u32 ff, u32 nin, u32 nout) {
	D = d; HEADS = heads; FF = ff; NIN = nin; NOUT = nout;
	u32 e = d / heads;
	cosT = room(TOK * e * 4); sinT = room(TOK * e * 4);
	X = room(TOK * d * 4); Y = room(TOK * d * 4); Q = room(TOK * 3 * d * 4); A = room(TOK * ff * 4);
	KP = room(32 * e * 4); VP = room(TOK * e * 4); S = room(TOK * 32 * 4); Z = room(TOK * nout * 4);
	u32 most = nin > ff ? nin : ff;
	PAN = room((most > d ? most : d) * 16 * 4);
}
OUT("cosAt") float *cosAt(void) { return cosT; }
OUT("sinAt") float *sinAt(void) { return sinT; }
OUT("outAt") float *outAt(void) { return Z; }
// What he is told and the noise (T rows of NIN) in: W, b, and what the look adds.
OUT("begin") void begin(const float *in, u32 T, const signed char *W, float one, const float *b) { mat8(in, T, NIN, NIN, W, one, b, D, X, D); }
// One block. p: n1, g1, n2, g2 (D each) of the first look, then the second's; ab (FF), bb (D); then, a byte a number, qkv, o, a, b (each so much a one).
OUT("block") void block(const float *p, u32 look, u32 T, float qkv1, float o1, float a1, float b1) {
	const u32 e = D / HEADS;
	const float *n1 = p + look * 4 * D, *g1 = n1 + D, *n2 = g1 + D, *g2 = n2 + D, *ab = p + 8 * D, *bb = ab + FF;
	const signed char *qkv = (const signed char *)(bb + D), *o = qkv + D * 3 * D, *a = o + D * D, *b = a + D * FF;
	norm(X, T, D, n1, Y);
	mat8(Y, T, D, D, qkv, qkv1, 0, 3 * D, Q, 3 * D);
	// (Each asks and answers by where it is in time.)
	for (u32 t = 0; t < T; t++) for (u32 h = 0; h < 2 * HEADS; h++) {
		float *q = Q + t * 3 * D + h * e;
		for (u32 i = 0; i < e; i += 4) {
			V v = wasm_v128_load(q + i);
			wasm_v128_store(q + i, wasm_f32x4_add(wasm_f32x4_mul(v, wasm_v128_load(cosT + t * e + i)), wasm_f32x4_mul(wasm_i32x4_shuffle(v, v, 1, 0, 3, 2), wasm_v128_load(sinT + t * e + i))));
		}
	}
	V sc = wasm_f32x4_splat(1.f / __builtin_sqrtf((float)e));
	for (u32 h = 0; h < HEADS; h++) {
		for (u32 k = 0; k < 32; k++) for (u32 i = 0; i < e; i++) KP[(k >> 4) * e * 16 + i * 16 + (k & 15)] = k < T ? Q[k * 3 * D + D + h * e + i] : 0.f;
		for (u32 k = 0; k < T; k++) for (u32 i = 0; i < e; i++) VP[(i >> 4) * T * 16 + k * 16 + (i & 15)] = Q[k * 3 * D + 2 * D + h * e + i];
		mat(Q + h * e, T, e, 3 * D, KP, 0, 32, S, 32);
		for (u32 t = 0; t < T; t++) {
			float *s = S + t * 32;
			for (u32 k = T; k < 32; k++) s[k] = -1e9f;
			V m = wasm_f32x4_splat(-1e30f);
			for (u32 k = 0; k < T; k += 4) { V v = wasm_f32x4_mul(wasm_v128_load(s + k), sc); wasm_v128_store(s + k, v); m = wasm_f32x4_max(m, v); }
			float mm = wasm_f32x4_extract_lane(m, 0); for (int q = 1; q < 4; q++) { float u = ((float *)&m)[q]; if (u > mm) mm = u; }
			V M = wasm_f32x4_splat(mm), z = wasm_f32x4_splat(0);
			for (u32 k = 0; k < T; k += 4) { V v = wasm_v128_load(s + k); v = expn(wasm_f32x4_sub(v, M)); wasm_v128_store(s + k, v); }
			for (u32 k = T; k < 32; k++) s[k] = 0.f;
			for (u32 k = 0; k < T; k += 4) z = wasm_f32x4_add(z, wasm_v128_load(s + k));
			V r = wasm_f32x4_splat(1.f / sum4(z));
			for (u32 k = 0; k < T; k += 4) wasm_v128_store(s + k, wasm_f32x4_mul(wasm_v128_load(s + k), r));
		}
		mat(S, T, T, 32, VP, 0, e, Y + h * e, D);
	}
	mat8(Y, T, D, D, o, o1, 0, D, A, D);
	for (u32 t = 0; t < T; t++) for (u32 i = 0; i < D; i += 4) wasm_v128_store(X + t * D + i, wasm_f32x4_add(wasm_v128_load(X + t * D + i), wasm_f32x4_mul(wasm_v128_load(A + t * D + i), wasm_v128_load(g1 + i))));
	norm(X, T, D, n2, Y);
	mat8(Y, T, D, D, a, a1, ab, FF, A, FF);
	V six = wasm_f32x4_splat(1.f / 6.f), half = wasm_f32x4_splat(.5f), one = wasm_f32x4_splat(1.f), no = wasm_f32x4_splat(0.f);
	for (u32 i = 0; i < T * FF; i += 4) { V v = wasm_v128_load(A + i); wasm_v128_store(A + i, wasm_f32x4_mul(v, wasm_f32x4_min(wasm_f32x4_max(wasm_f32x4_add(wasm_f32x4_mul(v, six), half), no), one))); }
	mat8(A, T, FF, FF, b, b1, bb, D, Y, D);
	for (u32 t = 0; t < T; t++) for (u32 i = 0; i < D; i += 4) wasm_v128_store(X + t * D + i, wasm_f32x4_add(wasm_v128_load(X + t * D + i), wasm_f32x4_mul(wasm_v128_load(Y + t * D + i), wasm_v128_load(g2 + i))));
}
// ... and out: n (D), b (NOUT), W.
OUT("end") void end(const float *p, u32 T, float one) { norm(X, T, D, p, Y); mat8(Y, T, D, D, (const signed char *)(p + D + NOUT), one, p + D, NOUT, Z, NOUT); }
