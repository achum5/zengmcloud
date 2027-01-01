// plain.h : whole.c's sums one number at a time, for a browser without four at once (SIMD; Safari before 16.4): the very same bits, only slower
#include <stdint.h>
typedef float F4 __attribute__((vector_size(16))); typedef int32_t I4 __attribute__((vector_size(16))); typedef uint32_t U4 __attribute__((vector_size(16)));
typedef I4 v128_t;
#define S static inline __attribute__((always_inline))
#define F(a) ((F4)(a))
#define EACH(T,e) ({ T r_; r_=(T){e(0),e(1),e(2),e(3)}; (v128_t)r_; })
S v128_t wasm_v128_load(const void*p){ v128_t r; __builtin_memcpy(&r,p,16); return r; }
S void wasm_v128_store(void*p,v128_t a){ __builtin_memcpy(p,&a,16); }
S v128_t wasm_f32x4_splat(float a){ return (v128_t)(F4){a,a,a,a}; }
S v128_t wasm_i32x4_splat(int32_t a){ return (v128_t){a,a,a,a}; }
S v128_t wasm_v128_load32_splat(const void*p){ int32_t q; __builtin_memcpy(&q,p,4); return wasm_i32x4_splat(q); }
S v128_t wasm_f32x4_add(v128_t a,v128_t b){ return (v128_t)(F(a)+F(b)); }
S v128_t wasm_f32x4_sub(v128_t a,v128_t b){ return (v128_t)(F(a)-F(b)); }
S v128_t wasm_f32x4_mul(v128_t a,v128_t b){ return (v128_t)(F(a)*F(b)); }
S v128_t wasm_f32x4_div(v128_t a,v128_t b){ return (v128_t)(F(a)/F(b)); }
S v128_t wasm_f32x4_neg(v128_t a){ return a^wasm_i32x4_splat((int32_t)0x80000000u); }
S v128_t wasm_f32x4_abs(v128_t a){ return a&wasm_i32x4_splat(0x7fffffff); }
#define E1(k) __builtin_wasm_max_f32(F(a)[k],F(b)[k])
S v128_t wasm_f32x4_max(v128_t a,v128_t b){ return EACH(F4,E1); }
#define E2(k) __builtin_wasm_min_f32(F(a)[k],F(b)[k])
S v128_t wasm_f32x4_min(v128_t a,v128_t b){ return EACH(F4,E2); }
#define E3(k) __builtin_rintf(F(a)[k])
S v128_t wasm_f32x4_nearest(v128_t a){ return EACH(F4,E3); }
#define E6(k) __builtin_sqrtf(F(a)[k])
S v128_t wasm_f32x4_sqrt(v128_t a){ return EACH(F4,E6); }
#define E4(k) (float)a[k]
S v128_t wasm_f32x4_convert_i32x4(v128_t a){ return EACH(F4,E4); }
#define E5(k) __builtin_wasm_trunc_saturate_s_i32_f32(F(a)[k])
S v128_t wasm_i32x4_trunc_sat_f32x4(v128_t a){ return EACH(I4,E5); }
S v128_t wasm_i32x4_add(v128_t a,v128_t b){ return (v128_t)((U4)a+(U4)b); }
S v128_t wasm_i32x4_shl(v128_t a,int n){ return (v128_t)((U4)a<<(uint32_t)n); }
#define wasm_f32x4_extract_lane(a,n) (((F4)(a))[n])
#define wasm_i32x4_shuffle(a,b,c,d,e,g) __builtin_shufflevector(a,b,c,d,e,g)
#undef S
#undef F
