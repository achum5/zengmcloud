// whole.c : THE WHOLE-POSSESSION MODEL, run. Everything it works out is worked out here, in WebAssembly's own sums (adding, multiplying,
// dividing, square roots: the same to the bit in every browser), so a game staged on two devices is the same game.
// Weights are whole numbers of 8 bits a column's own size apart (3 MB); what they are laid over is taken to 14 bits a row.
#ifdef PLAIN
#include "plain.h"
#else
#include <wasm_simd128.h>
#endif
#include <stdint.h>
typedef v128_t V;
#define A 10
#define NF 12
#define P 2
#define NO 6
#define UP(x,m) (((x)+(m)-1)/(m)*(m))
extern unsigned char __heap_base;
static uint32_t top=0;
#define EXP(n) __attribute__((export_name(#n))) n
void* EXP(room)(uint32_t n){ if(!top) top=UP((uint32_t)&__heap_base,64); uint32_t p=top; top=UP(top+n,64); uint32_t have=__builtin_wasm_memory_size(0)*65536; if(top>have) if(__builtin_wasm_memory_grow(0,(top-have+65535)/65536)==(unsigned long)-1) return 0; return (void*)p; }
uint32_t EXP(mark)(void){ if(!top) top=UP((uint32_t)&__heap_base,64); return top; }
void EXP(back)(uint32_t p){ top=p; }
static inline void cpy(void*a,const void*b,uint32_t n){ __builtin_memcpy(a,b,n); }
static inline void zero(void*a,uint32_t n){ __builtin_memset(a,0,n); }
#define ld wasm_v128_load
#define st wasm_v128_store
#define sp wasm_f32x4_splat
#define add wasm_f32x4_add
#define mul wasm_f32x4_mul
#define sub wasm_f32x4_sub
#define mad(a,b,c) add(mul(a,b),c)
static inline float hsum(V v){ return wasm_f32x4_extract_lane(v,0)+wasm_f32x4_extract_lane(v,1)+wasm_f32x4_extract_lane(v,2)+wasm_f32x4_extract_lane(v,3); }
static inline V vexp(V x){ x=wasm_f32x4_max(x,sp(-80.f)); V n=wasm_f32x4_nearest(mul(x,sp(1.44269504f))),r=sub(x,mul(n,sp(0.693147181f))),p=sp(1.f/120); p=mad(p,r,sp(1.f/24)); p=mad(p,r,sp(1.f/6)); p=mad(p,r,sp(.5f)); p=mad(p,r,sp(1.f)); p=mad(p,r,sp(1.f)); return mul(p,wasm_i32x4_shl(wasm_i32x4_add(wasm_i32x4_trunc_sat_f32x4(n),wasm_i32x4_splat(127)),23)); }
// ---- weights: a matrix with n columns out, k in: panels of 16 columns, each k/2 rows of 16 pairs of 8 bits
typedef struct { const int8_t*w; const float*s,*b; int k,n; } Mat;
static int H[8],D,HD,DH,ML,L; static Mat mats[8*6+8]; static const float *PW,*PB,*TAU,*TT,*GT,*ONW,*ONB,*EO,*ED,*AS; static int NSTEP; static float TS[17]; static float *Scale; static int16_t*XQ;
static const uint8_t*cur; static const void* take(uint32_t n){ const void*p=cur; cur+=UP(n,16); return p; }
static void takem(Mat*m,int k,int n){ m->k=k; m->n=n; m->w=take((uint32_t)k*n); m->s=take(n*4); m->b=take(n*4); }
static int MAXT;
#ifndef BLOCK
#define BLOCK 32
#endif
// rows of x (k wide, f32) -> rows of y (n wide)
static void lin(const Mat*m,const float*x,int rows,int kx,float*y){ int k=m->k,n=m->n; int16_t*q=XQ;
  for(int r=0;r<rows;r++){ const float*a=x+r*kx; V mx=sp(0); for(int i=0;i<k;i+=4) mx=wasm_f32x4_max(mx,wasm_f32x4_abs(ld(a+i))); mx=wasm_f32x4_max(mx,wasm_i32x4_shuffle(mx,mx,2,3,0,1)); mx=wasm_f32x4_max(mx,wasm_i32x4_shuffle(mx,mx,1,0,3,2)); float t=wasm_f32x4_extract_lane(mx,0); float s=t>0?8191.f/t:0.f; Scale[r]=t>0?t/8191.f:0.f;
#ifdef PLAIN
    int16_t*o=q+r*k; for(int i=0;i<k;i++) o[i]=(int16_t)__builtin_wasm_trunc_saturate_s_i32_f32(__builtin_rintf(a[i]*s));  }
#else
    V S=sp(s); int16_t*o=q+r*k; for(int i=0;i<k;i+=8) st(o+i,wasm_i16x8_narrow_i32x4(wasm_i32x4_trunc_sat_f32x4(wasm_f32x4_nearest(mul(ld(a+i),S))),wasm_i32x4_trunc_sat_f32x4(wasm_f32x4_nearest(mul(ld(a+i+4),S))))); }
#endif
#ifdef PLAIN
  // two rows in one 64-bit number, a product for both at once: whole numbers, so the same sums however they are added up
  static int64_t W[2048]; for(int r=0;r<rows;r+=2){ const int16_t*a=q+r*k,*b=a+k; int two=r+1<rows; for(int i=0;i<k;i++) W[i]=a[i]+(two?(int64_t)b[i]<<32:0);
    for(int c=0;c<n;c+=4){ const int8_t*p=m->w+(uint32_t)(c&~15)*k+(c&15)*2; int64_t x0=0,x1=0,x2=0,x3=0; for(int i=0;i<k;i+=2,p+=32){ int64_t u=W[i],v=W[i+1]; x0+=p[0]*u+p[1]*v; x1+=p[2]*u+p[3]*v; x2+=p[4]*u+p[5]*v; x3+=p[6]*u+p[7]*v; }
      int64_t X[4]={x0,x1,x2,x3}; for(int j=0;j<4;j++){ int32_t lo=(int32_t)X[j],hi=(int32_t)((X[j]-lo)>>32); float S=m->s[c+j],B=m->b[c+j]; y[r*n+c+j]=(float)lo*S*Scale[r]+B; if(two) y[(r+1)*n+c+j]=(float)hi*S*Scale[r+1]+B; } } } }
#else
  // (some rows at a time, all the columns of them: what they are made of stays near)
  for(int r0=0,r1;r0<rows;r0=r1){ r1=r0+BLOCK<rows?r0+BLOCK:rows; for(int c=0;c<n;c+=16){ const int8_t*w=m->w+(uint32_t)c*k; V s0=ld(m->s+c),s1=ld(m->s+c+4),s2=ld(m->s+c+8),s3=ld(m->s+c+12),b0=ld(m->b+c),b1=ld(m->b+c+4),b2=ld(m->b+c+8),b3=ld(m->b+c+12); int r=r0;
    for(;r+2<=r1;r+=2){ const int32_t*a=(const int32_t*)(q+r*k),*b=(const int32_t*)(q+(r+1)*k); const int8_t*p=w; V x0=sp(0),x1=x0,x2=x0,x3=x0,y0=x0,y1=x0,y2=x0,y3=x0;
      for(int i=0;i<k/2;i++,p+=32){ V u=wasm_v128_load32_splat(a+i),v=wasm_v128_load32_splat(b+i),e; e=wasm_i16x8_load8x8(p); x0=wasm_i32x4_add(x0,wasm_i32x4_dot_i16x8(e,u)); y0=wasm_i32x4_add(y0,wasm_i32x4_dot_i16x8(e,v)); e=wasm_i16x8_load8x8(p+8); x1=wasm_i32x4_add(x1,wasm_i32x4_dot_i16x8(e,u)); y1=wasm_i32x4_add(y1,wasm_i32x4_dot_i16x8(e,v)); e=wasm_i16x8_load8x8(p+16); x2=wasm_i32x4_add(x2,wasm_i32x4_dot_i16x8(e,u)); y2=wasm_i32x4_add(y2,wasm_i32x4_dot_i16x8(e,v)); e=wasm_i16x8_load8x8(p+24); x3=wasm_i32x4_add(x3,wasm_i32x4_dot_i16x8(e,u)); y3=wasm_i32x4_add(y3,wasm_i32x4_dot_i16x8(e,v)); }
      V z=sp(Scale[r]); float*o=y+r*n+c;
#define OUT(j,X,S,B) st(o+j,mad(mul(wasm_f32x4_convert_i32x4(X),S),z,B));
      OUT(0,x0,s0,b0) OUT(4,x1,s1,b1) OUT(8,x2,s2,b2) OUT(12,x3,s3,b3) z=sp(Scale[r+1]); o+=n; OUT(0,y0,s0,b0) OUT(4,y1,s1,b1) OUT(8,y2,s2,b2) OUT(12,y3,s3,b3) }
    for(;r<r1;r++){ const int32_t*a=(const int32_t*)(q+r*k); const int8_t*p=w; V x0=sp(0),x1=x0,x2=x0,x3=x0; for(int i=0;i<k/2;i++,p+=32){ V u=wasm_v128_load32_splat(a+i); x0=wasm_i32x4_add(x0,wasm_i32x4_dot_i16x8(wasm_i16x8_load8x8(p),u)); x1=wasm_i32x4_add(x1,wasm_i32x4_dot_i16x8(wasm_i16x8_load8x8(p+8),u)); x2=wasm_i32x4_add(x2,wasm_i32x4_dot_i16x8(wasm_i16x8_load8x8(p+16),u)); x3=wasm_i32x4_add(x3,wasm_i32x4_dot_i16x8(wasm_i16x8_load8x8(p+24),u)); } V z=sp(Scale[r]); float*o=y+r*n+c; OUT(0,x0,s0,b0) OUT(4,x1,s1,b1) OUT(8,x2,s2,b2) OUT(12,x3,s3,b3) } } } }
#endif
// C (M x N) = a (M x K, la) * b (K x N, lb); N a multiple of 8
#ifdef PLAIN
static void mm(int M,int N,int K,const float*a,int la,const float*b,int lb,float*c,int lc){ for(int n=0;n<N;n+=4) for(int m=0;m<M;m++){ const float*p=a+m*la,*B=b+n; float x0=0,x1=0,x2=0,x3=0; for(int k=0;k<K;k++,B+=lb){ float s=p[k]; x0=s*B[0]+x0; x1=s*B[1]+x1; x2=s*B[2]+x2; x3=s*B[3]+x3; } float*o=c+m*lc+n; o[0]=x0; o[1]=x1; o[2]=x2; o[3]=x3; } }
#else
static void mm(int M,int N,int K,const float*a,int la,const float*b,int lb,float*c,int lc){ for(int n=0;n<N;n+=8){ int m=0; const float*B=b+n;
    for(;m+2<=M;m+=2){ const float*p=a+m*la,*q=p+la; V x0=sp(0),x1=x0,y0=x0,y1=x0; for(int k=0;k<K;k++){ V u=ld(B+k*lb),v=ld(B+k*lb+4),s=wasm_v128_load32_splat(p+k),t=wasm_v128_load32_splat(q+k); x0=mad(s,u,x0); x1=mad(s,v,x1); y0=mad(t,u,y0); y1=mad(t,v,y1); } float*o=c+m*lc+n; st(o,x0); st(o+4,x1); o+=lc; st(o,y0); st(o+4,y1); }
    for(;m<M;m++){ const float*p=a+m*la; V x0=sp(0),x1=x0; for(int k=0;k<K;k++){ V s=wasm_v128_load32_splat(p+k); x0=mad(s,ld(B+k*lb),x0); x1=mad(s,ld(B+k*lb+4),x1); } float*o=c+m*lc+n; st(o,x0); st(o+4,x1); } } }
#endif
static void softmax(float*s,int n){ int e=UP(n,4); for(int i=n;i<e;i++) s[i]=-1e9f; V m=ld(s); for(int i=4;i<e;i+=4) m=wasm_f32x4_max(m,ld(s+i)); m=wasm_f32x4_max(m,wasm_i32x4_shuffle(m,m,2,3,0,1)); m=wasm_f32x4_max(m,wasm_i32x4_shuffle(m,m,1,0,3,2)); V t=sp(0); for(int i=0;i<e;i+=4){ V v=vexp(sub(ld(s+i),m)); st(s+i,v); t=add(t,v); } V q=sp(1.f/hsum(t)); for(int i=0;i<e;i+=4) st(s+i,mul(ld(s+i),q)); }
static void normmod(const float*x,int n,const float*sc,const float*sh,float*o){ V one=sp(1); for(int r=0;r<n;r++){ const float*a=x+r*D; float*u=o+r*D; V m=sp(0),v=m; for(int k=0;k<D;k+=4) m=add(m,ld(a+k)); V mu=sp(hsum(m)/D); for(int k=0;k<D;k+=4){ V q=sub(ld(a+k),mu); v=mad(q,q,v); } V s=sp(1.f/__builtin_sqrtf(hsum(v)/D+1e-5f)); for(int k=0;k<D;k+=4) st(u+k,mad(mul(sub(ld(a+k),mu),s),add(one,ld(sc+k)),ld(sh+k))); } }
static void addg(float*x,const float*g,const float*y,int n){ V one=sp(1); for(int r=0;r<n;r++) for(int k=0;k<D;k+=4){ float*o=x+r*D+k; st(o,mad(add(one,ld(g+k)),ld(y+r*D+k),ld(o))); } }
// a man's act: x where he is well over 0, nothing well under, a smooth step between
#define W2 1.88f
static void act(float*x,uint32_t n){ V w=sp(W2),h=sp(.5f/W2),o=sp(0),e=sp(1),t=sp(3); for(uint32_t i=0;i<n;i+=4){ V v=ld(x+i),u=wasm_f32x4_min(e,wasm_f32x4_max(o,mul(add(v,w),h))); st(x+i,mul(v,mul(mul(u,u),sub(t,add(u,u))))); } }
// silu for the condition: x/(1+e^-x)
static void silu(float*x,int n){ for(int i=0;i<n;i+=4){ V v=ld(x+i); st(x+i,wasm_f32x4_div(v,add(sp(1),vexp(wasm_f32x4_neg(v))))); } }
// ---- the blob's header: D,h,mlp,L,NM,NG,steps,max tokens; then all in the order below
static int NM,NG;
int EXP(open)(const uint8_t*blob,int maxT){ const int32_t*h=(const int32_t*)blob; cur=blob+32; D=h[0];HD=h[1];ML=h[2];L=h[3];NM=h[4];NG=h[5];NSTEP=h[6]; int TM=h[7]; DH=D/HD; MAXT=maxT; const float*ts=take(17*4); for(int i=0;i<17;i++) TS[i]=ts[i];
  Mat*m=mats; takem(m++,UP(NM,16),D); takem(m++,UP(NG,16),D); takem(m++,D,D); for(int l=0;l<L;l++){ takem(m++,D,3*D); takem(m++,D,D); takem(m++,D,3*D); takem(m++,D,D); takem(m++,D,ML); takem(m++,ML,D); takem(m++,D,9*D); } takem(m++,D,16); 
  PW=take(L*HD*NF*4); PB=take(L*HD*4); TAU=take(HD*4); TT=take(TM*D*4); GT=take(NSTEP*D*4); ONW=take(D*4); ONB=take(D*4); EO=take(31*D*4); ED=take(31*D*4); AS=take((6*12+12+12*2+2+3)*4);
  int mx=3*D>ML?3*D:ML; Scale=room((maxT*A+8)*4); XQ=room((uint32_t)(maxT*A+8)*UP(mx,16)*2); return cur-blob; }
// what one run is told and gives: all f32, laid by whole.ts
typedef struct { int M,known; float*x,*ball,*G,*att,*onat,*hason; int*Q; int to,td; float*z,*hn; float*ox,*oh; int mode,lo,hi; float off,goes,clear,out[2][2]; int said,*man; float*when; } Job;     // mode 1: noise afresh each step (z,hn: a lot for each); lo,hi: thrown in, caught between these two frames (ball.h); off, goes, clear, out: what kind of shot he comes to it for (comes); said, man, when: who the game says has the ball, one after another, and the frame each of them gets it at (0: it doesn't say)
static const float CC[7]={1,2.5f,4,6,8.5f,12,17},CW[7]={1,1.2f,1.6f,2,2.6f,3.5f,5};
static const float RC[7]={0,3,6,10,15,22,32},RW[7]={2,2,3,4,5,7,10};
static void net(const Job*j,const float*z,const float*x,const float*ball,int si,float t,float*op){ int M=j->M,T=M/P,N=T*A; uint32_t mk=top; int TP=UP(T,8);
  int nm=UP(NM,16); float*f=room(N*nm*4); zero(f,N*nm*4); const float*G=j->G; float sx=G[4]*12+23,sy=G[5]*12+25;
  for(int k=0;k<T;k++) for(int a=0;a<A;a++){ float*o=f+(k*A+a)*nm; for(int p=0;p<P;p++){ int m=k*P+p; const float*X=x+(m*A+a)*2,*X0=m?X-2*A:X; o[p*2]=(X[0]-23)/12; o[p*2+1]=(X[1]-25)/12; o[4+p*2]=z[(m*A+a)*2]*.7f; o[5+p*2]=z[(m*A+a)*2+1]*.7f; o[8+p*2]=(X[0]-X0[0])/.2f/8; o[9+p*2]=(X[1]-X0[1])/.2f/8; o[12+p*2]=(X[0]-sx)/12; o[13+p*2]=(X[1]-sy)/12; o[16+p]=ball[(m*A+a)*2]; o[18+p]=m<j->known; o[20+p]=ball[(m*A+a)*2+1]; o[22+p*2]=(X[0]-j->onat[a*2])/12*j->hason[a]; o[23+p*2]=(X[1]-j->onat[a*2+1])/12*j->hason[a]; } for(int e=0;e<22;e++) o[26+e]=j->att[a*22+e]; }
  // how near his mates and theirs are, and where he is of his man and the rim
  { float cl=1-t; for(int k=0;k<T;k++){ float cx[12],cy[12],same[12],opp[12]; for(int a=0;a<12;a++){ cx[a]=0;cy[a]=0; } for(int a=0;a<A;a++){ const float*X=x+(k*P*A+a)*2; cx[a]=(X[0]+X[2*A])*.5f; cy[a]=(X[1]+X[2*A+1])*.5f; }
    for(int i=0;i<A;i++){ float*o=f+(k*A+i)*nm+48; for(int q=0;q<12;q++){ int sm=q<A&&j->att[i*22]==j->att[q*22]; same[q]=sm&&q!=i; opp[q]=q<A&&!sm; } V d[3]; for(int b=0;b<3;b++){ V dx=sub(sp(cx[i]),ld(cx+b*4)),dy=sub(sp(cy[i]),ld(cy+b*4)); d[b]=wasm_f32x4_sqrt(add(mad(dx,dx,mul(dy,dy)),sp(1e-4f))); }
      for(int r=0;r<7;r++){ V s1=sp(0),s2=s1; for(int b=0;b<3;b++){ V u=wasm_f32x4_div(sub(d[b],sp(CC[r])),sp(CW[r])),v=vexp(wasm_f32x4_neg(mul(u,u))); s1=mad(v,ld(same+b*4),s1); s2=mad(v,ld(opp+b*4),s2); } o[r]=hsum(s1)*cl; o[7+r]=hsum(s2)*cl; }
      int q=j->Q[i]; float ux=5.25f-cx[q],uy=25.f-cy[q],l=__builtin_sqrtf(ux*ux+uy*uy+1.f); ux/=l; uy/=l; float rx=cx[i]-cx[q],ry=cy[i]-cy[q]; o[14]=(rx*ux+ry*uy)/8*cl; o[15]=(rx*uy-ry*ux)/8*cl; o[16]=l/20*cl; } } }
  float*h=room(N*D*4); lin(mats,f,N,nm,h); for(int k=0;k<T;k++) for(int a=0;a<A;a++){ float*o=h+(k*A+a)*D; const float*q=TT+(T-1-k)*D; for(int e=0;e<D;e+=4) st(o+e,add(ld(o+e),ld(q+e))); }
  int ng=UP(NG,16); float*g=room(ng*4),*c0=room(D*4),*c=room(D*4),*Ga=room(9*D*4); zero(g,ng*4); cpy(g,G,NG*4); lin(mats+1,g,1,ng,c0); for(int e=0;e<D;e+=4) st(c0+e,add(ld(c0+e),ld(GT+si*D+e))); silu(c0,D); lin(mats+2,c0,1,D,c); for(int e=0;e<D;e+=4) st(c+e,add(ld(c+e),add(ld(EO+j->to*D+e),ld(ED+j->td*D+e))));
  // pairs: [t][i][feature][j (12 wide)]
  float*F=room((uint32_t)T*A*NF*12*4),cl=1-t; zero(F,(uint32_t)T*A*NF*12*4); for(int k=0;k<T;k++){ float cx[12],cy[12]; for(int a=0;a<12;a++){ cx[a]=0;cy[a]=0; } for(int a=0;a<A;a++){ const float*X=x+(k*P*A+a)*2; cx[a]=(X[0]+X[2*A])*.5f; cy[a]=(X[1]+X[2*A+1])*.5f; }
    for(int i=0;i<A;i++){ float*o=F+(k*A+i)*NF*12; V C=sp(cl); for(int b=0;b<12;b+=4){ V dx=sub(sp(cx[i]),ld(cx+b)),dy=sub(sp(cy[i]),ld(cy+b)),d=wasm_f32x4_sqrt(add(mad(dx,dx,mul(dy,dy)),sp(1e-6f))); for(int r=0;r<7;r++){ V u=wasm_f32x4_div(sub(d,sp(RC[r])),sp(RW[r])); st(o+r*12+b,mul(vexp(wasm_f32x4_neg(mul(u,u))),C)); } st(o+9*12+b,C); st(o+10*12+b,mul(wasm_f32x4_div(dx,sp(20)),C)); st(o+11*12+b,mul(wasm_f32x4_div(dy,sp(20)),C)); }
      for(int q=0;q<A;q++){ o[7*12+q]=j->Q[i]==q; o[8*12+q]=j->att[i*22]==j->att[q*22]; } } }
  int mx=3*D>ML?3*D:ML; float*u=room(N*D*4),*w=room((uint32_t)N*mx*4),*y=room(N*D*4),*zz=room(N*D*4); float*Qs=room(TP*DH*4),*Kt=room(DH*TP*4),*Vs=room(TP*DH*4),*S=room(TP*TP*4),*Z=room(TP*DH*4); float iq=1.f/__builtin_sqrtf(DH);
  // (the last time round nobody asks any more of those known already: they are only looked at)
  int k0=0; for(int l=0;l<L;l++){ if(l==L-1) k0=j->known/P; const int n0=k0*A,n1=N-n0; const Mat*W=mats+3+l*7; lin(W+6,c,1,D,Ga);
    normmod(h,N,Ga,Ga+D,u); lin(W,u,N,D,w); for(int a=0;a<A;a++) for(int q=0;q<HD;q++){ for(int k=0;k<T;k++){ const float*r=w+(k*A+a)*3*D+q*DH; for(int e=0;e<DH;e+=4) st(Qs+k*DH+e,mul(ld(r+e),sp(iq))); for(int e=0;e<DH;e++) Kt[e*TP+k]=r[D+e]; cpy(Vs+k*DH,r+2*D,DH*4); } for(int e=0;e<DH;e++) for(int k=T;k<TP;k++) Kt[e*TP+k]=0;
        mm(T-k0,TP,DH,Qs+k0*DH,DH,Kt,TP,S+k0*TP,TP); for(int k=k0;k<T;k++){ float*s=S+k*TP; float al=TAU[q]; for(int r=0;r<T;r++) s[r]-=al*(r>k?r-k:k-r); softmax(s,T); } mm(T-k0,DH,T,S+k0*TP,TP,Vs,DH,Z+k0*DH,DH); for(int k=k0;k<T;k++) cpy(zz+(k*A+a)*D+q*DH,Z+k*DH,DH*4); }
    lin(W+1,zz+n0*D,n1,D,y); addg(h+n0*D,Ga+2*D,y,n1);
    normmod(h+n0*D,n1,Ga+3*D,Ga+4*D,u); lin(W+2,u,n1,D,w); for(int k=k0;k<T;k++) for(int q=0;q<HD;q++){ const float*r=w+(k-k0)*A*3*D+q*DH; float kt[64*12],s[A*16],qs[A*64]; for(int a=0;a<A;a++){ for(int e=0;e<DH;e++) kt[e*16+a]=r[a*3*D+D+e]; } 
        for(int a=0;a<A;a++) for(int e=0;e<DH;e+=4) st(qs+a*DH+e,mul(ld(r+a*3*D+e),sp(iq))); for(int e=0;e<DH;e++) for(int a=A;a<16;a++) kt[e*16+a]=0; mm(A,16,DH,qs,DH,kt,16,s,16); const float*pq=PW+(l*HD+q)*NF; V p0=sp(PB[l*HD+q]); for(int i=0;i<A;i++){ const float*o=F+(k*A+i)*NF*12; V a=add(p0,ld(s+i*16)),b=add(p0,ld(s+i*16+4)),d=add(p0,ld(s+i*16+8)); for(int e=0;e<NF;e++){ V m=sp(pq[e]); a=mad(m,ld(o+e*12),a); b=mad(m,ld(o+e*12+4),b); d=mad(m,ld(o+e*12+8),d); } st(s+i*16,a); st(s+i*16+4,b); st(s+i*16+8,d); softmax(s+i*16,A); } mm(A,DH,A,s,16,r+2*D,3*D,zz+k*A*D+q*DH,D); }
    lin(W+3,zz+n0*D,n1,D,y); addg(h+n0*D,Ga+5*D,y,n1);
    normmod(h+n0*D,n1,Ga+6*D,Ga+7*D,u); lin(W+4,u,n1,D,w); act(w,(uint32_t)n1*ML); lin(W+5,w,n1,ML,y); addg(h+n0*D,Ga+8*D,y,n1); }
  // (the last norm has a size and a shift of its own)
  for(int e=0;e<D;e++) u[N*D-D+e]=0; { float*sc=room(D*4); for(int e=0;e<D;e++) sc[e]=ONW[e]-1; normmod(h,N,sc,ONB,u); } float*o16=w; lin(mats+3+L*7,u,N,D,o16); for(int k=0;k<T;k++) for(int a=0;a<A;a++) for(int p=0;p<P;p++) cpy(op+((k*P+p)*A+a)*NO,o16+(k*A+a)*16+p*NO,NO*4); top=mk; }
// The plainest men there are (prior.py): one of the five with the ball goes on as he goes, his pace wearing off, drifting to where his kind stand; the one who guards him is drawn to between him and the rim, and goes with him. z: the pushes on them, each come and gone in a while
static const float FO[2]={0.9433f,0.9157f},KO[2]={0.00325f,0.00216f},SO[2]={0.2183f,0.2106f},RO[2]={0.4169f,0.3121f},FD[2]={0.897f,0.8691f},KD[2]={0.01029f,0.01016f},GR[2]={0.4391f,0.5215f},KV[2]={0.0341f,0.0451f},SD[2]={0.1897f,0.1742f},RD[2]={0.5304f,0.4274f};
static void plain(const Job*j,const float*x,int m,float*n){ const float*b=x+(m-1)*2*A,*a=b-2*A; for(int i=0;i<A/2;i++) for(int c=0;c<2;c++){ int e=i*2+c,g=e+A; float h=c?25.f:21.5f+(-0.45f)*j->att[i*22+1],rim=c?25.f:5.25f; n[e]=b[e]+FO[c]*(b[e]-a[e])-KO[c]*(b[e]-h); n[g]=b[g]+FD[c]*(b[g]-a[g])-KD[c]*(b[g]-b[e]-GR[c]*(rim-b[e]))+KV[c]*(b[e]-a[e]); } }
// x: where each is with pushes z (a man's `w` wide in floats) from frame `known` on
static void way(const Job*j,const float*z,int w,float*x){ int M=j->M,kn=j->known; float u[2*A]; for(int e=0;e<2*A;e++) u[e]=0; if(x!=j->x) cpy(x,j->x,kn*A*8); for(int m=kn;m<M;m++){ float n[2*A]; plain(j,x,m,n); for(int a=0;a<A;a++) for(int c=0;c<2;c++){ int e=a*2+c; u[e]=(a<A/2?RO:RD)[c]*u[e]+z[(m*A+a)*w+c]; x[m*2*A+e]=n[e]+(a<A/2?SO:SD)[c]*u[e]; } } }
// and the pushes that take them so
static void pushes(const Job*j,const float*x,float*z,int w){ int M=j->M; float u[2*A]; for(int e=0;e<2*A;e++) u[e]=0; for(int m=j->known;m<M;m++){ float n[2*A]; plain(j,x,m,n); for(int a=0;a<A;a++) for(int c=0;c<2;c++){ int e=a*2+c; float v=(x[m*2*A+e]-n[e])/(a<A/2?SO:SD)[c]; z[(m*A+a)*w+c]=v-(a<A/2?RO:RD)[c]*u[e]; u[e]=v; } } }
// what a push on him does to where he is, i frames on (o: the five; d: their guards; m: a man's, to his guard)
static float Io[256][2],Id[256][2],Im[256][2];
static void what(int n){ for(int c=0;c<2;c++){ float o0=0,o1=0,d0=0,d1=0,m0=0,m1=0,uo=1,ud=1; for(int i=0;i<n;i++){ float o=o1+FO[c]*(o1-o0)-KO[c]*o1+SO[c]*uo,d=d1+FD[c]*(d1-d0)-KD[c]*d1+SD[c]*ud,q=m1+FD[c]*(m1-m0)-KD[c]*(m1-(1-GR[c])*o1)+KV[c]*(o1-o0); Io[i][c]=o; Id[i][c]=d; Im[i][c]=q; o0=o1;o1=o;d0=d1;d1=d;m0=m1;m1=q; uo*=RO[c]; ud*=RD[c]; } } }
// what the net says is said of what is seen (the little noise there is, taken off by a little), as pushes and as places: his pushes say how he goes from one moment to the next, where the net has him says where that takes him: the way nearest both
#define MU .07
#define ZS2 (.85f*.85f)
static void fuse(const Job*j,const float*z,const float*x,float t,float*o){ int M=j->M,kn=j->known,n=M-kn; if(n<=0) return; const double d0=1/.25,d1=-1.87/.25,d2=.87/.25; static double L0[256],L1[256],L2[256],r[256]; uint32_t mk=top; float*B=room(M*A*8),*X=room(M*A*8),*zz=room(M*A*8);
  for(int i=0;i<n;i++){ double a0=d0*d0+(i+1<n?d1*d1:0)+(i+2<n?d2*d2:0)+MU,l1=0,l2=0; if(i>0) l1=d1*d0+(i+1<n?d2*d1:0); if(i>1) l2=d2*d0; if(i>1){ l2/=L0[i-2]; l1-=l2*L0[i-2]*L1[i-1]; } if(i>0) l1/=L0[i-1]; L1[i]=l1; L2[i]=l2; L0[i]=a0-(i>0?l1*l1*L0[i-1]:0)-(i>1?l2*l2*L0[i-2]:0); }
  float q1=1-t,dp=ZS2*q1*q1+t*t,dy=q1*q1+t*t,ps=ZS2*q1/dp,po=.85f*t/__builtin_sqrtf(dp),cs=q1/dy,co=t/__builtin_sqrtf(dy); 
  for(int i=kn*A;i<M*A;i++) for(int c=0;c<2;c++) o[i*NO+c]=ps*z[i*2+c]+po*o[i*NO+c];
  zero(zz,M*A*8); way(j,zz,2,B); way(j,o,NO,X); float vo[2]={0,0},vd[2]={0,0};
  for(int i=0;i<n;i++) for(int c=0;c<2;c++){ vo[c]+=Io[i][c]*Io[i][c]; vd[c]+=Id[i][c]*Id[i][c]+Im[i][c]*Im[i][c]; float so=co*__builtin_sqrtf(vo[c]),sd=co*__builtin_sqrtf(vd[c]); for(int a=0;a<A;a++){ int e=((kn+i)*A+a)*2+c; zz[e]=B[e]+cs*(x[e]-B[e])+(a<A/2?so:sd)*o[((kn+i)*A+a)*NO+4+c]; } }
  for(int a=0;a<A;a++) for(int c=0;c<2;c++){ for(int i=0;i<n;i++){ int e=((kn+i)*A+a)*2+c; r[i]=MU*((double)zz[e]-X[e]); }
    for(int i=1;i<n;i++) r[i]-=L1[i]*r[i-1]+(i>1?L2[i]*r[i-2]:0); for(int i=0;i<n;i++) r[i]/=L0[i]; for(int i=n-2;i>=0;i--) r[i]-=L1[i+1]*r[i+1]+(i+2<n?L2[i+2]*r[i+2]:0);
    for(int i=0;i<n;i++) X[((kn+i)*A+a)*2+c]+=(float)r[i]; }
  pushes(j,X,o,NO); top=mk; }
// who has to be where as it ends (the man it is about; or who comes away with the ball): the least more push all along his way that has him there
static void pinned(const Job*j,float*o,int w,float ax,float ay){ int M=j->M,kn=j->known; uint32_t mk=top; float*x=room(M*A*8); way(j,o,NO,x); for(int c=0;c<2;c++){ float e=(c?ay:ax)-x[((M-1)*A+w)*2+c],q=0; for(int m=kn;m<M;m++){ float r=(w<A/2?Io:Id)[M-1-m][c]; q+=r*r; } e/=q; for(int m=kn;m<M;m++) o[(m*A+w)*NO+c]+=e*(w<A/2?Io:Id)[M-1-m][c]; } top=mk; }
static void pin(const Job*j,float*o){ const float*G=j->G; int w=-1,v=-1,aft=G[11]+G[12]+G[13]>0; for(int a=0;a<A;a++){ if(j->hason[a]>0) v=a; if(j->att[a*22+2]>0) w=a; } if(!aft&&w>=0) pinned(j,o,w,G[4]*12+23,G[5]*12+25); if(v>=0&&(aft?!(G[12]>0):v!=w)) pinned(j,o,v,j->onat[v*2],j->onat[v*2+1]); }      // (then the man who is told to be on him by then)
// WHAT NOBODY TOLD THE NET HE DOES THERE: a dunk is not any shot at the rim - he comes in to it from farther out, harder, and with nobody by him, or he would have laid it in - and a floater, a hook and a man falling away from it are not any shot from where they go up. So of all the ways still
// open to the ten, those that kind of shot is come to are the likelier: by e^off a foot he is the farther from his spot SOON frames before he is on it, and by e^goes GOES frames before; by e^(out[0]*o+out[1]*o*o), o how many feet farther from the rim than his spot he was, SOON and GOES frames before
// (so they come as many ways as they do, neither all one way nor any way at all); by e^clear a foot each of theirs is the farther from him, up to NEAR ft, by then and after. Each goes the way that is likelier by that times how far apart his ways still are (by the noise left, t): much at first, and as it
// settles nothing any more - by the least push, the man's own end where it is; and all the others are laid to it.
#define SOON 5
#define GOES 3
#define NEAR 9.f
static float still(float t){ float d=1-t; return ZS2*t*t/(ZS2*d*d+t*t); }
// (the least push that has him by g the farther along at frame k, his end where it is)
static void sooner(const Job*j,float*o,int w,int k,const float*g){ int M=j->M,kn=j->known; for(int c=0;c<2;c++){ float ab=0,bb=0; for(int m=kn;m<M;m++){ float b=Io[M-1-m][c]; ab+=(m<=k?Io[k-m][c]:0)*b; bb+=b*b; } for(int m=kn;m<M;m++) o[(m*A+w)*NO+c]+=g[c]*((m<=k?Io[k-m][c]:0)-ab/bb*Io[M-1-m][c]); } }
// (how far apart he still is there, c-ways, of what noise there is)
static float loose(const Job*j,int k,int c){ float ab=0,aa=0,bb=0; for(int m=j->known;m<j->M;m++){ float b=Io[j->M-1-m][c],a=m<=k?Io[k-m][c]:0; ab+=a*b; aa+=a*a; bb+=b*b; } return aa-ab*ab/bb; }
static void comes(const Job*j,float*o,float t){ int M=j->M,kn=j->known,k=M-1-SOON,w=-1,v=-1; if(k<kn||(j->off==0&&j->goes==0&&j->clear==0&&j->out[0][0]==0&&j->out[1][0]==0)) return; for(int a=0;a<A;a++){ if(j->att[a*22+2]>0) w=a; if(j->hason[a]>0) v=a; } if(w<0) return;
  uint32_t mk=top; float*x=room(M*A*8),s=still(t); way(j,o,NO,x);
  for(int h=0;h<2;h++){ float u=h?j->goes:j->off; if(u==0) continue; int k=M-1-(h?GOES:SOON); const float*p=x+(k*A+w)*2,*q=x+((M-1)*A+w)*2; float d[2]={p[0]-q[0],p[1]-q[1]},l=__builtin_sqrtf(d[0]*d[0]+d[1]*d[1]+1.f),g[2]={s*u*d[0]/l,s*u*d[1]/l}; sooner(j,o,w,k,g); }
  for(int h=0;h<2;h++){ float b=j->out[h][0],e=j->out[h][1]; if(b==0&&e==0) continue; int k=M-1-(h?GOES:SOON); way(j,o,NO,x); const float*p=x+(k*A+w)*2,*q=x+((M-1)*A+w)*2; float d[2]={p[0]-5.25f,p[1]-25.f},f[2]={q[0]-5.25f,q[1]-25.f},l=__builtin_sqrtf(d[0]*d[0]+d[1]*d[1]+.1f),n=l-__builtin_sqrtf(f[0]*f[0]+f[1]*f[1]),q2=d[0]*d[0]/(l*l)*loose(j,k,0)+d[1]*d[1]/(l*l)*loose(j,k,1);
    float u=s*(b+2*e*n)/(1+(e<0?-2*e*s*q2:0)),g[2]={u*d[0]/l,u*d[1]/l}; sooner(j,o,w,k,g); }
  // (but the man who is told to be on him)
  if(j->clear!=0) for(int a=A/2;a<A;a++) if(a!=v) for(int f=k;f<M;f++){ const float*p=x+(f*A+a)*2,*q=x+(f*A+w)*2; float d[2]={p[0]-q[0],p[1]-q[1]},l=__builtin_sqrtf(d[0]*d[0]+d[1]*d[1]+.1f); if(l<NEAR) for(int c=0;c<2;c++){ float g=s*j->clear*d[c]/l/(SOON+1); for(int m=kn;m<=f;m++) o[(m*A+a)*NO+c]+=g*Id[f-m][c]; } } top=mk; }
#include "ball.h"
// who has it, one or none, the way a ball goes round (ball.h), for the net's word on it (o: 2 how much he has it, 3 on his dribble)
static void round_(const Job*j,float*o){ int M=j->M,kn=j->known,end=-1,ast=-1,s0=-1; const float*G=j->G; uint32_t mk=top; float*x=room(M*A*8),*h=room(M*A*8); int*w=(int*)room(M*4); way(j,o,NO,x); for(int i=0;i<M*A;i++) h[i*2]=o[i*NO+2];
  for(int a=0;a<A/2;a++){ if(kn>0&&j->ball[((kn-1)*A+a)*2]>0) s0=a; if(G[0]+G[1]+G[2]+G[3]>0){ if(j->att[a*22+2]>0) end=a; if(j->att[a*22+3]>0) ast=a; } } if(end<0) ast=-1;
  if(!(j->said>0&&told(M,h,x,kn,j->said,j->man,j->when,end>=0,j->lo,j->hi,w))) balls(M,h,x,kn,s0,end,ast,j->lo,j->hi,w);
  for(int m=kn;m<M;m++) for(int a=0;a<A;a++){ float*q=o+(m*A+a)*NO; float b=w[m]==a?1.f:-1.f; q[3]=b>0&&q[3]>0?1.f:-1.f; q[2]=b; } top=mk; }
// two men about to go through each other step round each other, as much as the NBA's do: how far, for how long and which of them more is learned (aside.py, fitaside.py). The passes lay a man only as near as the noise of the last lets them see
static float ex1(float v){ float o[4]; st(o,vexp(sp(v))); return o[0]; }
static void aside(const Job*j,float*x,const float*h){ int M=j->M,kn=j->known,fix[A],sh=-1,on=-1,aft=j->G[11]+j->G[12]+j->G[13]>0; uint32_t mk=top; float*d=room(M*A*8); zero(d,M*A*8); const float*wa=AS,*ba=wa+72,*wb=ba+12,*bb=wb+24,*wc=bb+2;
  for(int a=0;a<A;a++){ fix[a]=0; if(j->hason[a]>0) on=a; if(j->att[a*22+2]>0) sh=a; } if(!aft&&sh>=0) fix[sh]=1; if(on>=0&&(!aft||!(j->G[12]>0))) fix[on]=1;
  for(int m=kn>1?kn:1;m<M;m++){ const float*p=x+m*2*A,*q=p-2*A; for(int a=0;a<A;a++) for(int b=a+1;b<A;b++){ float ax=q[a*2]-q[b*2],ay=q[a*2+1]-q[b*2+1],ux=p[a*2]-p[b*2]-ax,uy=p[a*2+1]-p[b*2+1]-ay,l=ux*ux+uy*uy+1e-3f,u=-(ax*ux+ay*uy)/l; if(!(u>0&&u<=1)) continue;
      float rx=ax+u*ux,ry=ay+u*uy,n=__builtin_sqrtf(rx*rx+ry*ry+1e-6f); if(!(n<6)) continue; float v[2],rel=__builtin_sqrtf(l)/.2f; for(int e=0;e<2;e++){ int i=e?b:a; float gx=p[i*2]-q[i*2],gy=p[i*2+1]-q[i*2+1]; v[e]=__builtin_sqrtf(gx*gx+gy*gy+1e-4f)/.2f; }
      float ha=h[(m*A+a)*2]>0,hb=h[(m*A+b)*2]>0,dv=v[0]-v[1],f[6]={n/3,rel/15,(v[0]+v[1])/20,(dv<0?-dv:dv)/10,(a<A/2)==(b<A/2),ha+hb},o0=bb[0],o1=bb[1];
      for(int k=0;k<12;k++){ float s=ba[k]; for(int e=0;e<6;e++) s+=wa[k*6+e]*f[e]; s/=1+ex1(-s); o0+=wb[k]*s; o1+=wb[12+k]*s; }
      float far=o0*o0*rel/(rel+2),tau=.25f+.6f/(1+ex1(-o1)),w=1/(1+ex1(-(wc[0]*dv/10+wc[1]*(ha-hb)+wc[2]*((a<A/2)-(b<A/2))))),c=m-1+u; rx/=n; ry/=n;
      for(int k=m-21>kn?m-21:kn;k<M&&k<m+21;k++){ float t=(k-c)*.2f/tau,g=far*ex1(-.5f*t*t); d[(k*A+a)*2]+=w*g*rx; d[(k*A+a)*2+1]+=w*g*ry; d[(k*A+b)*2]-=(1-w)*g*rx; d[(k*A+b)*2+1]-=(1-w)*g*ry; } } }
  for(int m=kn;m<M;m++){ float a0=(m-kn+1)/2.5f,a1=(M-1-m)/2.5f,r=1-ex1(-a0*a0),q=1-ex1(-a1*a1); for(int a=0;a<A;a++) for(int c=0;c<2;c++) x[(m*A+a)*2+c]+=d[(m*A+a)*2+c]*(fix[a]?r*q:r); } top=mk; }
// (and where the game says who has it, the first pass is told: each of them from about when he gets it till the ball is on its way to the next)
#define ONWAY 3
static int near_(float v){ return (int)(v+.5f); }
static void first_(const Job*j,float*h){ int M=j->M,kn=j->known,K=j->said,m=kn; if(K<1) return; for(int i=kn*A*2;i<M*A*2;i++) h[i]=-1; for(int k=0;k<K;k++){ int a=k?near_(j->when[k]):kn,e=k<K-1?near_(j->when[k+1])-ONWAY:M; if(a<kn) a=kn; if(e<a+1) e=a+1; for(m=a;m<e&&m<M;m++) h[(m*A+j->man[k])*2]=h[(m*A+j->man[k])*2+1]=1; } }
// (who has the ball is settled by the second pass: from then on the men are laid round the ball as it goes)
int EXP(play)(const Job*j){ int M=j->M,kn=j->known,n=M*A*2; uint32_t mk=top; float*z=room(n*4),*h=room(n*4),*x=room(n*4),*o=room(n/2*NO*4); cpy(z,j->z,n*4); cpy(h,j->hn,n*4); first_(j,h); zero(z,kn*A*8); cpy(h,j->ball,kn*A*8); what(M-kn);
  for(int s=0;s<NSTEP;s++){ float t=TS[s],e=TS[s+1]; way(j,z,2,x); net(j,z,x,h,s,t,o); fuse(j,z,x,t,o); int all=j->mode==1&&s>=2; if(all) for(int i=kn*A;i<M*A;i++) for(int c=0;c<2;c++) o[i*NO+2+c]=h[i*2+c]; if(j->mode==1){ pin(j,o); comes(j,o,t); round_(j,o); } for(int i=kn*A;i<M*A;i++) for(int c=0;c<2;c++){ float p=o[i*NO+c],q=o[i*NO+2+c]; if(j->mode==1&&e>0){ z[i*2+c]=(1-e)*p+e*j->z[(s+1)*n+i*2+c]; h[i*2+c]=s>=1?q:(1-e)*q+e*j->hn[(s+1)*n+i*2+c]; } else { float a=(e-t)/t; z[i*2+c]+=a*(z[i*2+c]-p); h[i*2+c]+=a*(h[i*2+c]-q); } } }
  way(j,z,2,j->ox); aside(j,j->ox,h); cpy(j->oh,h,n*4); top=mk; return 0; }
void EXP(once)(const Job*j,int s,float*o){ int n=j->M*A*2; uint32_t mk=top; float*x=room(n*4); way(j,j->z,2,x); net(j,j->z,x,j->hn,s,TS[s],o); top=mk; }
