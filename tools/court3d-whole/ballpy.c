#include "ball.h"
void many(int B,int M,const float*h,const float*x,const int*first,const int*s0,const int*end,const int*ast,int*out){ int b; for(b=0;b<B;b++)balls(M,h+b*M*20,x+b*M*20,first[b],s0[b],end[b],ast[b],-1,-1,out+b*M); }
/* (told who has it, one after another: K to a play at most, man -1 past the last of them; the first frame it begins at is his who has it then) */
void many_told(int B,int M,const float*h,const float*x,const int*first,int K,const int*man,const float*when,const int*shot,int*out,int*ok){ int b,k; for(b=0;b<B;b++){ for(k=0;k<K&&man[b*K+k]>=0;k++); ok[b]=told(M,h+b*M*20,x+b*M*20,first[b],k,man+b*K,when+b*K,shot[b],-1,-1,out+b*M); } }
