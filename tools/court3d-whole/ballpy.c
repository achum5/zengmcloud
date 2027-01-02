#include "ball.h"
void many(int B,int M,const float*h,const float*x,const int*first,const int*s0,const int*end,const int*ast,int*out){ int b; for(b=0;b<B;b++)balls(M,h+b*M*20,x+b*M*20,first[b],s0[b],end[b],ast[b],-1,-1,out+b*M); }
