/* who has the ball, out of how much the net says each has it: the likeliest way it goes round, for a ball as the NBA's go
   (a man gives it up as likely at one moment as at the next, about once in 3.4 s; a pass is in the air as long as its length takes; balls.py) */
#define BK 10
#ifndef SDK
#define SDK .45f
#define TAIL .15f
#define ONE 2.f
#endif
#ifndef MOFF
#define MOFF 1.75f
#endif
#ifndef AB
#define AB .2f
#endif
static const float BW=1.5f,STAY=.06f,GIVE=2.85f+1.49f,SELF=2.3f-1.49f;        /* what the net says counts BW; to one of the four others, or he fumbles it */
static float inAir(int k,float d){ float m=.98f*__builtin_sqrtf(d+.01f)-MOFF,e; if(m<0)m=0; e=((float)k-m)/SDK; e=.5f*e*e; return e<4.5f?e+.44f:4.94f+(e-4.5f)*TAIL; }
static float bE[256][6],bC[256]; static short bJ[256][6],bT[256][6];           /* best till he has it at t; from whom, and when that one let go (-1: he had it before); the sixth: him who throws it in, still out there with it */
static float says(const float*h,int t,int j){ return BW*h[t*20+j*2]; }
/* T frames, h (T,10,2), x (T,10,2); first: the frame the net begins at (all before are known), s0 who has it before that (-1 nobody); end: who has it at the end (-1: anybody); ast: who it comes to him from (-1: anybody); lo,hi: thrown in by s0, caught between these two frames by another (hi -1: no throw-in) */
static void balls(int T,const float*h,const float*x,int first,int s0,int end,int ast,int lo,int hi,int*out){
  int t,i,j,k,n=T-first; const float big=1e9f; float sum=0; if(n<=0)return; if(n>255)n=255,first=T-255; lo-=first; hi-=first; if(s0<0||lo<1||hi<lo||hi>n-2)hi=-1;
  bC[0]=0;
  for(t=0;t<n;t++){ float a=0; for(j=0;j<5;j++)a+=(h[(first+t)*20+j*2]+1)*.5f; a=1-2*a; if(a<-1)a=-1; if(a>1)a=1; a+=AB; sum+=BW*a; bC[t+1]=sum; }
#define H_(t,j) says(h,first+(t),j)
#define X_(t,j) (x+((first+(t)>0?first+(t):0)*20+((j)>4?s0:(j))*2))
#define FROM_(t,i,j,u) ((j)<5?hi<0||(u)>=0:hi>=0&&(t)>=lo&&(t)<=hi&&(i)!=s0&&(u)>=0)
  if(hi>=0)for(t=0;t<n;t++){ bE[t][5]=(t?bE[t-1][5]:0)-STAY+H_(t,s0); bJ[t][5]=5; bT[t][5]=-2; }
  for(t=0;t<n;t++)for(i=0;i<5;i++){
    float b=-big; int bj=-1,bt=-1;
    if(t==0){ if(s0==i&&hi<0){b=-STAY;bj=i;bt=-2;} } else { b=bE[t-1][i]-STAY; bj=i; bt=-2; }
    for(k=0;k<BK;k++){ int u=t-1-k; if(u<-1)break; for(j=0;j<6;j++){ float e,d0,d1,c; if((j==i&&k<1)||!FROM_(t,i,j,u))continue; if(u<0){ if(s0<0){ if(j)continue; c=1.6f+(t>2?(t-2)*.5f:0); if(bC[t]-c>b){b=bC[t]-c;bj=-1;bt=-1;} continue; } if(j!=s0)continue; e=0; } else e=bE[u][j];
      if(e<-1e8f)continue; d0=X_(u,j)[0]-X_(t,i)[0]; d1=X_(u,j)[1]-X_(t,i)[1]; c=j==i?GIVE+SELF+.3f*k+1.f:GIVE+inAir(k,__builtin_sqrtf(d0*d0+d1*d1)); if(u>=0&&bT[u][j]!=-2)c+=ONE; e+=bC[t]-bC[u+1]-c; if(e>b){b=e;bj=j;bt=u;} } }
    bE[t][i]=b<-1e8f?-big:b+H_(t,i); bJ[t][i]=bj; bT[t][i]=bt;
  }
  t=n-1; i=0;
  if(end>=0&&end<5){                                            /* his last touch: how long he has it before he goes up, and who from */
    float suf=0,b=-big; int b1=-1,bj=-1,bt=-1,t1;
    for(t1=n-1;t1>=0;t1--){ int len=n-t1; suf+=H_(t1,end); { float w=-suf*0,e,c; int q=bJ[t1][end],l=bT[t1][end]; w=(len==1?6.f:len==2?1.f:0)+STAY*(len-1);
        if(t1==0&&s0==end&&hi<0){ e=suf-w; if(ast>=0)e-=30; if(e>b){b=e;b1=0;bj=end;bt=-2;} }
        for(k=0;k<BK;k++){ int u=t1-1-k; if(u<-1)break; for(j=0;j<6;j++){ float d0,d1; if(j==end||!FROM_(t1,end,j,u))continue; if(u<0){ if(s0<0){ if(j)continue; c=1.6f+(t1>2?(t1-2)*.5f:0); e=suf-w+bC[t1]-c-(ast>=0?12:0); if(e>b){b=e;b1=t1;bj=-1;bt=-1;} continue; } if(j!=s0)continue; e=0; } else e=bE[u][j];
          if(e<-1e8f)continue; d0=X_(u,j)[0]-X_(t1,end)[0]; d1=X_(u,j)[1]-X_(t1,end)[1]; c=GIVE+inAir(k,__builtin_sqrtf(d0*d0+d1*d1))+(ast>=0&&ast!=(j>4?s0:j)?25:0); if(u>=0&&bT[u][j]!=-2)c+=ONE; e+=bC[t1]-bC[u+1]-c+suf-w; if(e>b){b=e;b1=t1;bj=j;bt=u;} } }
        if(q==end&&l>=0&&ast<0){ int u=l; e=bE[u][end]; if(e>-1e8f){ e+=bC[t1]-bC[u+1]-(GIVE+SELF+.3f*(t1-1-u)+1.f)+suf-w; if(e>b){b=e;b1=t1;bj=end;bt=u;} } } } }
    if(b1>=0){ for(t=n-1;t>=b1;t--)out[first+t]=end; if(bt==-2){ return; } for(t=b1-1;t>bt;t--)out[first+t]=-1; if(bt<0)return; t=bt; i=bj; } else i=end;
  } else for(j=1;j<5;j++)if(bE[n-1][j]>bE[n-1][i])i=j;
  while(t>=0){ int j2=bJ[t][i],u=bT[t][i]; out[first+t]=i>4?s0:i; if(u==-2){t--;continue;} for(k=t-1;k>u&&k>=0;k--)out[first+k]=-1; t=u; if(j2<0||t<0)break; i=j2; }
#undef H_
#undef X_
#undef FROM_
}
