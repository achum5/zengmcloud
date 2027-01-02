/* who has the ball, out of how much the net says each has it: the likeliest way it goes round, for a ball as the NBA's go: touches as long as theirs come out
   (each between two passes, and the shooter's last), a pass in the air as long as its length takes (balls.py). What a touch costs by how long it is, a pass, and a
   shot by the man who has it already is fitted by how whole plays come out, not read off the NBA's: the net's word counts beside it (touches.py) */
#define BK 10
#ifndef SDK
#define SDK .45f
#define TAIL .15f
#endif
#ifndef MOFF
#define MOFF 1.45f
#endif
#ifndef AB
#define AB .2f
#endif
#ifndef C_
#define C_ static const
#endif
/* (costs: what the net says counts BW; he keeps it a frame longer; he gives it to one of the four, or fumbles it) */
C_ float BW=.8f,STAY=.06f,GIVE=-0.06f,SELF=.81f,ALONE=2.83f;
/* (and what a touch so many frames long costs beside that, fitted so that they come out as long as the NBA's: between two passes, and the shooter's) */
C_ float MID[13]={1.79f,0.81f,0.75f,0.76f,0.78f,0.78f,0.70f,0.70f,0.50f,0.50f,0.30f,0.30f,0.00f},LAST[13]={2.29f,1.19f,0.59f,0.46f,0.41f,0.98f,1.07f,1.07f,0.84f,0.84f,0.50f,0.50f,0.00f},LAST3[13]={4.25f,2.30f,0.55f,-0.37f,-0.48f,0.31f,1.07f,1.07f,1.22f,1.22f,0.52f,0.52f,0.00f};
static float inAir(int k,float d){ float m=.98f*__builtin_sqrtf(d+.01f)-MOFF,e; if(m<0)m=0; e=((float)k-m)/SDK; e=.5f*e*e; return e<4.5f?e+.44f:4.94f+(e-4.5f)*TAIL; }
static float bE[256][6],bN[256][5],bC[256],bH[257][5]; static short bJ[256][6],bT[256][6],bA[256][6];      /* best till he lets it go at t, of a touch begun at bA; best till he comes to have it at t, from whom, and when that one let go (-1: nobody; -2: he had it before); the sixth: him who throws it in, still out there with it */
static float long_(const float*w,int len){ return w[len<13?len-1:12]+STAY*(len-1); }
static float says(const float*h,int t,int j){ return BW*h[t*20+j*2]; }
/* T frames, h (T,10,2), x (T,10,2); first: the frame the net begins at (all before are known), s0 who has it before that (-1 nobody); end: who has it at the end (-1: anybody); ast: who it comes to him from (-1: anybody); lo,hi: thrown in by s0, caught between these two frames by another (hi -1: no throw-in) */
#define X_(t,j) (x+((first+(t)>0?first+(t):0)*20+((j)>4?s0:(j))*2))
#define FROM_(t,i,j,u) ((j)<5?hi<0||(u)>=0:hi>=0&&(t)>=lo&&(t)<=hi&&(i)!=s0&&(u)>=0)
/* he comes to have it at t: off whom, best of all */
static float got(const float*x,int first,int s0,int ast,int lo,int hi,int t,int i,int*bj,int*bt){
  const float big=1e9f; float b=-big; int j,k; *bj=-1; *bt=-1;
  for(k=0;k<BK;k++){ int u=t-1-k; if(u<-1)break; for(j=0;j<6;j++){ float e,d0,d1,c; if((j==i&&(k<1||ast>=0))||!FROM_(t,i,j,u))continue;
    if(u<0){ if(s0<0){ if(j)continue; e=bC[t]-1.6f-(t>2?(t-2)*.5f:0)-(ast>=0?12:0); if(e>b){b=e;*bj=-1;*bt=-1;} continue; } if(j!=s0)continue; e=0; } else e=bE[u][j];
    if(e<-1e8f)continue; d0=X_(u,j)[0]-X_(t,i)[0]; d1=X_(u,j)[1]-X_(t,i)[1]; c=j==i?GIVE+SELF+.3f*k+1.f:GIVE+inAir(k,__builtin_sqrtf(d0*d0+d1*d1))+(ast>=0&&ast!=(j>4?s0:j)?25:0); e+=bC[t]-bC[u+1]-c; if(e>b){b=e;*bj=j;*bt=u;} } }
  return b; }
static void balls(int T,const float*h,const float*x,int first,int s0,int end,int ast,int lo,int hi,int*out){
  int t,i,j,a,n=T-first; const float big=1e9f; float sum=0; if(n<=0)return; if(n>255)n=255,first=T-255; lo-=first; hi-=first; if(s0<0||lo<1||hi<lo||hi>n-2)hi=-1;
  bC[0]=0; for(j=0;j<5;j++)bH[0][j]=0;
  for(t=0;t<n;t++){ float q=0; for(j=0;j<5;j++){ q+=(h[(first+t)*20+j*2]+1)*.5f; bH[t+1][j]=bH[t][j]+says(h,first+t,j); } q=1-2*q; if(q<-1)q=-1; if(q>1)q=1; q+=AB; sum+=BW*q; bC[t+1]=sum; }
  if(hi>=0)for(t=0;t<n;t++){ bE[t][5]=bH[t+1][s0]-STAY*(t+1); bA[t][5]=0; bJ[t][5]=5; bT[t][5]=-2; }
  for(t=0;t<n;t++)for(i=0;i<5;i++){
    float b=-big; int at=-1,bj=-1,bt=-1;
    if(t==0&&s0==i&&hi<0){ bN[t][i]=0; bJ[t][i]=(short)i; bT[t][i]=-2; } else { bN[t][i]=got(x,first,s0,-1,lo,hi,t,i,&bj,&bt); bJ[t][i]=(short)bj; bT[t][i]=(short)bt; }
    for(a=t;a>=0;a--){ float e=bN[a][i]; if(e<-1e8f)continue; e+=bH[t+1][i]-bH[a][i]-(bT[a][i]==-2?STAY*(t+1):long_(MID,t-a+1)); if(e>b){b=e;at=a;} }
    bE[t][i]=b; bA[t][i]=(short)at;
  }
  t=n-1; i=0;
  if(end>=0&&end<5){                                            /* his last touch: how long he has it before he goes up, and who from */
    float b=-big,rx=X_(n-1,end)[0]-5.25f,ry=X_(n-1,end)[1]-25.f; int at=-1,bj=-1,bt=-1,q,l; const float*last=rx*rx+ry*ry>22*22?LAST3:LAST;      /* (a three takes him longer to gather and go up with than one from near the rim) */
    for(a=n-1;a>=0;a--){ float e,w=bH[n][end]-bH[a][end];
      if(a==0&&s0==end&&hi<0){ e=w-STAY*(n-1)+ALONE-(ast>=0?30:0); if(e>b){b=e;at=0;bt=-2;} }
      e=got(x,first,s0,ast,lo,hi,a,end,&q,&l)+w-long_(last,n-a); if(e>b){b=e;at=a;bj=q;bt=l;} }
    i=end;
    if(at>=0&&b>-1e8f){ for(t=n-1;t>=at;t--)out[first+t]=end; if(bt==-2)return; for(t=at-1;t>bt;t--)out[first+t]=-1; if(bt<0)return; t=bt; i=bj; }
  } else for(j=1;j<5;j++)if(bE[n-1][j]>bE[n-1][i])i=j;
  while(t>=0){ int k,u,j2; a=bA[t][i]; if(a<0)break; for(k=t;k>=a;k--)out[first+k]=i>4?s0:i; u=bT[a][i]; if(u==-2)break; j2=bJ[a][i]; for(k=a-1;k>u&&k>=0;k--)out[first+k]=-1; if(j2<0||u<0)break; t=u; i=j2; }
}
#undef FROM_
#undef X_
