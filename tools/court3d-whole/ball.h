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
C_ float BW=.8f,STAY=.06f,GIVE=-0.42f,SELF=.81f,ALONE=2.25f;
/* (and what a touch so many frames long costs beside that, fitted so that they come out as long as the NBA's: between two passes, and the shooter's) */
C_ float MID[13]={1.60f,0.88f,0.76f,0.77f,0.70f,0.70f,0.62f,0.62f,0.32f,0.32f,0.09f,0.09f,0.00f},LAST[13]={1.66f,0.28f,-0.33f,-0.13f,-0.44f,0.20f,0.34f,0.34f,0.07f,0.07f,0.07f,0.07f,0.00f},LAST3[13]={3.07f,1.45f,0.10f,-0.56f,-0.49f,0.35f,1.00f,1.00f,0.89f,0.89f,0.61f,0.61f,0.00f};
/* (and what a pass costs by how far it goes, every 6 ft, and by how near theirs are to the way of it, every foot, on his half of it (his own man, whom he throws it past) and on the half of the man it is for (somebody who could step in to it: the NBA's leave that one a good deal more), as often as the NBA's men throw them: without it he was given to the man 30 ft off or behind a defender as gladly as to the next one) */
/* (HELD: so much less for each frame past the twelfth: now and then he keeps it and keeps it) */
C_ float HELD=0.049f,LATE=1.92f,FAR[9]={-1.28f,0.89f,0.13f,0.00f,-0.35f,0.90f,1.21f,2.01f,2.59f},LANE[12]={2.87f,0.31f,-1.22f,0.22f,-0.18f,0.00f,6.11f,2.58f,2.87f,3.52f,2.01f,0.00f};
static float inAir(int k,float d){ float m=.98f*__builtin_sqrtf(d+.01f)-LATE,e; if(m<0)m=0; e=((float)k-m)/SDK; e=.5f*e*e; return e<4.5f?e+.44f:4.94f+(e-4.5f)*TAIL; }
static float bE[256][6],bN[256][5],bC[256],bH[257][5]; static short bJ[256][6],bT[256][6],bA[256][6];      /* best till he lets it go at t, of a touch begun at bA; best till he comes to have it at t, from whom, and when that one let go (-1: nobody; -2: he had it before); the sixth: him who throws it in, still out there with it */
static float far_(float d){ int i; d*=1/6.f; i=(int)d; return i>7?FAR[8]:FAR[i]+(d-i)*(FAR[i+1]-FAR[i]); }
/* the nearest of theirs on either half of a pass let go at u and caught at t, when it goes by him (not within 3 ft of either end of it) */
static float lane_(const float*a,const float*b,const float*p,const float*q,float more){ float vx=b[0]-a[0],vy=b[1]-a[1],L=vx*vx+vy*vy,d=__builtin_sqrtf(L),n[2]={25,25},s=0; int j,i,k;
  if(d<7)return LANE[5]+LANE[11]; for(j=5;j<10;j++){ float px=p[j*2],py=p[j*2+1],mx=q[j*2]-px,my=q[j*2+1]-py,rx=px-a[0],ry=py-a[1],wx=mx-vx,wy=my-vy,w=wx*wx+wy*wy,f=w>.01f?-(rx*wx+ry*wy)/w:.5f,lo=3/d,c; f=f<lo?lo:f>1-lo?1-lo:f; rx+=f*wx; ry+=f*wy; c=rx*rx+ry*ry; k=f>.5f; if(c<n[k])n[k]=c; }
  for(k=0;k<2;k++){ float m=__builtin_sqrtf(n[k]); const float*l=LANE+k*6; i=(int)m; m=i>4?l[5]:l[i]+(m-i)*(l[i+1]-l[i]); s+=m>0?more*m:m; } return s; }
static float long_(const float*w,int len){ return w[len<13?len-1:12]+STAY*(len-1)-(len>12?HELD*(len-12):0); }
static float says(const float*h,int t,int j){ return BW*h[t*20+j*2]; }
/* T frames, h (T,10,2), x (T,10,2); first: the frame the net begins at (all before are known), s0 who has it before that (-1 nobody); end: who has it at the end (-1: anybody); ast: who it comes to him from (-1: anybody); lo,hi: thrown in by s0, caught between these two frames by another (hi -1: no throw-in) */
#define X_(t,j) (x+((first+(t)>0?first+(t):0)*20+((j)>4?s0:(j))*2))
#define AT_(t) (x+(first+(t)>0?first+(t):0)*20)
#define FROM_(t,i,j,u) ((j)<5?hi<0||(u)>=0:hi>=0&&(t)>=lo&&(t)<=hi&&(i)!=s0&&(u)>=0)
/* he comes to have it at t: off whom, best of all */
static float got(const float*x,int first,int s0,int ast,int lo,int hi,int t,int i,int*bj,int*bt){
  const float big=1e9f; float b=-big; int j,k; *bj=-1; *bt=-1;
  for(k=0;k<BK;k++){ int u=t-1-k; if(u<-1)break; for(j=0;j<6;j++){ float e,d0,d1,c; if((j==i&&(k<1||ast>=0))||!FROM_(t,i,j,u))continue;
    if(u<0){ if(s0<0){ if(j)continue; e=bC[t]-1.6f-(t>2?(t-2)*.5f:0)-(ast>=0?12:0); if(e>b){b=e;*bj=-1;*bt=-1;} continue; } if(j!=s0)continue; e=0; } else e=bE[u][j];
    if(e<-1e8f)continue; d0=X_(u,j)[0]-X_(t,i)[0]; d1=X_(u,j)[1]-X_(t,i)[1]; c=__builtin_sqrtf(d0*d0+d1*d1); c=j==i?GIVE+SELF+.3f*k+1.f:GIVE+inAir(k,c)+far_(c)+(ast>=0&&ast!=(j>4?s0:j)?25:0); e+=bC[t]-bC[u+1]-c; if(e>b&&j!=i)e-=lane_(X_(u,j),X_(t,i),AT_(u),AT_(t),1); if(e>b){b=e;*bj=j;*bt=u;} } }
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
/* THE GAME SAYS WHO HAS IT, one after another (`man`, K of them: the first as it begins, the last as it ends), and about when each of them gets it (`when`, frames): only when he lets it go and the
   next one has it is left, by the same word of the net's and the same costs, and by how far off that is from when the game has it. shot: it ends in one (or he still has it then, for whatever takes it from him). out as above; nothing (0) if it can't be: too many of them for the time there is */
#define TK 24
C_ float SAYS=.02f,SAYS_=6.f;
/* (and so much more for a touch of one frame, two, three between two passes, and for each frame a pass hangs in the air past what it takes: with the order of them given, the net is not sure who has it, and nobody having it comes cheap; and PAST times as much for a man of theirs by the way of it and FARS times for how far it goes: who it goes to is settled, so he waits for the moment to throw it there, a second sooner or later than the game has it) */
#ifndef BRIEF_
#define BRIEF_ {5.f,3.5f,1.5f}
#define HANGS .8f
#endif
C_ float BRIEF[3]=BRIEF_,PAST=5.f,FARS=3.f;
static float hangs(int k,float d){ float m=.98f*__builtin_sqrtf(d+.01f)-LATE,e; if(m<0)m=0; e=(float)k-m-1; return e>0?HANGS*e:0; }
static float tC[TK][256],tL[TK][256]; static short tA[TK][256],tU[TK][256];
static float off_(float d){ if(d<0)d=-d; return d<SAYS_?SAYS*d*d:SAYS*SAYS_*(2*d-SAYS_); }
static int told(int T,const float*h,const float*x,int first,int K,const int*man,const float*when,int shot,int lo,int hi,int*out){
  int t,k,f,a,j,n=T-first,u; const float big=1e9f; float sum=0; const float*l=LAST; if(n<=0||K<1||K>TK)return 0; if(n>255)return 0; lo-=first; hi-=first; if(lo<1||hi<lo||hi>n-2||K<2)hi=-1;
  bC[0]=0; for(j=0;j<5;j++)bH[0][j]=0;
  for(t=0;t<n;t++){ float q=0; for(j=0;j<5;j++){ q+=(h[(first+t)*20+j*2]+1)*.5f; bH[t+1][j]=bH[t][j]+says(h,first+t,j); } q=1-2*q; if(q<-1)q=-1; if(q>1)q=1; q+=AB; sum+=BW*q; bC[t+1]=sum; }
  { const float*p=x+(T-1)*20+man[K-1]*2; float rx=p[0]-5.25f,ry=p[1]-25.f; if(rx*rx+ry*ry>22*22)l=LAST3; }
  for(k=0;k<K;k++){ const int i=man[k],last=k==K-1; 
    for(t=0;t<n;t++){ float b=-big; int bu=-1;
      if(k==0){ tC[0][t]=t?-big:0; tU[0][t]=-1; continue; }
      if(!(hi>=0&&k==1&&(t<lo||t>hi)))for(f=0;f<BK;f++){ const float*p,*q; float e,d0,d1,c; u=t-1-f; if(u<0)break; e=tL[k-1][u]; if(e<-1e8f)continue; p=x+(first+u)*20+man[k-1]*2; q=x+(first+t)*20+i*2; d0=p[0]-q[0]; d1=p[1]-q[1]; c=__builtin_sqrtf(d0*d0+d1*d1);
        e+=bC[t]-bC[u+1]-inAir(f,c)-hangs(f,c)-FARS*far_(c); if(e>b)e-=lane_(p,q,x+(first+u)*20,x+(first+t)*20,PAST); if(e>b){b=e;bu=u;} }
      tC[k][t]=b>-1e8f?b-off_((float)(first+t)-when[k]):-big; tU[k][t]=(short)bu; }
    for(t=last?n-1:0;t<n;t++){ float b=-big; int at=-1; for(a=t;a>=0;a--){ float e=tC[k][a]; if(e<-1e8f)continue; e+=bH[t+1][i]-bH[a][i]-(k==0||(last&&!shot)?STAY*(t-a+1):long_(last?l:MID,t-a+1)+(!last&&t-a<3?BRIEF[t-a]:0)); if(e>b){b=e;at=a;} } tL[k][t]=b; tA[k][t]=(short)at; } }
  if(tL[K-1][n-1]<-1e8f)return 0;
  for(t=0;t<n;t++)out[first+t]=-1;
  for(k=K-1,t=n-1;k>=0;k--){ a=tA[k][t]; for(u=a;u<=t;u++)out[first+u]=man[k]; t=tU[k][a]; }
  return 1; }
#undef AT_
#undef FROM_
#undef X_
