# AN ARENA'S ECHO FROM ITS SHAPE: sound rays let go on the floor of a building, bounced off its floor, seats, glass and roof, and what comes back to the broadcast's microphones by the floor counted, a band at a time.
# python arena.py kind -> ir_kind.npz (energy by band and millisecond, each ear; the first knocks one by one)
import numpy as np,sys,time
BANDS=[125,250,500,1000,2000,4000,8000]
FT=.3048; C=343.
AIR=np.array([.0001,.0003,.0006,.0010,.0019,.0058,.0200])*2 # (energy a metre, 20 C 45%)
M=dict( # absorbed, by band; and how much of the rest is scattered
 wood=([.15,.11,.10,.07,.06,.07,.08],.1), fans=([.40,.57,.74,.84,.86,.82,.78],.75), steps=([.25,.35,.5,.6,.65,.6,.6],.6),
 glass=([.25,.12,.07,.05,.04,.04,.04],.15), block=([.10,.08,.08,.09,.11,.12,.13],.3), deck=([.35,.48,.60,.68,.62,.55,.50],.6), steel=([.20,.14,.10,.09,.08,.08,.08],.55), open=([.30,.4,.5,.55,.6,.6,.65],.5), flat=([.22,.16,.12,.10,.09,.09,.10],.4))
def build(kind):
    # rings from the floor out: (how far out from the court's edge, how high) -> next, of what; roof height; the scoreboard over the middle
    if kind=="arena": sec=[(0,0),(14,0),(20,4),(92,38),(92,54),(82,54),(168,104),(168,122)]; mat=["wood","block","fans","glass","open","fans","block"]; roof=(122,"deck"); board=(17,14,30,58)
    if kind=="barn": sec=[(0,0),(10,0),(12,4),(70,34),(70,42),(60,42),(118,80),(118,92)]; mat=["wood","block","fans","block","block","fans","block"]; roof=(92,"steel"); board=(6,6,34,46)
    if kind=="gym": sec=[(0,0),(8,0),(9,2),(46,22),(46,44)]; mat=["wood","block","fans","block"]; roof=(44,"flat"); board=None
    Q=[] # each a polygon's plane (p,u,v,|u|,|v| ranges) -> convex quads as p0,e1,e2 trapezoids
    cx,cy=47.,25.
    def ring(d): # a rectangle round the court with cut corners
        c=max(3,d*.55); x0,x1,y0,y1=-d-4,94+d+4,-d-3,50+d+3; return np.array([(x0+c,y0),(x1-c,y0),(x1,y0+c),(x1,y1-c),(x1-c,y1),(x0+c,y1),(x0,y1-c),(x0,y0+c)])
    for (a,b,m) in zip(sec[:-1],sec[1:],mat):
        A,B=ring(a[0]),ring(b[0])
        for k in range(8):
            j=(k+1)%8; P=[(*A[k],a[1]),(*A[j],a[1]),(*B[j],b[1]),(*B[k],b[1])]; Q.append((P,m))
    A=ring(0); Q.append(([(*p,0) for p in A],"wood")); B=ring(sec[-1][0]); Q.append(([(*p,roof[0]) for p in B],roof[1]))
    if board:
        w,h,z0,z1=board; c=[(cx-w,cy-h),(cx+w,cy-h),(cx+w,cy+h),(cx-w,cy+h)]
        for k in range(4): Q.append(([(*c[k],z0),(*c[(k+1)%4],z0),(*c[(k+1)%4],z1),(*c[k],z1)],"glass"))
        Q.append(([(*p,z0) for p in c],"glass"))
    return Q
def tris(Q):
    T=[];m=[]
    for P,k in Q:
        P=np.array(P,float)*FT
        for i in range(1,len(P)-1):
            if np.linalg.norm(np.cross(P[i]-P[0],P[i+1]-P[0]))>1e-6: T.append((P[0],P[i]-P[0],P[i+1]-P[0])); m.append(k)
    return np.array(T,np.float32),m
def hit(o,d,T):
    # nearest triangle along each ray
    best=np.full(len(o),1e9,np.float32); which=np.full(len(o),-1,np.int32)
    for k,(p,e1,e2) in enumerate(T):
        h=np.cross(d,e2); a=h@e1; ok=np.abs(a)>1e-7; f=np.where(ok,1/np.where(ok,a,1),0); s=o-p; u=f*(s*h).sum(1); q=np.cross(s,e1); v=f*(d*q).sum(1); t=f*(q@e2)
        g=ok&(u>=-1e-5)&(v>=-1e-5)&(u+v<=1.00001)&(t>1e-3)&(t<best); best[g]=t[g]; which[g]=k
    return best,which
def sim(kind,src,ears,n=24000,secs=2.6,seed=1,ms=1.0):
    r=np.random.default_rng(seed); T,mat=tris(build(kind)); N=np.cross(T[:,1],T[:,2]); N/=np.linalg.norm(N,axis=1)[:,None]
    ab=np.array([M[m][0] for m in mat],np.float32); sc=np.array([M[m][1] for m in mat],np.float32); nb=int(secs*1000/ms); H=np.zeros((len(ears),7,nb))
    src=np.array(src,np.float32)*FT; E=[np.array(e[0],np.float32)*FT for e in ears]; F=[np.array(e[1],np.float32)/np.linalg.norm(e[1]) for e in ears]
    w0=r.integers(0,len(src),n); o=src[w0].astype(np.float32); z=r.uniform(-1,1,n); p=r.uniform(0,2*np.pi,n); s=np.sqrt(1-z*z); d=np.stack([s*np.cos(p),s*np.sin(p),z],1).astype(np.float32)
    e=np.full((n,7),1/n,np.float32); L=np.zeros(n,np.float32); alive=np.ones(n,bool)
    d0=[np.linalg.norm(src-x,axis=1) for x in E]; D0=np.stack([q[w0] for q in d0]).astype(np.float32) # (counted from when the sound itself gets there)
    direct=[float((1/(4*np.pi*q**2)).mean()) for q in d0]
    for b in range(200):
        t,w=hit(o,d,T); g=w>=0; 
        if not g.all(): o,d,e,L,t,w=o[g],d[g],e[g],L[g],t[g],w[g]; D0=D0[:,g]
        if not len(o): break
        x=o+d*t[:,None]; L=L+t; nrm=N[w].astype(np.float32); nrm*=-np.sign((nrm*d).sum(1))[:,None]; e=e*(1-ab[w])*np.exp(-AIR*t[:,None]).astype(np.float32); x=x+nrm*2e-3
        # what of it scatters straight to each ear
        for k,(m,f) in enumerate(zip(E,F)):
            v=m-x; dist=np.linalg.norm(v,axis=1); v/=dist[:,None]; c=(nrm*v).sum(1); q=c>0
            q[q]&=hit(x[q],v[q],T)[0]>dist[q]*.999
            pat=(.5+.5*(-(v@f)))**1 # (a cardioid)
            ee=e*(sc[w]*np.maximum(0,c)/np.pi*pat/dist**2)[:,None]*np.exp(-AIR*dist[:,None]); i=((L+dist-D0[k])/C*1000/ms).astype(int); q&=i<nb
            i=np.maximum(i,0)
            for j in range(7): H[k,j]+=np.bincount(i[q],ee[q,j],nb)
            # (and the mirror's part: near enough at it, as a ball of 2 m)
        # on: mirrored, or anywhere
        ref=d-2*(d*nrm).sum(1)[:,None]*nrm; dif=r.normal(size=d.shape).astype(np.float32); dif/=np.linalg.norm(dif,axis=1)[:,None]; dif=dif+nrm; dif/=np.linalg.norm(dif,axis=1)[:,None]+1e-9
        s=r.random(len(d))<sc[w]; d2=np.where(s[:,None],dif,ref).astype(np.float32)
        for k,(m,f) in enumerate(zip(E,F)):
            v=m-x; tt=(v*d2).sum(1); near=np.linalg.norm(v-d2*tt[:,None],axis=1)<1.5; q=near&(tt>0)&~s; q[q]&=hit(x[q],d2[q],T)[0]>tt[q]; pat=.5+.5*(-(d2@f)); i=((L+tt-D0[k])/C*1000/ms).astype(int); q&=i<nb
            i=np.maximum(i,0)
            for j in range(7): H[k,j]+=np.bincount(i[q],e[q,j]*pat[q]/(np.pi*1.5**2),nb)
        o,d=x,d2; k=(L/C<secs)&(e.max(1)*n>1e-7); o,d,e,L=o[k],d[k],e[k],L[k]; D0=D0[:,k]
        if not len(o): break
    return H,direct
def rt(h,ms=1.):
    s=np.cumsum(h[::-1])[::-1]; s=10*np.log10(s/s[0]+1e-15); a=np.argmax(s<-5); b=np.argmax(s<-25); return (b-a)*ms/1000*3
if __name__=="__main__":
    kind=sys.argv[1]; t=time.time()
    floor=[(6,22,4),(20,30,5),(47,25,4),(74,18,5),(88,28,4)]; pa=[(47-10,25,62),(47+10,25,62)]
    # two microphones by the scorer's table, facing the floor and out to either side
    ears=[((40,-6,7),(-.6,1,.1)),((54,-6,7),(.6,1,.1))]
    if kind!="arena": pa=[(47,25,40 if kind=="barn" else 32)]
    H,dr=sim(kind,floor,ears,int(sys.argv[2])); P,dp=sim(kind,pa,ears,int(sys.argv[2])//2,seed=2)
    np.savez(f"ir_{kind}.npz",H=H,P=P,dr=dr,dp=dp)
    print(kind,round(time.time()-t),"s","RT",[round(rt(H[:,j].sum(0)),2) for j in range(7)],"PA RT",[round(rt(P[:,j].sum(0)),2) for j in range(7)])
    print("  reverb over direct dB",[round(10*np.log10(H[:,j].sum()/sum(dr)),1) for j in range(7)]," C80 1k",round(10*np.log10(H[:,3,:80].sum()/H[:,3,80:].sum()),1))
