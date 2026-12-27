# whole.py in|out : picks -> LP_IN ; LP_OUT -> whole.json (name, kind, fps, marks, pace, at, rows [28 numbers + turn])
import sys,json,pickle,numpy as np
from scipy.ndimage import gaussian_filter1d as G
sys.path.insert(0,'/mnt/project-files/threads/more-finishes/film'); D='/tmp/w/bk/'; FACE=('dl2W16',)
F='/mnt/project-files/threads/more-finishes/film/'
JO="lsho rsho lelb relb lwri rwri lhip rhip lkne rkne lank rank ltoe rtoe lheel rheel neck head lhand rhand nose".split(); I={n:i for i,n in enumerate(JO)}
MIR=[I[('r'+n[1:]) if n[0]=='l' else ('l'+n[1:]) if n[0]=='r' and n!='r' else n] if n not in('neck','head','nose') else I[n] for n in JO]
def joints(X):
    g=lambda n:X[:,I[n]]; hip=(g("lhip")+g("rhip"))/2; sh=(g("lsho")+g("rsho"))/2
    P=np.stack([g("lhip"),g("rhip"),g("lkne"),g("rkne"),g("lank"),g("rank"),g("ltoe"),g("rtoe"),hip+.2*(sh-hip),hip+.75*(sh-hip),g("head"),g("lsho"),g("rsho"),g("lelb"),g("relb"),g("lwri"),g("rwri"),g("lhand"),g("rhand")],1)
    return np.stack([P[...,0],P[...,2],-P[...,1]],-1)
R={r['name']:r for r in pickle.load(open(F+'fits.pkl','rb'))}; RE=json.load(open(F+'remark.json')); K=json.load(open(D+'picks.json'))
def man(n):
    kind,hand,a,*pace=K[n]; r=R[n]; X=r['X'].astype(float).copy(); m={**r['m'],**RE.get(n,{})}
    if pace: h=X[:,[6,7],:2].mean(1); o=m['off']; v=np.linalg.norm(h[o]-h[max(0,o-8)])*30/min(8,o); X[...,:2]-=((h-h[o])*(1-pace[0]/v))[:,None]
    if hand=='l': X=X[:,MIR]*[1,-1,1]
    # (read tipped over backwards, as a camera looking up at the rim has a man: never further back than BACK as he lets it go)
    i=m['rel']; u=((X[i-1:i+2,0]+X[i-1:i+2,1])/2-(X[i-1:i+2,6]+X[i-1:i+2,7])/2).mean(0); d=(X[i,6]-X[i,7]); f=np.array([d[1],-d[0]])/np.hypot(d[0],d[1]); be=np.degrees(np.arctan2(u[:2]@f,u[2]))
    if kind=='finish' and be<-9:
        g=np.radians(-9-be); c,sn=np.cos(g),np.sin(g); h=(X[:,[6]]+X[:,[7]])/2; v=X-h; al=v[...,:2]@f; up=v[...,2].copy(); X[...,2]=h[...,2]+up*c-al*sn; X[...,:2]+=((al*c+up*sn)-al)[...,None]*f; print(n,'back',be.round(),'stood up',np.degrees(g).round())
    X=G(X[a:],.7,axis=0,mode='nearest'); return X,{k:v-a for k,v in m.items()}
if sys.argv[1]=='in':
    o=[np.array([len(K)],np.float32)]
    for n in K: J=joints(man(n)[0]).astype(np.float32); o+=[np.array([len(J)],np.float32),J.ravel()]
    np.concatenate(o).tofile(D+'lp.in')
else:
    d=np.fromfile(D+'lp.out',np.float32); p=1; A=[]
    for n in K:
        T=int(d[p]); q=d[p+1:p+1+T*31].reshape(T,31).astype(float); p+=1+T*31; X,m=man(n); A.append((n,X,m,q))
    def necks(X):
        X=G(X,1.5,axis=0,mode='nearest'); d=X[:,0]-X[:,1]; f=np.stack([d[:,1],-d[:,0]],1); f/=np.linalg.norm(f,axis=1)[:,None]; l=np.stack([-f[:,1],f[:,0]],1); n=X[:,17]-X[:,16]; u=(X[:,0]+X[:,1])/2-(X[:,6]+X[:,7])/2
        Dg=lambda q,w:np.degrees(np.arctan2((q[:,:2]*w).sum(1),q[:,2])); return np.stack([Dg(n,f),Dg(n,l),Dg(u,f),Dg(u,l)],1)
    N=[necks(X) for _,X,_,_ in A]; Z=np.concatenate(N); k=(np.abs(Z[:,2])<60)&(np.abs(Z[:,0])<70); po=np.polyfit(np.clip(Z[k,2],-15,50),Z[k,0],2); b=np.median(Z[k,1]-Z[k,3]); out=[]
    for (n,X,m,q),z in zip(A,N):
        v=np.stack([z[:,0]-np.polyval(po,np.clip(z[:,2],-15,50)),z[:,1]-z[:,3]-b],1)*.85; v=24*np.tanh(v/24)
        leg=np.median(np.linalg.norm(X[:,8]-X[:,6],axis=1)+np.linalg.norm(X[:,10]-X[:,8],axis=1)); h=X[:,[6,7],:2].mean(1); h=np.c_[h[:,0],-h[:,1]]; o=m['off']; a=max(0,o-8); w=h[o]-h[a]; pace=np.linalg.norm(w)*30/max(1,o-a)*3.05/leg
        fa=q[:,29:31]; way=w/np.linalg.norm(w) if pace>8 else fa[o]; t=np.unwrap(np.arctan2(way[0]*fa[:,1]-way[1]*fa[:,0],way@fa.T)); t-=2*np.pi*np.round(t[o]/2/np.pi)
        rows=np.c_[G(np.c_[q[:,:26],v],.7,axis=0,mode='nearest'),G(t,1.2,mode='nearest')]
        g=lambda k:m.get(k); ank=X[:,[10,11],2]; print(f"{n:8s} T{len(X):3d} {m} pace {pace:4.1f} misfit {q[:,26].mean():.2f}/{q[:,26].max():.2f} lean {q[o,1]:.0f}>{q[m['rel'],1]:.0f} tilt {q[m['rel'],3]:.0f} turn {np.degrees(t[[0,o,m['rel'],min(m['land'],len(t)-1)]]).round()} knees off {q[o,5]:.0f}/{q[o,7]:.0f} hips {q[o,4]:.0f}/{q[o,6]:.0f}")
        mk=dict(off=m['off'],release=m['rel'],land=m['land']); 
        if 'free' in m: mk['free']=m['free']
        ak=X[max(0,o-3):o][:,[10,11],2].mean(0); feet='two' if abs(ak[0]-ak[1])<.35 else ('left' if ak[0]<ak[1] else 'right')
        if n in FACE: t=t-t[o]
        print('   ',feet); out.append(dict(name=n.replace('dl1W','c').replace('dl2W','d'),kind=K[n][0],whole=True,feet=feet,fps=29.97,marks=mk,pace=round(pace,1),at=list(range(len(X))),rows=rows.round(4).tolist()))
    json.dump(out,open(D+'whole.json','w'))
