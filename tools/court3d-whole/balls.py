# balls.py : the plainest ball: how long a man has it, how long a pass is in the air for how far it goes (NBA, 5 frames a second)
import numpy as np,json
from wm import *
D=Data(); z=D.Z; rng=np.random.default_rng(0); H=[];C=[];K_=[];Dd=[];same=[]
for i in rng.choice(D.trip,14000,replace=False):
    a,e=int(z['a'][i]),int(z['e'][i]); ix=np.arange(e,a-1,-2)[::-1]; h=z['hold'][ix]; P=z['P'][ix]/100.; c=np.r_[0,np.nonzero(np.diff(h))[0]+1,len(h)]; seg=[(h[p],p,q) for p,q in zip(c[:-1],c[1:])]; hs=[s for s in seg if s[0]>=0]
    for q,(m,p,r) in enumerate(hs):
        if q: H.append(r-p); C.append(q==len(hs)-1)
        if q: m0,p0,r0=hs[q-1]; K_.append(p-r0); d=np.hypot(*(P[r0-1,m0]-P[p,m])); Dd.append(d); same.append(m0==m)
H,C,K_,Dd,same=map(np.array,(H,C,K_,Dd,same)); A=16; hz=[]
for a in range(1,A+1): r=(H>=a) if a<A else (H>=A); en=((H==a)&~C) if a<A else (H>=A)&~C; n=r.sum() if a<A else (H[r]-A+1).sum(); hz.append(en.sum()/n)
print('leaves it after so many frames',np.round(hz,3)); print('back to himself',same.mean().round(3))
for lo,hi in((0,4),(4,8),(8,12),(12,16),(16,20),(20,25),(25,30),(30,40),(40,60)):
    q=(Dd>=lo)&(Dd<hi)&~same; print(lo,hi,q.sum(),'frames in the air %',(np.bincount(np.minimum(K_[q],9),minlength=10)/q.sum()*100).round(0).astype(int),'mean',K_[q].mean().round(2),'med',np.median(K_[q]))
q=same; print('same',(np.bincount(np.minimum(K_[q],9),minlength=10)/q.sum()*100).round(0).astype(int))
