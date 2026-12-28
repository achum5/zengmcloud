# Every shot of a tracked game, all ten men from a second before it leaves the
# hand to 3 s after, from the rim, the end line behind it.
# Usage: shots.py GAME.npz OUTDIR (GAME.npz: ../court3d-tape/scan/real2npz.py)
import sys,os,json,warnings; warnings.filterwarnings('ignore'); sys.path.insert(0,os.path.join(os.path.dirname(os.path.abspath(__file__)),'../court3d-tape/nba'))
import numpy as np, frames, measures as M
from scipy.optimize import linear_sum_assignment as LSA
f=sys.argv[1]; Z=np.load(f,allow_pickle=True); F={k:Z[k] for k in ('t','seg','ball','xy','team','pid')}; gc=Z['gc']; gid=str(Z['gid']); names=json.loads(str(Z['names']))
F['hold']=frames._holder(F); n=len(F['hold']); off=np.zeros(n,np.int64); last=0
for i,h in enumerate(F['hold']):
    if h>=0: last=F['team'][i,h]
    off[i]=last
F['off']=F['team']==off[:,None]; F['hoop']=frames._attacked(F,off,np.nanmean(np.where(F['off'],F['xy'][...,0],np.nan),1))
v,a=M.kinematics(F); X=F['xy']; B=F['ball']; seg=F['seg']; hold=F['hold']; T=F['team']; N=41; B0=10
out=[]
for i in range(12,n-12):
    if hold[i]>=0 or hold[i-1]<0 or i<13 or seg[i-B0-2]!=seg[i+11]: continue
    if not np.isfinite(v[i-B0:i+1]).all(): continue
    if not (gc[i-3]-gc[i]>.15): continue   # clock running: no free throws
    rim=F['hoop'][i-1] if F['hoop'].ndim==2 else None; H=np.array([5.25 if rim[0]<47 else 88.75,25.]); s=1 if H[0]<47 else -1
    sh=int(hold[i-1]); ot=T[i-1,sh]
    A=None
    for k in range(1,26):
        if i+k>=n or seg[i+k]!=seg[i] or hold[i+k]>=0: break
        if abs(B[i+k,2]-10)<1.6 and np.hypot(*(B[i+k,:2]-H))<2.2: A=k; break
    if A is None: continue
    far=np.hypot(*(X[i,sh]-H))
    if far>38: continue
    made=False
    for k in range(A,min(A+9,n-i-1)):
        if seg[i+k]!=seg[i]: break
        if np.hypot(*(B[i+k,:2]-H))<1.5 and 4<B[i+k,2]<8.7: made=True; break
    # who had it last, frame by frame before it goes (slot, -1 in the air), this second
    hb=np.array([hold[i-B0+q] for q in range(B0)])
    had=None; ours=False; hw=-1
    for k in range(A+1,60):
        if i+k>=n or seg[i+k]!=seg[i]: break
        if hold[i+k]>=0: had=k; ours=bool(T[i+k,hold[i+k]]==ot); hw=int(hold[i+k]); break
    m=1
    while m<N-B0 and i+m<n and seg[i+m]==seg[i]: m+=1
    m+=B0
    W=np.full((N,10,2),np.nan); W[:m]=X[i-B0:i-B0+m]; VV=np.full((N,10,2),np.nan); VV[:m]=v[i-B0:i-B0+m]
    fl=np.array([s,1.]); W=(W-H)*fl; VV=VV*fl
    O=[j for j in range(10) if T[i,j]==ot]; D=[j for j in range(10) if T[i,j]!=ot]
    c=np.array([[np.hypot(*(X[i,o]-X[i,d])) for d in D] for o in O]); r,q=LSA(c); mt=np.zeros(10,int)
    for x,y in zip(r,q): mt[O[x]]=D[y]; mt[D[y]]=O[x]
    out.append((W,VV,np.array([T[i,j]==ot for j in range(10)]),mt,sh,A,-1 if had is None else had,ours,made,far,F['pid'][i],hb,hw))
if out:
    np.savez_compressed(sys.argv[2]+'/'+gid+'.npz',**{k:np.array([o[q] for o in out]) for q,k in enumerate(('W','V','mate','mt','sh','A','had','ours','made','far','pid','hb','hw'))})
print(gid,len(out),'shots made %.2f far %.1f A %.2f had %.2f'%tuple(np.mean([[o[8],o[9],o[5],o[6]] for o in out],0)))
