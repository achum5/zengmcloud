# atboard.py NAME=GLOB.. : who is how near the man with the rebound as he gets it and after: the NBA's and ours
import sys,glob,numpy as np; A_=sys.argv[1:]; sys.argv=['x']
import tellfull as T
TT=(0,5,10,20,30)
def add(Q,src,how,X,h,off,a,e,g,sh=None,had=None):
    if how!='board' or h[a]<0 or not off[h[a]] or a+31>=min(len(X),e): return
    r=h[a]; m=[q for q in np.nonzero(off)[0] if q!=r]; d=np.nonzero(~off)[0]; rim=np.array([88.75,25]); o=[]
    for t in TT: H=h[a+t] if h[a+t]>=0 and off[h[a+t]] else r; c=X[a+t][H]; mm=[q for q in np.nonzero(off)[0] if q!=H]; o.append(np.r_[np.sort(np.hypot(*(X[a+t][mm]-c).T)),np.sort(np.hypot(*(X[a+t][d]-c).T)),np.hypot(*(c-rim)),np.hypot(*(X[a+t][H]-X[a+t-1][H]))*10])
    Q.append(('board',o))
T.add=add; T.init(); S={'NBA':sum([T.nba(i) for i in range(21)],[])}
for g in A_: S[g.split('=')[0]]=sum([T.game(f) for f in sorted(glob.glob(g.split('=')[1]))],[])
for j,t in enumerate(TT):
    for k,Q in S.items(): o=np.array([q[1][j] for q in Q]); print(f'{t/10:3.1f}s {k:6s} {len(Q):4d} mates',' '.join(f'{v:5.1f}' for v in o[:,:4].mean(0)),' opponents',' '.join(f'{v:5.1f}' for v in o[:,4:9].mean(0)),f' from the rim {o[:,9].mean():5.1f} his speed {o[:,10].mean():4.1f}')
