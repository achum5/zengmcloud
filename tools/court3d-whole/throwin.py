# throwin.py CKPT.. : after a basket, on from the NBA's own: from where he throws it in (ft behind the line), how long after he has it, and whether he does
import sys; A_=sys.argv[1:]; sys.argv=['x','a','b','1']
from adv import *
torch.set_num_threads(1); D=Data('./all_t.npz',val=0); z=D.Z; rng=np.random.default_rng(3); k=z['kind']; I=rng.permutation(np.nonzero((k<6)&(z['how']==1)&(D.got>=0)&(z['e']-D.got>50)&(z['e']-D.got<200))[0])[:144]
Q=[D.one(i,int(D.got[i])+2,rng,drop=False,flip=False,rule=True) for i in I]
for q in Q: q['tid'][:]=30
od=np.argsort([len(q['x']) for q in Q]); B=[od[a:a+48] for a in range(0,len(od),48)]; O={'NBA':[]}
def look(x,h,un,o):
    for j in range(len(x)):
        f=int(np.nonzero(un[j])[0][0])-1; H=h[j,:,:,0]>0; w=np.where(H.any(1),H.argmax(1),-1); m=w[f] if w[f]>=0 else -9; t=f
        if m<0: o.append((np.nan,np.nan,-1)); continue
        nx=[t for t in range(f+1,len(w)) if w[t]>=0 and w[t]!=m]
        if not nx: o.append((np.nan,np.nan,0)); continue
        l=max(t for t in range(f,nx[0]) if w[t]==m); o.append((x[j,l,m,0]-94,(l-f)*.2,1))
for c in A_:
    C=torch.load(c); net=WM(**{q:C[q] for q in('d','h','L','mlp')}); net.load_state_dict(grow(C['ema'],net)); net.eval(); O[c]=[]
    for w in B:
        b=collate([Q[i] for i in w]); un=(~b['known']&~b['pad']).numpy(); x,h=play(net,b,4); look(x.numpy(),h.numpy(),un,O[c])
        if c==A_[0]: look(b['x'].numpy(),b['ball'].numpy(),un,O['NBA'])
for c,o in O.items(): o=np.array(o); g=o[o[:,2]==1]; print(f'{c:10s} begins with nobody having it {np.mean(o[:,2]<0):.2f} keeps it {np.mean(o[:,2]==0):.2f} | behind the line by, ft: 10% {np.quantile(g[:,0],.1):.1f} 25% {np.quantile(g[:,0],.25):.1f} half {np.median(g[:,0]):.1f} 75% {np.quantile(g[:,0],.75):.1f} | 9 ft short or more {np.mean(g[:,0]<-7):.2f} | after {np.median(g[:,1]):.1f} s (10% {np.quantile(g[:,1],.1):.1f}, 90% {np.quantile(g[:,1],.9):.1f})')
