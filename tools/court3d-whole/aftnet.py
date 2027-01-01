# aftnet.py CKPT.. : the same by the net alone, on from the NBA's own shots: how fast the shooter, his guard, his mates and the others go so long after it leaves his hand
import sys,os; A_=sys.argv[1:]; sys.argv=['x','a','b','1']
from adv import *
torch.set_num_threads(1); D=Data(S+'/all_t.npz',val=0) if 'S' in globals() else Data('./all_t.npz',val=0); z=D.Z; rng=np.random.default_rng(3); k=z['kind']; L=z['e']-z['a']; I=np.nonzero((k==6)&(L>=12))[0]; I=rng.permutation(I)[:480]
Q=[D.one(i,int(z['a'][i]),rng,drop=False,flip=False,rule=True) for i in I]; 
for q in Q: q['tid'][:]=30
od=np.argsort([len(q['x']) for q in Q]); B=[od[a:a+48] for a in range(0,len(od),48)]
def prof(x,un,A,out):
    M=x.shape[1]
    for j in range(len(x)):
        f=int(np.nonzero(un[j])[0][0]); X=x[j]; sh=int(A[j,:5,2].argmax()); v=np.hypot(*((X[1:]-X[:-1])/.2).transpose(2,0,1)); d=np.hypot(*(X[f-1,sh]-[5.25,25])); b=int(np.digitize(d,[7,21])); g=5+int(np.argmin(np.hypot(*(X[f-1,5:]-X[f-1,sh]).T))); m=[q for q in range(5) if q!=sh]; r=[q for q in range(5,10) if q!=g]
        out.append((b,[[v[f-2+t][sh],v[f-2+t][g],v[f-2+t][m].mean(),v[f-2+t][r].mean()] if 0<=f-2+t<M-1 else [np.nan]*4 for t in range(-1,8)]))
S_={'NBA':[]}
for c in A_:
    C=torch.load(c); net=WM(**{k:C[k] for k in('d','h','L','mlp')}); net.load_state_dict(grow(C['ema'],net)); net.eval(); S_[c]=[]
    for w in B:
        b=collate([Q[i] for i in w]); un=(~b['known']&~b['pad']).numpy(); x,h=play(net,b,4); prof(x.numpy(),un,b['A'].numpy(),S_[c])
        if c==A_[0]: prof(b['x'].numpy(),un,b['A'].numpy(),S_['NBA'])
for b,n in enumerate(('rim','mid','three')):
    for j,w in enumerate(('shooter','his guard','mates','others')):
        for c,o in S_.items(): q=np.array([r[1] for r in o if r[0]==b]); print(f'{n:5s} {w:9s} {c:10s} {len(q):4d}',' '.join(f'{x:5.1f}' for x in np.nanmean(q[:,:,j],0)))
print('  s after (middle of each .2 s): the one before it leaves his hand, then on')
