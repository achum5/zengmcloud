# passes.py CKPT N ./ball.so [SEED] : the passes of whole plays, as laid, against those of the NBA's own plays from the same starts: how far they go, how near a defender is to the way
#   of them, how long in the air, how long a man has it in between. TEST=0: the games touches.py fits on, 1: the others. 15 s.
import sys,os; A_=sys.argv[1:]; sys.argv=['x','a','b','1']; os.environ['BALL']=A_[2]; import ctypes,time,sums
from adv import *; from gen2 import load
torch.set_num_threads(int(os.environ.get('TH','4')))
rng=np.random.default_rng(5); D=Data(S+'/all.npz',val=0); z=D.Z; k=z['kind']
T=np.nonzero((k<4)&(z['e']-z['a']>35)&(z['e']-z['a']<240)&(z['test']==bool(int(os.environ.get('TEST','1')))))[0]; T=rng.permutation(T)[:int(A_[1])]
Q=[D.one(i,min(int(D.got[i] if D.got[i]>=0 else z['a'][i])+2,int(z['e'][i])-25),rng,drop=False,flip=False,rule=True) for i in T]
for q in Q: q['tid'][:]=30
net=load(A_[0],'ema')
def segs(h):
    d=np.r_[0,np.nonzero(np.diff(h))[0]+1,len(h)]; return [(h[a],a,b) for a,b in zip(d[:-1],d[1:]) if h[a]>=0]
def rows(x,h,b):
    kn=(b['known']|b['pad']).numpy().sum(1); P=[]; H=[]; fr=0
    for j in range(len(h)):
        a0=max(kn[j]-1,0); q=h[j,a0:,:5]; X=x[j,a0:]; g=np.where(q.max(1)>0,q.argmax(1),-1); s=segs(g); fr+=len(g)
        for n,((m,a,e),(m2,a2,e2)) in enumerate(zip(s,s[1:])):
            u=e-1; t=a2; A=X[u,m]; B=X[t,m2]; d=np.hypot(*(B-A)); f=np.linspace(0,1,21)[:,None,None]; L=A+(B-A)*f[:,0]; De=X[u,5:][None]*(1-f)+X[t,5:][None]*f; c=np.hypot(*(De-L[:,None]).transpose(2,0,1)); al=f[:,0,0]*d; ok=(al>3)&(al<d-3); c[~ok]=99; w=c.min(0); k=f[:,0,0][c.argmin(0)]>.5; near,n1,n2=w.min(),w[~k].min(initial=99),w[k].min(initial=99)      # (on the thrower's half, on the catcher's)
            front=max(A[0],B[0])<47; P.append((d,near,front,t-u,n==len(s)-2,m==m2,n1,n2))
        for n,(m,a,e) in enumerate(s[1:-1]): H.append((e-a,X[a:e,m,0].max()<47))
    return P,H,fr
def show(nm,P,H,fr):
    P=np.array(P,float); H=np.array(H,float); q=P[(P[:,2]>0)&(P[:,5]==0)]; d=q[:,0]; f=np.histogram(d,[0,6,12,18,24,30,36,90])[0]/len(q)
    w=q[d>=6]; lan=[(w[:,1]<c).mean() for c in(1,2,3,4)]
    print(f'{nm:5s} front passes/min {300*len(q)/fr:.2f} share by ft 0,6,12,18,24,30,36:',(100*f).round(1),'| near <1,2,3,4 ft:',(100*np.array(lan)).round(1),'on his half',*[(100*np.array([(w[:,q]<c).mean() for c in(1,2,3,4)])).round(1) for q in(6,7)],'by len <3:',[round(100*(w[(w[:,0]>=a)&(w[:,0]<b)][:,1]<3).mean(),1) for a,b in((6,15),(15,22),(22,30),(30,60))],'| touch mean s %.2f front %.2f <1s %.2f'%(H[:,0].mean()*.2,H[H[:,1]>0][:,0].mean()*.2,(H[:,0]<5).mean()),'| air s by len',[round(float(w[(w[:,0]>=a)&(w[:,0]<b)][:,3].mean()*.2),2) for a,b in((6,15),(15,22),(22,30),(30,60))],flush=True)
if __name__=='__main__':
    gen=torch.Generator().manual_seed(int(A_[3]) if len(A_)>3 else 1); o=np.argsort([len(q['x']) for q in Q]); O=[[],[],0];N=[[],[],0]; t0=time.time()
    for b0 in range(0,len(o),64):
        b=collate([Q[i] for i in o[b0:b0+64]])
        with torch.no_grad(): x,h=play(net,b,4,gen)
        for W,xx,hh in((O,x,h),(N,b['x'],b['ball'])):
            p,q,f=rows(xx.numpy(),hh[...,0].numpy(),b); W[0]+=p; W[1]+=q; W[2]+=f
    show('ours',*O); show('NBA',*N); print(time.time()-t0,'s',len(Q))
