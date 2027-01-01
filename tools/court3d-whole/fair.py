# fair.py CKPT.. : the same question with the NBA's own trips gone the very same way (5 a second, the same smoothing) : trips of the 21 test games from half court and from where they begin; 50 is as good as it gets
import sys; A_=sys.argv[1:]; sys.argv=['x','a','b','1']
from adv import *; from gen2 import load; from feat import windows; from scipy.interpolate import CubicSpline; from sklearn.ensemble import HistGradientBoostingClassifier as H; from sklearn.metrics import roc_auc_score as auc
torch.set_num_threads(1); D=Data(); z=D.Z; rng=np.random.default_rng(3); GT=z['test'] if __import__('os').environ.get('SPLIT')!='train' else np.isin(z['g'],rng.choice(np.unique(z['g'][~z['test']]),21,replace=False)); T=[i for i in np.nonzero(GT&(z['kind']<4)&(z['e']-z['a']>35)&(z['e']-z['a']<240))[0]]; T=[T[k] for k in rng.permutation(len(T))[:1500]]
def half(i): a,e=int(z['a'][i]),int(z['e'][i]); X=z['P'][a:e+1,:,0]/100.; X=94-X if z['h'][i] else X; w=np.nonzero((X<47).all(1))[0]; return a+int(w[0]) if len(w) and e-a-w[0]>30 else None
J=[(i,half(i),0) for i in T[:900 if not __import__('os').environ.get('ALLST') else 80]]+[(i,min(int(z['a'][i])+int(__import__('os').environ.get('LATE',0)),int(z['e'][i])-25),1) for i in T[900 if not __import__('os').environ.get('ALLST') else 0:]]; J=[j for j in J if j[1] is not None]; Q=[D.one(i,c,rng,drop=False,flip=False,rule=__import__('os').environ.get('TRUE') is None) for i,c,_ in J]
for q in Q: q['tid'][:]=30
od=np.argsort([len(q['x']) for q in Q]); B=[od[k:k+48] for k in range(0,len(od),48)]; off=np.arange(10)<5
def rows(x,h,un,j):
    k=int(np.argmax(un)); a=max(k-5,int((~pad_[j]).argmax())); x=x[a:]; h=h[a:]; t=np.arange(len(x))*.2; tt=np.arange((len(x)-1)*2+1)/10; X=CubicSpline(t,x,axis=0)(tt); hh=np.where(h.max(1)>0,h.argmax(1),-1)[np.minimum(np.arange(len(tt)+1)//2,len(x)-1)][:len(tt)]
    q=(X[...,0]<47).all(1); c=int(q.argmax()) if q.any() else len(X); X,hh=X[c:],hh[c:]; return [(tau,list(f.values())) for tau,s,f in windows(X.reshape(len(X),-1),hh,off)] if len(X)>=21 else []
GIVEB=__import__('os').environ.get('GIVEB'); FROM=int(__import__('os').environ.get('FROM',0))
@torch.no_grad()
def play_from(net,b,K,g):      # as play, but begun from the NBA's own play with the noise of pass FROM on it: what the later passes alone do wrong
    ts=sched(K); x0=b['x']; B,M,A,_=x0.shape; un=(~b['known']&~b['pad'])[:,:,None,None].float(); base=free(x0,un,b); R=lambda:torch.randn(B,M,A,2,generator=g); p=innov(x0,un,b); ph=b['ball']
    for k in range(FROM,K):
        a=ts[k]; zn=((1-a)*p+a*R())*un; hn=(1-a)*ph+a*R()
        last=KB and k>=2; h0=ph; p,ph,y=net(zn,base+integ(zn),torch.where(un>0,h0 if last else hn,b['ball']),b,torch.full((B,),float(a))); p,_=pin(fuse(p,y,base,un,b),b,base,un); ph=hard(h0 if last else ph,base+integ(p),b)
        if GIVEB: ph=b['ball']      # (the NBA's own ball kept: what the men alone do)
    return base+integ(p),torch.where(un>0,ph,b['ball'])
def feats_(net):
    global pad_; o=[]; g=torch.Generator().manual_seed(1)
    for I in B:
        b=collate([Q[i] for i in I]); un=(~b['known']&~b['pad']).numpy(); pad_=b['pad'].numpy()
        with torch.no_grad(): x,h=(play_from if FROM else play)(net,b,int(__import__('os').environ.get('KP',3)),g) if net is not None else (b['x'],b['ball'])
        x,h=x.numpy().astype(float),h[...,0].numpy()
        for j,i in enumerate(I): o+=[(int(z['g'][J[i][0]]),J[i][2],tau,f) for tau,f in rows(x[j],h[j],un[j],j)]
    return np.array([r[:3] for r in o]),np.array([r[3] for r in o],np.float32)
nm=list(windows(np.random.rand(40,20),np.zeros(40,int),off,(1.,))[0][2]); M0,X0=feats_(None)
for ck in A_:
    M1,X1=feats_(load(ck,__import__('os').environ.get('WHICH','ema'))); np.savez('/tmp/fair_last.npz',X0=X0,X1=X1,M0=M0,M1=M1,nm=np.array(nm)); X=np.concatenate([X0,X1]); y=np.r_[np.zeros(len(X0)),np.ones(len(X1))]; M=np.concatenate([M0,M1]); gs={v:k%5 for k,v in enumerate(np.unique(M[:,0]))}; f=np.array([gs[v] for v in M[:,0]]); P=np.zeros(len(y))
    for k in range(5): tr=f!=k; P[~tr]=H(max_iter=120,learning_rate=.08,max_leaf_nodes=15,min_samples_leaf=40,l2_regularization=1).fit(X[tr],y[tr]).predict_proba(X[~tr])[:,1]
    print(f'{ck} fair {auc(y,P):.3f} | from half court {auc(y[M[:,1]==0],P[M[:,1]==0]):.3f} from the start {auc(y[M[:,1]==1],P[M[:,1]==1]):.3f} | by s to the shot',[round(auc(y[M[:,2]==t],P[M[:,2]==t]),3) for t in (1,2,3,5,8)],len(y),flush=True)
    s=sorted(((abs(auc(y,X[:,j])-.5),nm[j],X0[:,j].mean(),X1[:,j].mean()) for j in range(len(nm))),reverse=True)[:14]; print('   ','; '.join(f'{b} {c:.2f}|{d:.2f} ({a:.2f})' for a,b,c,d in s),flush=True)
