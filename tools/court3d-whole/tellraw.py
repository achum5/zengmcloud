# tellraw.py CKPT.. : the games' own starts (gs/, 4 draws each) played by the net, told from the NBA's trips that end alike (as tellmix.py, but many more plays: the dice count for less)
import sys,json,glob,numpy as np,torch,warnings; warnings.filterwarnings('ignore'); A_=sys.argv[1:]; sys.argv=['x','a','b','1']
from adv import *; import gen2; from gen2 import load,prep as PR; from feat import windows; from tell import get; from collections import Counter
from sklearn.ensemble import HistGradientBoostingClassifier as H; from sklearn.metrics import roc_auc_score as auc
torch.set_num_threads(1); CAME=['cut','made','board','oboard','steal','dead','shot','lose']; DR=int(os.environ.get('DR',3)); KP=int(os.environ.get('KP',4)); W=[]
for gi,f in enumerate(sorted(glob.glob('./gs/*.json'))):
    for d in json.load(open(f)):
        r=d['result']
        if r['kind'] in('rim','post','mid','three') and r.get('made') is not None and len(d['frames'])>30: W.append(dict(start=d['start'],result=dict(r,ast=r.get('ast',-1)),n=len(d['frames'])-1,id=len(W)))
M0,X0,nm=get('nba'); S_='.'; E_={}
def cell(end,secs): r=np.hypot(end[0]-5.25,end[1]-25); return (int(np.digitize(r,[5,10,16,22.5,25.5])),int(np.digitize(abs(end[1]-25),[14])),int(np.digitize(secs,[4,8,13])))
for i in range(21):
    for k,w in enumerate(json.load(open(f'{S_}/nst/n{i:02d}.json'))): off=[m['off'] for m in w['start']['men']]; xy=np.array(w['real']['xy'],float).reshape(-1,10,2); h=[v for v in w['real']['h'] if v>=0]; E_[(i,k)]=cell(xy[-1,h[-1] if h else 0],len(xy)/10)
C=[E_[(int(a),int(b))]+(t,) for a,b,t in M0[:,:3]]
def frames(net,dr):
    Q=[PR(w) for w in W]
    for (a,m),w in zip(Q,W): c=w['start'].get('came') or 'cut'; a['G'][18:26]=0; a['G'][18+CAME.index(c)]=1
    od=np.argsort([len(q[0]['x']) for q in Q]); g=torch.Generator().manual_seed(dr); R=[];C1=[]
    for k in range(0,len(od),48):
        I=od[k:k+48]; b=collate([Q[i][0] for i in I])
        with torch.no_grad(): x,h=play(net,b,KP,g)
        for j,i in enumerate(I):
            X,hol,_=gen2.lay(x[j].numpy(),h[j].numpy(),Q[i][1]); s=W[i]['result']['shooter']
            if X[-1,s,0]>47: X=np.stack([94-X[...,0],50-X[...,1]],-1)
            q=(X[...,0]<47).all(1); c=int(q.argmax()) if q.any() else len(X); X=X[c:]
            if len(X)<21: continue
            ce=cell(X[-1,s],len(X)/10)
            for tau,_,fe in windows(X.reshape(len(X),-1),hol[c:],np.array([m['off'] for m in W[i]['start']['men']])): R.append((W[i]['id']%5,list(fe.values()))); C1.append(ce+(tau,))
    return R,C1
for ck in A_:
    net=load(ck); R=[];C1=[]
    for dr in range(DR): a,b=frames(net,dr+1); R+=a; C1+=b
    X1=np.array([r[1] for r in R],np.float32); A,B=Counter(C),Counter(C1); W0=np.array([B[c]/A[c] for c in C]); W1=np.array([A[c]>0 for c in C1],float); X=np.concatenate([X0,X1]); y=np.r_[np.zeros(len(X0)),np.ones(len(X1))]; w_=np.r_[W0/W0.sum(),W1/W1.sum()]*2000; fold=np.r_[M0[:,0].astype(int)%5,[r[0] for r in R]]; P=np.zeros(len(y))
    for k in range(5): tr=fold!=k; P[~tr]=H(max_iter=100,learning_rate=.09,max_leaf_nodes=15,min_samples_leaf=40,l2_regularization=1).fit(X[tr],y[tr],sample_weight=w_[tr]).predict_proba(X[~tr])[:,1]
    print(ck,'starts',len(W),'draws',DR,'windows',len(X1),'told, like for like %.3f'%auc(y,P,sample_weight=w_),'by fold',[round(auc(y[fold==k],P[fold==k],sample_weight=w_[fold==k]),3) for k in range(5)],flush=True); mn=lambda j,v:np.average(X[y==v,j],weights=w_[y==v]+1e-12)
    T=sorted(((abs(auc(y,X[:,j],sample_weight=w_)-.5),nm[j],mn(j,0),mn(j,1)) for j in range(len(nm))),reverse=True)[:12]; print('  ','; '.join(f'{b} {c:.2f}|{d:.2f} ({a:.2f})' for a,b,c,d in T),flush=True)
