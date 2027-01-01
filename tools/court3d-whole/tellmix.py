# tellmix.py TAG.. : as tellg, the NBA's trips counted so that as many end at the rim, in between and from three, near and far, quick and late, as in our games: what the plays themselves are told by, not the sim's choice of shots
import sys,json,glob,numpy as np,warnings; warnings.filterwarnings('ignore')
from feat import windows; from tell import get
from sklearn.ensemble import HistGradientBoostingClassifier as H; from sklearn.metrics import roc_auc_score as auc
M0,X0,nm=get('nba'); S='.'; E={}
def cell(end,secs): r=np.hypot(end[0]-5.25,end[1]-25); return (int(np.digitize(r,[5,10,16,22.5,25.5])),int(np.digitize(abs(end[1]-25),[14])),int(np.digitize(secs,[4,8,13])))
for i in range(21):
    for k,w in enumerate(json.load(open(f'{S}/nst/n{i:02d}.json'))): off=[m['off'] for m in w['start']['men']]; xy=np.array(w['real']['xy'],float).reshape(-1,10,2); h=[v for v in w['real']['h'] if v>=0]; E[(i,k)]=cell(xy[-1,h[-1] if h else 0],len(xy)/10)
C0=[E[(int(a),int(b))] for a,b in M0[:,:2]]
for tag in sys.argv[1:]:
    R=[]; n=0; C1=[]
    for gi,f in enumerate(sorted(glob.glob(tag[4:] if tag[:4]=='raw:' else f'{S}/r/{tag}_6*.json'))):
        for k,w in enumerate(json.load(open(f))):
            if tag[:4]=='raw:':
                if w['result']['kind'] not in('rim','post','mid','three'): continue
                o_=[m['off'] for m in w['start']['men']]; w=dict(lose=False,X=w['frames'],h=w['h'],off=o_,shooter=w['result']['shooter'])      # (the net's own, before the game does anything to them)
            if w['lose']: continue
            X=np.array(w['X'],float).reshape(len(w['X']),10,2)
            if X[-1,w['shooter'],0]>47: X=np.stack([94-X[...,0],50-X[...,1]],-1)
            q=(X[...,0]<47).all(1); c=int(q.argmax()) if q.any() else len(X); X=X[c:]; h=w['h'][c:]
            if len(X)<21: continue
            n+=1; ce=cell(X[-1,w['shooter']],len(X)/10)
            for tau,c,fe in windows(X.reshape(len(X),-1),h,w['off']): R.append((n,n%5,tau,list(fe.values()))); C1.append(ce+(tau,))
    X1=np.array([r[3] for r in R],np.float32); f1=np.array([r[1] for r in R]); C=[c+(t,) for c,t in zip(C0,M0[:,2])]; from collections import Counter; A,B=Counter(C),Counter(C1); W0=np.array([B[c]/A[c] for c in C]); keep=np.array([A[c]>0 for c in C1]); W1=keep.astype(float)
    X=np.concatenate([X0,X1]); y=np.r_[np.zeros(len(X0)),np.ones(len(X1))]; W=np.r_[W0/W0.sum(),W1/W1.sum()]*2000; fold=np.r_[M0[:,0].astype(int)%5,f1]; P=np.zeros(len(y))
    for k in range(5): tr=fold!=k; P[~tr]=H(max_iter=120,learning_rate=.08,max_leaf_nodes=15,min_samples_leaf=40,l2_regularization=1).fit(X[tr],y[tr],sample_weight=W[tr]).predict_proba(X[~tr])[:,1]
    print(tag,'plays',n,'windows',len(X1),'told, like for like',round(auc(y,P,sample_weight=W),3),flush=True); mn=lambda j,v:np.average(X[y==v,j],weights=W[y==v]+1e-12); S_=sorted(((abs(auc(y,X[:,j],sample_weight=W)-.5),nm[j],mn(j,0),mn(j,1)) for j in range(len(nm))),reverse=True)[:16]; print('  ','; '.join(f'{b} {c:.2f}|{d:.2f} ({a:.2f})' for a,b,c,d in S_))
