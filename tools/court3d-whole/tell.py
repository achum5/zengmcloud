# tell.py TAG [TAG..] : can a classifier tell the NBA's own trips from ours, same starts; by time to the release
import sys,json,glob,os,pickle,numpy as np,warnings; warnings.filterwarnings('ignore')
from multiprocessing import Pool
from feat import windows
S='.'
def one(a):
    tag,i=a; W=json.load(open(f'{S}/nst/n{i:02d}.json')); rows=[]
    if tag!='nba': R=json.load(open(f'{S}/r/{tag}_n{i:02d}.json'))
    for k,w in enumerate(W):
        off=[m['off'] for m in w['start']['men']]
        if tag=='nba': xy,h=w['real']['xy'],w['real']['h']
        else:
            r=R[k]
            if not r or not r['ok']: continue
            xy,h=r['xy'],r['h']
        for tau,since,f in windows(np.array(xy,float).reshape(len(xy),-1),h,off): rows.append((i,k,tau,since,list(f.values())))
        names=list(f) if 'f' in dir() else None
    return rows,names
def get(tag):
    c=f'{S}/c_{tag}'+('' if os.environ.get('SIG','2')=='2' else 's'+os.environ['SIG'])+'.pkl'
    src=max([os.path.getmtime(x) for x in glob.glob(f'{S}/r/{tag}_n*.json')] or [0])
    if os.path.exists(c) and os.path.getmtime(c)>src: return pickle.load(open(c,'rb'))
    with Pool(int(os.environ.get('NP','4'))) as p: Q=p.map(one,[(tag,i) for i in range(21)],1)
    rows=[r for q in Q for r in q[0]]; M=np.array([r[:4] for r in rows]); X=np.array([r[4] for r in rows],np.float32)
    pickle.dump((M,X,Q[0][1]),open(c,'wb')); return M,X,Q[0][1]
def told(tag,drop=(),ref='nba',verbose=True,men=None):
    from sklearn.ensemble import HistGradientBoostingClassifier as H
    from sklearn.metrics import roc_auc_score as auc
    M0,X0,nm=get(ref); M1,X1,_=get(tag)
    J=[j for j,x in enumerate(nm) if not any(x.startswith(d) for d in drop)]
    X=np.concatenate([X0,X1])[:,J]; M=np.concatenate([M0,M1]); y=np.r_[np.zeros(len(M0)),np.ones(len(M1))]; names=[nm[j] for j in J]
    fold=M[:,0].astype(int)%5; P=np.zeros(len(y))
    for k in range(5):
        tr=fold!=k; w=np.where(y[tr]==1,(y[tr]==0).sum()/(y[tr]==1).sum(),1)
        P[~tr]=H(max_iter=120,learning_rate=.08,max_leaf_nodes=15,min_samples_leaf=40,l2_regularization=1).fit(X[tr],y[tr],sample_weight=w).predict_proba(X[~tr])[:,1]
    res={t:auc(y[M[:,2]==t],P[M[:,2]==t]) for t in sorted(set(M[:,2]))}
    print(f'{tag:14s} all {auc(y,P):.3f} | '+' '.join(f'{t:g}s {a:.3f}' for t,a in res.items()),flush=True)
    return names,X,y,M,P
if __name__=='__main__':
    for t in sys.argv[1:]:
        names,X,y,M,P=told(t)
        from sklearn.metrics import roc_auc_score as auc
        for lab,q in(('last 3 s',M[:,2]<=3),('before',M[:,2]>3)):
            S_=sorted(((abs(auc(y[q],X[q,j])-.5),names[j],X[q&(y==0),j].mean(),X[q&(y==1),j].mean()) for j in range(len(names))),reverse=True)[:14]
            print('  ',lab,'; '.join(f'{b} {c:.2f}|{d:.2f} ({a:.2f})' for a,b,c,d in S_))
