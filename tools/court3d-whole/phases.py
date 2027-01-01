# phases.py CKPT.. : the NBA's own starts and endings of the 21 test games, all of the live clock: told apart by part of it (after a board, a steal, a basket, a dead ball; after the shot; a loose ball)
import sys,os; A_=sys.argv[1:]; sys.argv=['x','a','b','1']
from adv import *; from gen2 import load; from feat import feats,smooth; from scipy.interpolate import CubicSpline; from sklearn.ensemble import HistGradientBoostingClassifier as H; from sklearn.metrics import roc_auc_score as auc
torch.set_num_threads(1); D=Data(os.environ.get('ALL',S+'/all_t.npz'),val=0); z=D.Z; rng=np.random.default_rng(3); k=z['kind']; L=z['e']-z['a']; HOW=['cut','made','board','oboard','steal','dead','shot','lose']; off=np.arange(10)<5; NT=int(os.environ.get('NT',260))
pick=lambda m,n:list(rng.permutation(np.nonzero(m)[0])[:n]); J=[]
for h in('made','board','steal','dead'): J+=[(i,min(int(D.got[i] if D.got[i]>=0 else z['a'][i])+int(os.environ.get('LATE',2)),int(z['e'][i])-14),h) for i in pick((k<6)&(z['how']==HOW.index(h))&(L>35)&(L<250),NT)]
J+=[(i,int(z['a'][i]),'shot') for i in pick((k==6)&(L>=10),2*NT)]+[(i,int(z['a'][i]),'net') for i in pick((k==7)&(L>=10),NT)]
Q=[D.one(i,c,rng,drop=False,flip=False,rule=True) for i,c,_ in J]
for q in Q: q['tid'][:]=30
od=np.argsort([len(q['x']) for q in Q]); B=[od[a:a+48] for a in range(0,len(od),48)]
TAU=(1.,2.,3.,4.5,6.5,9.); SEEN=int(os.environ.get('SEEN',0))
def short(q): kn=int(q['known'].sum()); d=max(0,kn-(SEEN//2+1)); return {**q,'x':q['x'][d:],'ball':q['ball'][d:],'known':q['known'][d:]}
def rows(x,h,un,how):              # the 2 s about each of these after it begins (of a shot: the last 2 s of it)
    a=int(np.argmax(un)); p=int((~pad_).argmax()); x=x[p:]; h=h[p:]; a-=p; t=np.arange(len(x))*.2; tt=np.arange((len(x)-1)*2+1)/10; X=CubicSpline(t,x,axis=0)(tt); hh=np.where(h.max(1)>0,h.argmax(1),-1)[np.minimum(np.arange(len(tt)+1)//2,len(x)-1)][:len(tt)]; P=smooth(X); n=len(P); o=[]
    c0=2*a
    if how in('shot','net'): hh=hh.copy(); hh[c0+1:]=-1      # (nobody's: the NBA's holders there are of either team)
    for tau in(TAU if how not in('shot','net') else (0,)):
        c=c0+int(tau*10) if tau else n-11
        if c-10<0 or c+11>n or (tau and c+11>n): continue
        o.append((tau,list(feats(P[c-10:c+11],hh[c-10:c+11],off).values())))
    return o
def feats_(net):
    global pad_; o=[]; g=torch.Generator().manual_seed(1)
    for I in B:
        b=collate([Q[i] for i in I]); un=(~b['known']&~b['pad']).numpy()
        with torch.no_grad():
            if net is None: x,h=b['x'],b['ball']
            elif not SEEN: x,h=play(net,b,int(os.environ.get('KP',4)),g)
            else:      # (shown only the last SEEN tenths of what came before; the rest of it put back after)
                x1,h1=play(net,collate([short(Q[i]) for i in I]),int(os.environ.get('KP',4)),g); x,h=b['x'].clone(),b['ball'].clone()
                for j in range(len(I)): m=int(un[j].sum()); x[j,-m:]=x1[j,-m:]; h[j,-m:]=h1[j,-m:]
        x,h=x.numpy().astype(float),h[...,0].numpy()
        for j,i in enumerate(I): pad_=b['pad'][j].numpy(); o+=[(int(z['g'][J[i][0]]),J[i][2],tau,f) for tau,f in rows(x[j],h[j],un[j],J[i][2])]
    return np.array([r[0] for r in o]),np.array([r[1] for r in o]),np.array([r[2] for r in o]),np.array([r[3] for r in o],np.float32)
if __name__=='__main__':
    nm=list(feats(np.random.rand(21,10,2)*30,np.zeros(21,int),off)); G0,H0,T0,X0=feats_(None)
    for ck in A_:
        t0=time.time(); G1,H1,T1,X1=feats_(load(ck)); X=np.concatenate([X0,X1]); y=np.r_[np.zeros(len(X0)),np.ones(len(X1))]; G=np.r_[G0,G1]; W=np.r_[H0,H1]; T=np.r_[T0,T1]; gs={v:q%5 for q,v in enumerate(np.unique(G))}; f=np.array([gs[v] for v in G]); R={}
        np.savez(f'/tmp/ph_{os.path.basename(ck)}.npz',X=X,y=y,G=G,W=W,T=T,nm=np.array(nm))
        def told(sel,top=9):
            P=np.zeros(len(y))
            for q in range(5): tr=(f!=q)&sel; te=(f==q)&sel; P[te]=H(max_iter=120,learning_rate=.08,max_leaf_nodes=15,min_samples_leaf=40,l2_regularization=1).fit(X[tr],y[tr]).predict_proba(X[te])[:,1]
            s=sorted(((abs(auc(y[sel],X[sel,j])-.5),nm[j],X[sel&(y==0),j].mean(),X[sel&(y==1),j].mean()) for j in range(len(nm))),reverse=True)[:top]; return P,auc(y[sel],P[sel]),'; '.join(f'{b} {c:.2f}|{d:.2f} ({a:.2f})' for a,b,c,d in s)
        print(ck,'%.0f s'%(time.time()-t0))
        for h in('board','steal','made','dead','shot','net'):
            sel=W==h; P,a,s=told(sel); print(f'  {h:6s} {a:.3f}',' '.join(f'{t:g}s {auc(y[sel&(T==t)],P[sel&(T==t)]):.2f}' for t in sorted(set(T[sel]))),int(sel.sum()//2),'|',s,flush=True)
