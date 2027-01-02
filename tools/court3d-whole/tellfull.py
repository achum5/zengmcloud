# tellfull.py NAME=GLOB .. : our whole games (share2.ts's output), all of the live clock, told from the 21 NBA games part by part: after a board, a steal, a basket, a dead ball; the last 2 s of a shot till somebody has it. Like for like: as many NBA moments as ours with as long to go.
import sys,os,json,glob,numpy as np,warnings; warnings.filterwarnings('ignore')
from feat import feats,smooth
from multiprocessing import Pool
S='.'; HOW=['cut','made','board','oboard','steal','dead','shot','lose']; TAU=(1.,2.,3.,4.5,6.5,9.); HB=[1.5,4,8]
def add(R,src,how,X,h,off,a,e,g,sh=None,had=None,pre=None):     # X (n,10,2) each tenth toward the rim at 5.25, from a (it begins) to e (it ends), frames before a there too
    P=None; n=len(X)
    st=(0 if pre is None else 1+int(np.digitize(pre[0],[8,22]))+3*int((pre[1] or 9)>=6)) if how in('board','steal','made') else None      # (and, off a shot, by how far off that was and whether it was a break)
    st=st      # (like for like: a shot by how far off it is, a dead ball by where it comes in)
    if how in('shot','net'): d=float(np.hypot(*(X[a][sh]-[5.25,25]))) if sh is not None else 0; st=int(np.digitize(d,[5,10,16,22]))+5*(int(np.digitize(had,[6.,10.])) if had is not None else 0)      # (and by how long they had it: on a break the last of them are still on their way)
    if how=='dead': o=np.nonzero(off)[0]; x0=X[a][h[a]] if h[a]>=0 else X[a][o].mean(0); st=0 if x0[0]>70 else 1 if x0[0]>47 else 2 if x0[0]>19 else 3
    for tau in(TAU if how not in('shot','net') else (0,)):
        c=a+int(tau*10) if tau else e-10
        if c-10<0 or c+10>e: continue
        lo,hi=max(0,c-20),min(n,c+21); P=smooth(X[lo:hi]); hh=np.array(h[c-10:c+11])
        if tau==0: hh[max(0,a-(c-10)):]=-1
        R.append((src,g,how,tau,(st or 0)*10+(int(np.digitize((e-c)/10,HB)) if tau else 0),list(feats(P[c-10-lo:c+11-lo],hh,off).values())))
def nba(i):
    Z=nba.Z; z=nba.z; R=[]
    began={int(z['e'][w]):int(z['a'][w]) for w in np.nonzero((z['g']==i)&(z['kind']<4))[0]}
    pre={}
    for w in np.nonzero((z['g']==i)&((z['kind']==6)|(z['kind']==7)))[0]:
        a=int(z['a'][w]); x=z['P'][a][int(z['act'][w])].astype(float)/100; x=[94-x[0],50-x[1]] if z['h'][w] else x; pre[(a,int(z['e'][w]))]=(float(np.hypot(x[0]-5.25,x[1]-25)),(a-began[a])/10 if a in began else None)
    for w in np.nonzero(z['g']==i)[0]:
        k=int(z['kind'][w]); a,e=int(z['a'][w]),int(z['e'][w]); lo=max(int(z['segst'][e]),a-25); how=HOW[int(z['how'][w])]
        if k<6 and how not in('board','steal','made','dead'): continue
        if k==8: continue
        hi=min(e+10,len(z['P'])); X=z['P'][lo:hi].astype(float)/100; X=np.stack([94-X[...,0],50-X[...,1]],-1) if z['h'][w] else X; off=z['off'][w]; h=z['hold'][lo:hi].astype(int); add(R,'n',how if k<6 else('shot' if k==6 else 'net'),X,h,off,a-lo,e-lo,i,int(z['act'][w]),(a-began[a])/10 if a in began else None,next((v for (q0,q1),v in pre.items() if q0<a<=q1+2),None) if k<6 else None)
    return R
def game(f):
    R=[]; g=int(f.split('_')[-2] if f.count('_')>1 else f.split('_')[-1].split('.')[0][1:]) if 0 else f
    import re; g=int(re.search(r'(\d{3})',os.path.basename(f)).group(1))
    for p in json.load(open(f)):
        X=p['X']; 
        if not X: continue
        t0=X[0][0]; F={x[0]:x for x in X}; team={int(q):v for q,v in p['team'].items()}; ball=p['ball']; b=p['beats']
        def seq(ta,te,atk):              # frames about [ta,te] with the same ten on
            A=int(np.ceil(ta/100)*100); E=int(te//100*100)
            if A not in F or E not in F or E-A<300: return None
            on=F[A][7]
            if len(on)!=10: return None
            lo=A
            while lo-100 in F and A-lo<2500 and F[lo-100][7]==on: lo-=100
            hi=A
            while hi<E+900 and hi+100 in F and F[hi+100][7]==on: hi+=100
            if hi<E: return None
            x=np.array([F[t][8] for t in range(lo,hi+1,100)],float).reshape(-1,10,2); hh=[on.index(F[t][4]) if F[t][4] in on else -1 for t in range(lo,hi+1,100)]; off=np.array([team[q]==atk for q in on]); return x,hh,off,(A-lo)//100,(E-lo)//100
        # the shots and losses: when each trip ends, and how the next begins
        ev=[]
        for j,s in enumerate(ball):
            if s[0]=='fly' and s[4] is not None and s[5] is None and s[2]:       # off his hands to nobody: a shot, if a shot's line is there
                q=[x for x in b if abs(x[3]-s[1])<2600 and x[0][:3]=='fga']
                if not q: continue
                ev.append((s[1],s[2],s[4],j))
        wins=p['wins']; ends=sorted([(r,tm) for _,r,_,tm,_,_,_ in wins])
        rimx=lambda tm: None
        def orient(x,atk_rim): return np.stack([94-x[...,0],50-x[...,1]],-1) if atk_rim>47 else x
        def rim_of(atk,ta,te):           # which end they go to: where their shot or loss is
            return side.get(atk)
        side={}
        for w in wins:
            pass
        votes=[]      # (which end a team goes to: where its own shots are, and the other way from the others')
        for (r,t1,pid,j) in ev:
            f_=F.get(int(r//100*100))
            if f_ and pid in f_[7]: X0=f_[8][2*f_[7].index(pid)]; votes.append((r,team[pid],X0>47))
        if not votes: continue
        def far(t,tm):                   # (by where the ten of them are as it ends; about half court, by the shot nearest)
            f_=F.get(int(t//100*100)); m=np.mean(f_[8][0::2])-47 if f_ and len(f_[8])==20 else 0
            if abs(m)>12: return 94 if m>0 else 0
            q=min(votes,key=lambda q:abs(q[0]-t)); return 94 if q[2]==(q[1]==tm) else 0
        nextend=lambda t,tm: next((r for r,q in ends if r>t+300 and q==tm),None)
        def shot(r,pid):                 # how far off it was, and how long they had had it
            f_=F.get(int(np.ceil(r/100)*100))
            if f_ is None or pid not in f_[7]: return None
            q=f_[7].index(pid); x=orient(np.array(f_[8],float).reshape(1,10,2),far(r,team[pid]))[0][q]
            pc=max([-1e9 if u[0] is None else u[0] for u in p['poss'] if (u[0] or -1e9)<r] or [-1e9]); u=int(r//100*100)
            while u-100 in F and not F[u-100][2] and u-100>pc and r-u<20000: u-=100
            return float(np.hypot(x[0]-5.25,x[1]-25)),(r-u)/1000
        for (r,t1,pid,j) in ev:          # a shot till somebody has it
            nh=next((s for s in ball[j+1:] if s[0]=='hold'),None)
            if nh is None: continue
            who=nh[3]; made=any(x[0][:2] in('fg','tp') and x[0][:3]!='fga' and -200<x[3]-r<3500 for x in b); miss=any((x[0][:4]=='miss' or x[0][:3]=='blk') and -200<x[3]-r<3500 for x in b)
            if made and miss: continue
            if nh[1]-r>7000 or nh[1]-r<1000: continue
            if made and team.get(who)==team[pid]: continue
            q=seq(r,nh[1],team[pid])
            if q is None: continue
            pc=max([-1e9 if u[0] is None else u[0] for u in p['poss'] if (u[0] or -1e9)<r] or [-1e9]); u=int(r//100*100)
            while u-100 in F and not F[u-100][2] and u-100>pc and r-u<20000: u-=100
            x,h,off,A,E=q; add(R,'o','net' if made else 'shot',orient(x,far(r,team[pid])),h,off,A,E,g,F[int(np.ceil(r/100)*100)][7].index(pid) if pid in F[int(np.ceil(r/100)*100)][7] else None,(r-u)/1000)
            if made:                     # the other way: from through the net
                o=1-team[pid]; e=nextend(t1,o)
                if e and not any(x[0] in('timeout','sub','period') or x[0][:2]=='pf' for x in b if t1<x[3]<e):
                    q=seq(t1,e,o)
                    if q: x,h,off,A,E=q; add(R,'o','made',orient(x,far(e,o)),h,off,A,E,g,pre=shot(r,pid))
        for x in b:
            if x[0] in('drb','stl') and x[5] in team:
                tm=team[x[5]]; s=next((s for s in ball if s[0]=='hold' and s[3]==x[5] and abs(s[1]-x[3])<900),None); ta=s[1] if s else x[3]; e=nextend(ta,tm)
                if e is None or any(y[0] in('timeout','sub','period') or y[0][:2]=='pf' for y in b if ta<y[3]<e): continue
                q=seq(ta,e,tm)
                if q: X_,h,off,A,E=q; add(R,'o','board' if x[0]=='drb' else 'steal',orient(X_,far(e,tm)),h,off,A,E,g,pre=next((shot(v[0],v[2]) for v in reversed(ev) if 0<ta-v[0]<7000),None) if x[0]=='drb' else None)
        for w in wins:                   # a dead ball thrown in: from his catch (the learned play begins there)
            ta=w[0]; last=[y for y in b if y[3]<=ta+1]
            if not last or last[-1][0] in('drb','stl','orb') or last[-1][0][:2] in('fg','tp') or last[-1][0][:4]=='miss': continue
            q=seq(ta,w[1],w[3])
            if q: X_,h,off,A,E=q; add(R,'o','dead',orient(X_,far(w[1],w[3])),h,off,A,E,g)
    return R
def init():
    from wm import Data
    Z=Data(S+'/all_t.npz',val=0).Z; nba.Z=Z; nba.z={k:Z[k] for k in('g','kind','a','e','segst','how','P','h','off','hold','act')}      # (who throws it in, and since when: wm.py)
if __name__=='__main__':
    from sklearn.ensemble import HistGradientBoostingClassifier as H; from sklearn.metrics import roc_auc_score as auc
    import pickle; c=S+'/full_nba3.pkl'; NP=int(os.environ.get('NP',3)); nm=list(feats(np.random.rand(21,10,2)*30,np.zeros(21,int),np.arange(10)<5))
    if not os.path.exists(c):
        with Pool(NP,init) as p: pickle.dump(sum(p.map(nba,range(21)),[]),open(c,'wb'))
    N=pickle.load(open(c,'rb'))
    for a in sys.argv[1:]:
        tag,gl=a.split('=')
        with Pool(NP) as p: O=sum(p.map(game,sorted(glob.glob(gl))),[])
        if 'SAVE' in os.environ: np.savez(f'/tmp/tf_{tag}.npz',X=np.array([r[5] for r in N+O],np.float32),y=np.r_[np.zeros(len(N)),np.ones(len(O))],G=np.r_[np.array([r[1] for r in N]),np.arange(len(O))//60],W=np.array([r[2] for r in N+O]),T=np.array([r[3] for r in N+O]),B=np.array([r[4] for r in N+O]),nm=np.array(nm))
        print(tag,'moments',len(O),'NBA',len(N))
        for how in('board','steal','made','dead','shot','net'):
            A=[r for r in N if r[2]==how]; B=[r for r in O if r[2]==how]
            if len(B)<25: print(f'  {how:6s} only {len(B)}'); continue
            from collections import Counter; ca,cb=Counter((r[3],r[4]) for r in A),Counter((r[3],r[4]) for r in B); wa=np.array([cb[(r[3],r[4])]/ca[(r[3],r[4])] for r in A]); wb=np.array([float(ca[(r[3],r[4])]>0) for r in B]); X=np.array([r[5] for r in A+B],np.float32); y=np.r_[np.zeros(len(A)),np.ones(len(B))]; W=np.r_[wa/wa.sum(),wb/wb.sum()]*2000; T=np.array([r[3] for r in A+B])
            # (folds: NBA's by game, ours by stretches of a game)
            f=np.r_[np.array([r[1]%5 for r in A]),(np.arange(len(B))//max(1,len(B)//20))%5]; P=np.zeros(len(y))
            for q in range(5): tr=f!=q; P[~tr]=H(max_iter=100,learning_rate=.08,max_leaf_nodes=12,min_samples_leaf=25,l2_regularization=1).fit(X[tr],y[tr],sample_weight=W[tr]).predict_proba(X[~tr])[:,1]
            mn=lambda j,v:np.average(X[y==v,j],weights=W[y==v]+1e-12); s=sorted(((abs(auc(y,X[:,j],sample_weight=W)-.5),nm[j],mn(j,0),mn(j,1)) for j in range(len(nm))),reverse=True)[:12]
            print(f'  {how:6s} told {auc(y,P,sample_weight=W):.3f}',' '.join(f'{t:g}s {auc(y[T==t],P[T==t],sample_weight=W[T==t]+1e-12):.2f}' for t in sorted(set(T[y==1]))),f'ours {len(B)} NBA {len(A)} |','; '.join(f'{b} {c_:.2f}|{d:.2f} ({a_:.2f})' for a_,b,c_,d in s),flush=True)
