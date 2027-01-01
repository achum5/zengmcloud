# rocket.py TAG.. : the same question by a judge that nobody told what to look at: thousands of random sums over the ten men's ways (last 6 s to the shot), and what those come to
import json,sys,os,numpy as np,torch
from scipy.ndimage import gaussian_filter1d
from scipy.optimize import linear_sum_assignment as lsa
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import roc_auc_score as auc
S='.'; L=31; nn=lambda a:np.sqrt((a**2).sum(-1)); torch.set_num_threads(1)
def load(tag):
    X=[];Y=[]
    for i in range(21):
        W=json.load(open(f'{S}/nst/n{i:02d}.json')); R=W if tag=='nba' else json.load(open(f'{S}/r/{tag}_n{i:02d}.json'))
        for k,(w,r) in enumerate(zip(W,R)):
            r=r['real'] if tag=='nba' else r
            if tag!='nba' and (not r or not r['ok']): continue
            P=gaussian_filter1d(np.array(r['xy'],float).reshape(len(r['xy']),10,2),2,axis=0,mode='nearest')-[5.25,25]; h=np.array(r['h']); 
            if len(P)<2*L: continue
            off=np.array([m['off'] for m in w['start']['men']]); o=np.nonzero(off)[0]; d=np.nonzero(~off)[0]; P=P[::-1][:2*L:2][::-1]; h=h[::-1][:2*L:2][::-1]; s=w['result']['shooter']; o=o[np.argsort(np.where(o==s,-1,nn(P[-1,o]-P[-1,s])))]; D=nn(P[:,o][:,:,None]-P[:,d][:,None]).mean(0); _,b=lsa(D); d=d[b]; 
            if P[-1,s,1]<0: P=P*[1,-1]
            Q=P[:,np.r_[o,d]]; has=np.stack([(h==j) for j in o]+[h<0],1).astype(float); vis=np.zeros_like(Q); vis[1:]=(Q[1:]-Q[:-1])/.2
            X.append(np.concatenate([Q.reshape(L,20)/12,vis.reshape(L,20)/6,(Q[:,:5]-Q[:,5:]).reshape(L,10)/5,nn(vis)/6,nn(Q[:,:5]-Q[:,5:])/6,has*2-1],1).T); Y.append(i)
    return np.array(X,np.float32),np.array(Y)
def main(tags,N=3000):
    A,ga=load('nba'); g=torch.Generator().manual_seed(5); A=A if ONLY is None else A[:,ONLY]; C=A.shape[1]; rng=np.random.default_rng(5); K=[]
    for ks,dl in((3,1),(5,1),(5,2),(7,1),(7,3),(9,2)):
        w=torch.randn(N//6,C,ks,generator=g); m=torch.zeros(N//6,C,1)
        for j in range(N//6): m[j,rng.choice(C,int(rng.integers(1,min(5,C)+1)) if C<5 else int(rng.integers(1,5)),replace=False)]=1
        w=w-w.mean(2,keepdim=True)*(torch.rand(N//6,1,1,generator=g)<.5); K.append((w*m,dl))
    def F(X,bias=None):
        X=torch.from_numpy((X-mu)/sd); out=[]; B=[]
        for q,(w,dl) in enumerate(K):
            y=torch.cat([torch.nn.functional.conv1d(X[a:a+512],w,dilation=dl) for a in range(0,len(X),512)])
            b=bias[q] if bias else torch.stack([torch.quantile(y[:800,j].flatten(),float(rng.random())) for j in range(y.shape[1])]); B.append(b); out+=[(y>b[None,:,None]).float().mean(2),y.amax(2),y.std(2)]
        return torch.cat(out,1).numpy(),B
    mu=A.mean((0,2),keepdims=True); sd=A.std((0,2),keepdims=True); FA,bi=F(A)
    for t in tags:
        X,gx=load(t); X=X if ONLY is None else X[:,ONLY]; FX,_=F(X,bi); Z=np.concatenate([FA,FX]); y=np.r_[np.zeros(len(FA)),np.ones(len(FX))]; G=np.r_[ga,gx]%5; p=np.zeros(len(y))
        for k in range(5):
            tr=G!=k; m,s=Z[tr].mean(0),Z[tr].std(0)+1e-4; U=torch.from_numpy((Z-m)/s).clamp(-6,6); T=U[tr]; yt=torch.from_numpy(y[tr]*2-1).float(); yt=yt-yt.mean(); KK=T@T.T; a=torch.linalg.solve(KK+6000*len(yt)/3000*torch.eye(len(yt)),yt); p[~tr]=(U[~tr]@(T.T@a)).numpy()
        print(f'{t:12s} told by the judge nobody told what to look at: {auc(y,p):.3f}  ({len(FA)} {len(FX)})',flush=True)
GRP=dict(pos=range(0,20),vel=range(20,40),rel=range(40,50),speed=range(50,60),gap=range(60,65),ball=range(65,71))
if os.environ.get("ONLY"): ONLY=[c for q in os.environ["ONLY"].split(",") for c in GRP[q]]
else: ONLY=None
main(sys.argv[1:])
