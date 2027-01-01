# fisher.py : a second judge that is never behind: thousands of random sums over 6 s of the ten men's ways and the ball, and at every moment the best line through them between the NBA's and ours, worked out anew (not taught)
import torch,numpy as np,torch.nn.functional as F
from sums import group,more
W=31
def chans(x,h,b,end):              # (B,C,W) the W frames up to frame `end` (B): shooter first, his mates by how near him they end up, each with his guard
    B,M=x.shape[:2]; I=(end[:,None]-torch.arange(W-1,-1,-1)[None]).clamp(min=0); x=torch.gather(x,1,I[:,:,None,None].expand(-1,-1,10,2))-torch.tensor([5.25,25.]); h=torch.gather(h[...,0],1,I[:,:,None].expand(-1,-1,10)); act=b['A'][:,:5,2].argmax(1)
    e=x[:,-1].detach(); a=torch.arange(B); d=(e[:,:5]-e[a,act][:,None]).square().sum(-1); d[a,act]=-1; o=d.argsort(1); od=torch.cat([o,o+5],1); x=torch.gather(x,2,od[:,None,:,None].expand(-1,W,-1,2)); h=torch.gather(h,2,o[:,None].expand(-1,W,-1)); fl=torch.where(x[:,-1,0,1].detach()<0,-1.,1.); x=torch.stack([x[...,0],x[...,1]*fl[:,None,None]],-1)
    x=torch.cat([x[:,:1],.25*x[:,:-2]+.5*x[:,1:-1]+.25*x[:,2:],.3*x[:,-2:-1]+.7*x[:,-1:]],1); v=torch.zeros_like(x); v[:,1:]=(x[:,1:]-x[:,:-1])/.2; q=lambda a:(a.square().sum(-1)+1e-3).sqrt(); g=x[:,:,:5]-x[:,:,5:]; air=1-(h+1).sum(2,keepdim=True)
    return torch.cat([x.flatten(2)/12,v.flatten(2)/6,g.flatten(2)/5,q(v)/6,q(g)/6,h,air],-1).transpose(1,2)
def team(x,h,b,end):                # (B,C,W) the same frames as what the ten come to: who is how far from whom, in order, how fast, how sharply (sums.py)
    B,M=x.shape[:2]; I=(end[:,None]-torch.arange(W+9,-1,-1)[None]).clamp(min=0); x=torch.gather(x,1,I[:,:,None,None].expand(-1,-1,10,2)); h=torch.gather(h,1,I[:,:,None,None].expand(-1,-1,10,2)); fl=torch.where(x[:,-1,:5]@torch.tensor([0.,1.])>25,1.,-1.); act=b['A'][:,:5,2].argmax(1); fl=fl[torch.arange(B),act].detach(); x=torch.stack([x[...,0],25+(x[...,1]-25)*fl[:,None,None]],-1)
    x=torch.cat([x[:,:1],.25*x[:,:-2]+.5*x[:,1:-1]+.25*x[:,2:],.3*x[:,-2:-1]+.7*x[:,-1:]],1); return torch.cat([group(x,b),more(x,h)],-1)[:,10:].transpose(1,2)
class Fisher:
    def __init__(s,D,rng,N=960,seed=11,lam=.15,see=chans,hz=float(__import__("os").environ.get("HZ",1500))):
        g=torch.Generator().manual_seed(seed); r=np.random.default_rng(seed); s.K=[]; s.S={}; s.lam=lam; s.hz=hz; s.N=N; s.see=see
        X=[]; 
        for _ in range(12): b=D.batch(rng.choice(D.trip,48),rng); X.append(see(b['x'],b['ball'],b,torch.full((48,),b['x'].shape[1]-1)))
        X=torch.cat(X); s.mu=X.mean((0,2),keepdim=True); s.sd=X.std((0,2),keepdim=True).clamp(min=.02); X=(X-s.mu)/s.sd; C=X.shape[1]
        for ks,dl in((3,1),(5,1),(5,2),(7,1),(7,3),(9,2)):
            n=N//6; w=torch.randn(n,C,ks,generator=g); m=torch.zeros(n,C,1)
            for j in range(n): m[j,r.choice(C,int(r.integers(1,5)),replace=False)]=1
            w=(w-w.mean(2,keepdim=True)*(torch.rand(n,1,1,generator=g)<.5))*m; y=F.conv1d(X,w,dilation=dl); sd=y.std((0,2)).clamp(min=1e-3); w=w/sd[:,None,None]; y=y/sd[None,:,None]; bi=torch.stack([torch.quantile(y[:,j].flatten(),float(r.random()*.9+.05)) for j in range(n)]); s.K.append((w,dl,bi))
    def phi(s,X):
        X=(X-s.mu)/s.sd; o=[]
        for w,dl,bi in s.K: y=F.conv1d(X,w,dilation=dl); o+=[torch.sigmoid((y-bi[None,:,None])*6).mean(2)*3,y.amax(2),(y.var(2)+1e-3).sqrt()]
        return torch.cat(o,1)
    def add(s,key,fr,ff):          # one more batch of theirs (fr) and ours (ff)
        o=s.S.setdefault(key,dict(r=fr.mean(0),f=ff.mean(0),V=torch.eye(fr.shape[1]),c=0,w=None,at=-99)); n=len(fr); o['c']+=1; be=min(1-n/s.hz,1-1/(o['c']+1)); b2=min(1-n/3000,1-1/(o['c']+1)); o['r'].lerp_(fr.mean(0),1-be); o['f'].lerp_(ff.mean(0),1-be); U=torch.cat([fr-o['r'],ff-o['f']]); o['V'].mul_(b2).addmm_(U.T,U,alpha=(1-b2)/len(U))
    def line(s,key):               # the best line between them as they stand
        o=s.S[key]
        if o['c']<12: return None
        if o['c']-o['at']>=6: d=o['f']-o['r']; V=o['V']; t=V.diagonal().mean(); L=torch.linalg.cholesky(V+s.lam*t*torch.eye(len(V))); o['w']=torch.cholesky_solve(d[:,None],L)[:,0]; o['at']=o['c']; o['d']=float(d@o['w'])
        return o['w']
