# aside.py : two men about to go through each other step round each other, as much as the NBA's do: how far, for how long and which of them more is learned (fitaside.py); part of the net, after its last pass
import torch,torch.nn as nn,torch.nn.functional as F
AI=torch.triu_indices(10,10,1); NA=6; HA=12
class Aside(nn.Module):
    def __init__(s): super().__init__(); s.a=nn.Linear(NA,HA); s.b=nn.Linear(HA,2); s.c=nn.Linear(3,1,bias=False); [nn.init.zeros_(p) for p in s.parameters()]
    def forward(s,x,has,un,fix):   # x (B,M,10,2), has (B,M,10) who has the ball, un (B,M) to be played, fix (B,10) he has to be just there as it ends; the way each goes aside (B,M,10,2)
        B,M,_,_=x.shape; i,j=AI; p=x[:,:,i]-x[:,:,j]; a,c=p[:,:-1],p[:,1:]; e=c-a; L=e.square().sum(-1)+1e-3; u=-(a*e).sum(-1)/L; on=((u>0)&(u<=1)&un[:,1:,None]); sp=torch.zeros_like(x[...,0]); sp[:,1:]=((x[:,1:]-x[:,:-1]).square().sum(-1)+1e-4).sqrt()/.2
        q=torch.nonzero(on); B_,m,k=q.T; m=m+1; r=a[on]+u[on][:,None]*e[on]; n=(r.square().sum(-1)+1e-6).sqrt(); z=n<6; B_,m,k,r,n,u_=[t[z] for t in(B_,m,k,r,n,u[on])]; I,J=i[k],j[k]; si,sj=sp[B_,m,I],sp[B_,m,J]; rel=(L[on][z]).sqrt()/.2; hi,hj=has[B_,m,I],has[B_,m,J]; mate=((I<5)==(J<5)).float()
        f=torch.stack([n/3,rel/15,(si+sj)/20,(si-sj).abs()/10,mate,hi+hj],-1); o=s.b(F.silu(s.a(f))); A=o[:,0]**2*rel/(rel+2); tau=.25+.6*torch.sigmoid(o[:,1]); w=torch.sigmoid(s.c(torch.stack([(si-sj)/10,hi-hj,((I<5).float()-(J<5).float())],-1)))[:,0]
        t=torch.arange(M)[None]-(m[:,None]-1+u_[:,None]); g=torch.exp(-.5*(t*.2/tau[:,None])**2)*A[:,None]; d=r/n[:,None]; D=torch.zeros(B,10,M,2).index_put((B_,I),(w[:,None]*g)[...,None]*d[:,None],accumulate=True).index_put((B_,J),-((1-w)[:,None]*g)[...,None]*d[:,None],accumulate=True).transpose(1,2)
        h=un.float().cumsum(1); l=(M-1-torch.arange(M)).float()[None]; R=(1-torch.exp(-(h/2.5)**2))[:,:,None]*(1-fix[:,None]*torch.exp(-(l[...,None]/2.5)**2)); return D*R[...,None],A
