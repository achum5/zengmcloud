# past.py : how near two men come as they go past each other, anywhere on the way from one frame to the next, by how fast they go against each other, mates and opponents apart: a play has one or two of them, so it is held to the NBA's by itself and not as one sum among a thousand
import torch
PI=torch.triu_indices(10,10,1); PM=((PI[0]<5)==(PI[1]<5)).float(); TH=torch.tensor([.6,1.1,1.6,2.2,2.9,3.8,5.]); WD=torch.tensor([.25,.25,.25,.3,.35,.45,.6]); VL=torch.tensor([4.,8.,13.]); TW=torch.tensor([1.5,1.5,1.5,1.,1.,.7,.5])
def past(x,un):                    # (F) in all, and the frames it is of
    p=x[:,:,PI[0]]-x[:,:,PI[1]]; a,c=p[:,:-1],p[:,1:]; e=c-a; L=e.square().sum(-1)+1e-3; u=-(a*e).sum(-1)/L; on=((u>0)&(u<1)).float()*(un[:,1:,0]); n=((a+u.clamp(0,1)[...,None].detach()*e).square().sum(-1)+1e-4).sqrt(); s=L.detach().sqrt()/.2
    V=torch.sigmoid((s[...,None]-VL)/.5); V=torch.stack([V[...,0]-V[...,1],V[...,1]-V[...,2],V[...,2]],-1)*on[...,None]; N=torch.sigmoid((TH-n[...,None])/WD); f=torch.stack([torch.einsum('bmpn,bmpv,p->nv',N,V,PM),torch.einsum('bmpn,bmpv,p->nv',N,V,1-PM)],-1); return f,un[:,1:,0,0].sum()
class Past:
    def __init__(s,be=.97): s.be=be; s.S={}; s.R=None; s.NR=0.
    def __call__(s,key,x,b,un):
        with torch.no_grad(): r,n=past(b['x'],un)
        s.R=(s.R if s.R is not None else 0)*.998+r; s.NR=s.NR*.998+n; g,_=past(x,un); o=s.S.get(key) or dict(G=r*0,N=0.); o=dict(G=s.be*o['G']+g.detach(),N=s.be*o['N']+n); s.S[key]=o
        R,G=s.R/s.NR,o['G']/o['N']; e=.5/o['N']; d=((G+e).log()-(R+e).log())*(s.R/(s.R+20)); w=TW[:,None,None]; return 2*(w*d*g/(G+e)).sum()/n,float((w*d.square()).sum()/(w.sum()*6))
    def say(s):                    # within 1.6 ft at 8 ft/s and more, as often as the NBA's: mates, opponents
        return {k:[round(float((o['G'][2,1:,j].sum()/o['N'])/(s.R[2,1:,j].sum()/s.NR)),2) for j in(0,1)] for k,o in sorted(s.S.items())}
