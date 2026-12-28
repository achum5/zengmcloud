# Usage: SHOTS=dir fit.py mate|off|on SECONDS OUT.pt [bends] [from.pt]
# A man's way learned whole: six tries at it, by how near they come to the one he
# took and how far apart they are (the energy score), in place and pace.
import sys,time,numpy as np,torch; from sees import load
torch.set_num_threads(1); who,secs,out=sys.argv[1],float(sys.argv[2]),sys.argv[3]; H=int(sys.argv[4]) if len(sys.argv)>4 else 36
torch.manual_seed(1); KN=np.array([0,.2,.4,.7,1.0,1.4,1.9,2.5,3.2,4.0]); K=len(KN); T=np.arange(41)/10.; NZ=3
def basis():
    fine=np.arange(0,4.0001,.005); hat=np.stack([np.interp(fine,KN,np.eye(K)[k]) for k in range(K)],1)
    vel=np.concatenate([np.zeros((1,K)),np.cumsum((hat[1:]+hat[:-1])/2*.005,0)]); pos=np.concatenate([np.zeros((1,K)),np.cumsum((vel[1:]+vel[:-1])/2*.005,0)])
    i=(T/.005).round().astype(int); return pos[i],vel[i]
BP,BV=[torch.tensor(b,dtype=torch.float32) for b in basis()]
X,L,ix,fl,ga,W,U,O=[torch.tensor(a) for a in load(who,False,(-2,-3,-4,-5,-6,-7,-8) if who=='shooter' else (0,1,2,3,4,5,6,7,8,9,10))]; ga=ga.numpy(); fl=fl.float()
gs=np.unique(ga); va=np.isin(ga,gs[::8]); tr=torch.tensor(np.nonzero(~va)[0]); vi=torch.tensor(np.nonzero(va)[0]); vi=vi[torch.randperm(len(vi))[:24000]]
G=torch.tensor([2,4,6,8,10,13,16,20,25,30,35]); gt=G/10.
class Net(torch.nn.Module):
    def __init__(s,f):
        super().__init__(); s.a=torch.nn.Linear(f+NZ,H); s.b=torch.nn.Linear(H,H); s.c=torch.nn.Linear(H,2*K); s.d=torch.nn.Linear(f+NZ,2*K); s.c.weight.data*=.3
    def forward(s,x,z):
        q=torch.cat([x,z],-1); h=torch.relu(s.a(q)); h=torch.relu(s.b(h)); return ((s.c(h)+s.d(q))*10).reshape(*q.shape[:-1],2,K)
net=Net(X.shape[1]); opt=torch.optim.AdamW(net.parameters(),3e-3,weight_decay=1e-4); M=6; ps=.4+1.2*gt; vs=3.
if len(sys.argv)>5: net.load_state_dict(torch.load(sys.argv[5]))
def score(i,m=M):
    x=X[i][None].expand(m,-1,-1); z=torch.randn(m,len(i),NZ); a=net(x,z); f=torch.stack([torch.ones(len(i)),fl[i]],1); s=10-L[i]
    fr=(s[:,None]+G[None]); inn=fr<=40; fr=fr.clamp(max=40); q0=ix[i]
    P=W[q0,s]*f; V=U[q0,s]*f; w=W[q0[:,None],fr]*f[:,None]; u=U[q0[:,None],fr]*f[:,None]; ok=(O[q0[:,None],fr]&inn)[None,...,None]
    p=P[None,:,None]+V[None,:,None]*gt[:,None]+torch.einsum('mnck,tk->mntc',a,BP[G]); v=V[None,:,None]+torch.einsum('mnck,tk->mntc',a,BV[G])
    q=torch.cat([(p-w[None])/ps[:,None],(v-u[None])/vs],-1)*ok
    def nm(d): return torch.sqrt((d[...,:2]**2).sum(-1)+1e-6).mean(-1)+.7*torch.sqrt((d[...,2:]**2).sum(-1)+1e-6).mean(-1)+torch.sqrt((d**2).sum((-1,-2))/len(G)+1e-6)
    e=nm(q).mean(0); pr=0
    for s in range(1,m): pr=pr+nm(q[s:]-q[:-s]).sum(0)
    return (e-pr/(m*(m-1))).mean(),(a**2).mean()
t0=time.time(); n=0; B=1024; print(who,len(tr),len(vi),X.shape,'loaded',flush=True)
def held():
    with torch.no_grad(): return np.mean([score(q,8)[0].item() for q in vi.split(4000)])
while time.time()-t0<secs:
    f=(time.time()-t0)/secs
    for g in opt.param_groups: g['lr']=3e-3*(1-f)+2e-5
    i=tr[torch.randint(len(tr),(B,))]; l,r=score(i); opt.zero_grad(); (l+2e-5*r).backward(); torch.nn.utils.clip_grad_norm_(net.parameters(),1.); opt.step(); n+=1
    if n%1000==0: print('%4d %.0fs train %.4f held out %.4f push %.1f'%(n,time.time()-t0,l.item(),held(),r.item()**.5),flush=True)
print(who,'end',n,'held out %.4f'%held()); torch.save(net.state_dict(),out)
