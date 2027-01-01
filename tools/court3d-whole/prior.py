# prior.py : the plainest men there are: how one goes on by himself (pace wearing off, a drift to where his kind stand), and one who guards him (toward the place between him and the rim, at his pace);
# fitted so that, let go with pushes at random, they are as far from where they began, and from each other, as the NBA's after any time. What the net lays is what men do beyond that.
import sys; sys.path.insert(0,'./t')
import numpy as np,torch,json,time
from wm import Data
torch.manual_seed(0); D=Data(); rng=np.random.default_rng(5); L=(D.Z['e']-D.Z['a']); C=[i for i in D.trip if L[i]>40]; C=rng.choice(C,1500,replace=False); R=[D.one(i,D.start(i,rng) if rng.random()<.5 else int(D.Z['a'][i])+int(rng.integers(0,8)),rng,drop=False) for i in C]
H=75; X=torch.full((len(R),H+2,10,2),float('nan')); pc=torch.zeros(len(R),10)
for j,r in enumerate(R): n=int((~r['known']).sum()); k=int(r['known'].sum()); q=torch.from_numpy(r['x'][k-2:k+min(n,H)]); X[j,:len(q)]=q; pc[j]=torch.from_numpy(r['A'][:,1])
ok=~X[:,2:,0,0].isnan(); X0=torch.nan_to_num(X); RIM=torch.tensor([5.25,25.]); print('trips',len(R),'alive at 5,10,15 s',[int(ok[:,k].sum()) for k in(24,49,74)],flush=True)
P=dict(fo=[.87,.87],ko=[-4.6,-4.6],hx=[24.,0.],hp=[0.,0.],so=[-1.4,-1.4],fd=[.7,.7],kd=[-2.5,-2.5],g=[.25,.25],kv=[.1,.1],sd=[-1.4,-1.4],ro=[.6,.6],rd=[.6,.6]); P={k:torch.nn.Parameter(torch.tensor(v)) for k,v in P.items()}; P0=json.load(open('./prior.json')); [P[k].data.copy_(torch.tensor(P0[k])-(.9 if k in('so','sd') and 'ro' not in P0 else 0)) for k in P0]
def step(a,b,P,pc):                # a two before, b one before -> where he is next with no push (B,10,2)
    o0,o,d0,d=a[:,:5],b[:,:5],a[:,5:],b[:,5:]; h=torch.stack([P['hx'][0]+P['hp'][0]*pc[:,:5],torch.full_like(pc[:,:5],25.)],-1); no=o+P['fo']*(o-o0)-torch.exp(P['ko'])*(o-h); at=o+P['g']*(RIM-o); nd=d+P['fd']*(d-d0)-torch.exp(P['kd'])*(d-at)+P['kv']*(o-o0); return torch.cat([no,nd],1)
def imp(P,H):                      # what one push does after: (H,2) his own (off), his own (def), on the man guarding him
    z=torch.zeros(2,1,10,2); a,b=z.clone(),z.clone(); s=torch.exp(torch.cat([P['so'][None],P['sd'][None]])); RR=[]; f=lambda x,y,q:step(x,y,q,torch.zeros(1,10)); c=f(torch.zeros(1,10,2),torch.zeros(1,10,2),P)
    oo=[torch.zeros(2),s[0]]; dd=[torch.zeros(2),s[1]]; do=[torch.zeros(2),torch.zeros(2)]; ko,kd=torch.exp(P['ko']),torch.exp(P['kd'])
    for _ in range(H-1): oo.append(oo[-1]+P['fo']*(oo[-1]-oo[-2])-ko*oo[-1]); do.append(do[-1]+P['fd']*(do[-1]-do[-2])-kd*(do[-1]-(1-P['g'])*oo[-2])+P['kv']*(oo[-2]-oo[-3] if len(oo)>2 else 0*oo[-2])); dd.append(dd[-1]+P['fd']*(dd[-1]-dd[-2])-kd*dd[-1])
    i=torch.arange(H)[:,None]; D=(torch.arange(H)[:,None]-torch.arange(H)[None]); fl=lambda r,v:torch.stack([torch.where(D>=0,r[c]**D.clamp(min=0),torch.zeros(()))@v[:,c] for c in(0,1)],1)      # (a push lasts a little: comes on and goes off)
    return fl(P['ro'],torch.stack(oo[1:])),fl(P['rd'],torch.stack(dd[1:])),fl(P['ro'],torch.stack(do[1:]))
def base(P,H):
    a,b=X0[:,0],X0[:,1]; out=[]
    for _ in range(H): c=step(a,b,P,pc); out.append(c); a,b=b,c
    return torch.stack(out,1)
HZ=[0,1,2,3,5,8,12,18,25,35,50,70]
if __name__=='__main__':
    opt=torch.optim.Adam(P.values(),lr=.04); t0=time.time()
    for it in range(330):
        B=base(P,71); oo,dd,do=imp(P,71); r=(X0[:,2:73]-B); vo=(oo**2).cumsum(0); vd=(dd**2+do**2).cumsum(0); vr=(dd**2+(do-oo)**2).cumsum(0); l=0.
        for h in HZ:
            m=ok[:,h]; a=r[m,h]; q=a[:,5:]-a[:,:5]
            for w,v,e in((1,vo[h],a[:,:5]),(1,vd[h],a[:,5:]),(3,vr[h],q)): l=l+w*(.5*torch.log(v)+(e**2).mean((0,1))/(2*v)).sum()
        opt.zero_grad(); l.backward(); opt.step(); 
        if it==250: opt.param_groups[0]['lr']=.01
    print(f'{time.time()-t0:.0f}s loss',l.item(),{k:[round(x,4) for x in v.tolist()] for k,v in P.items()}); f=lambda v:[round(x,1) for x in v.tolist()]
    with torch.no_grad():
        print('horizon s',[round((h+1)*.2,1) for h in HZ])
        for c in(0,1):
            for nm,v,e in(('own',vo,r[:,:,:5]),('guard',vd,r[:,:,5:]),('guard to man',vr,r[:,:,5:]-r[:,:,:5])): print('xy'[c],f'{nm:13s} pushed',f(v[HZ,c].sqrt()),'NBA',[round(e[ok[:,h],h][:,:,c].square().mean().sqrt().item(),1) for h in HZ])
    json.dump({k:v.tolist() for k,v in P.items()},open('./prior.json','w'))
