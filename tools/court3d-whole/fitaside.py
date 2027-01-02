# fitaside.py CKPT OUT [STEPS] : the step aside, fitted on what the net plays, to the NBA's (past.py): as little of it as does it
import sys; A_=sys.argv[1:]; sys.argv=['x','a','b','1']
import os; from adv import *; from gen2 import load; from aside import Aside; import past as P_
torch.manual_seed(5); D=Data(); net=load(A_[0]); rng=np.random.default_rng(5); ca=f'/tmp/as_{os.path.basename(A_[0])}.pth'; NB_=int(os.environ.get('NBT',70))
if not os.path.exists(ca):
    C=[]
    for k in range(NB_):
        c=D.batch(np.r_[rng.choice(D.trip,26),rng.choice(D.aft,6)],rng)
        x,h=play(net,c,4); C.append(dict(x=x,r=c['x'],h=(hard(h,x,c)[...,0]>0).float() if h.shape[-1]==2 else h,un=(~c['known']&~c['pad']),fix=(ends(c)[0]+c['hason']*(c['G'][:,11:14].sum(1)==0)[:,None]).clamp(max=1)))
        if k%10==0: print(k,c['x'].shape,flush=True)
    torch.save(C,ca)
C=torch.load(ca); U=lambda c:c['un'][:,:,None,None].float(); V=C[-len(C)//5:]; C=C[:-len(C)//5]
def tot(S,f): R=0;N=0; [(R:=R+a,N:=N+n) for a,n in (P_.past(f(c),U(c)) for c in S)]; return R/N
net_=Aside(); nn.init.normal_(net_.a.weight,std=.7); nn.init.normal_(net_.a.bias,std=.7); nn.init.normal_(net_.b.weight,std=.05); net_.b.bias.data=torch.tensor([.4,0.])
R=tot(C,lambda c:c['r']); RV=tot(V,lambda c:c['r']); G0=tot(V,lambda c:c['x']); op=torch.optim.Adam(net_.parameters(),lr=.01); W=P_.TW[:,None,None]*(R*3000/(R*3000+10)); LAM_=float(os.environ.get('LAMD','.02')); S=int(A_[2]) if len(A_)>2 else 400; G=None
for st in range(S):
    I=rng.choice(len(C),6,replace=False); g=0;n=0;pn=0;ne=0
    for k in I: c=C[k]; d,a=net_(c['x'],c['h'],c['un'],c['fix']); q,m=P_.past(c['x']+d,U(c)); g=g+q; n=n+m; pn=pn+(a**2).sum(); ne+=len(a)
    g=g/n; G=g.detach() if G is None else .9*G+.1*g.detach(); e=.5/3000; dl=((G+e).log()-(R+e).log()); l=(2*W*dl*g/(G+e)).sum()/W.sum()+LAM_*pn/ne; op.zero_grad(); l.backward(); nn.utils.clip_grad_norm_(net_.parameters(),1.); [x.update(lr=.01*min(1,2*(1-st/S))) for x in op.param_groups]; op.step()
    if st%50==0: print(st,'off',round(float((W*dl**2).sum()/W.sum()),4),'aside',round(float((pn/ne)**.5),3),flush=True)
rr=lambda a:[round(float(q),2) for q in a]
with torch.no_grad(): G1=tot(V,lambda c:c['x']+net_(c['x'],c['h'],c['un'],c['fix'])[0])
for w in(0,1):
    for v in range(3): print(('mates','opp')[w],('4-8','8-13','13+')[v],'NBA',rr(RV[:,v,w]*300),'| net x',rr((G0/RV)[:,v,w]),'| aside x',rr((G1/RV)[:,v,w]))
torch.save(net_.state_dict(),A_[1])
with torch.no_grad():
    Q=[net_(c['x'],c['h'],c['un'],c['fix']) for c in V]; ds=torch.cat([d[c['un']].square().sum(-1).sqrt().flatten() for (d,_),c in zip(Q,V)]); print('moved ft: mean',round(float(ds.mean()),3),'90%',round(float(ds[::7].quantile(.9)),2),'99%',round(float(ds[::7].quantile(.99)),2),'most',round(float(ds.max()),2)); ac=lambda x,c:((x[:,2:]-2*x[:,1:-1]+x[:,:-2]).square().sum(-1).sqrt()/.04)[c['un'][:,2:]].flatten()
    for nm,f in(('NBA',lambda c,d:c['r']),('net',lambda c,d:c['x']),('aside',lambda c,d:c['x']+d)): z=torch.cat([ac(f(c,d),c) for (d,_),c in zip(Q,V)]); print(nm,'push ft/s2 50,90,99%',[round(float(z[::7].quantile(p)),1) for p in(.5,.9,.99)])
