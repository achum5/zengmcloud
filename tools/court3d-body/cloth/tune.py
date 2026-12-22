# tune.py <in> <out> <steps> <weight> [all]
#
# A TOOL, not part of the game: the net and the ways (fit.py) together, made
# to keep out of his skin (planes.py) as well as go as the cloth went - and
# where they are off it, points side by side off it alike: one off this way
# and the next that, and there was a flap or a slit in it where his legs part.
import os,sys; sys.path.insert(0,os.path.dirname(os.path.abspath(__file__)))
from lift import *
import torch,time,pickle
inn,outp,steps,lam=sys.argv[1],sys.argv[2],int(sys.argv[3]),float(sys.argv[4]); t0=time.time()
torch.set_num_threads(2); torch.manual_seed(1); np.random.seed(1)
D=pickle.load(open(inn,'rb')); H=D['H']; L=np.load(LAB+'/lift.npz',mmap_mode=None); F=L['F'].astype(np.float32); run=L['run']; test=(run//2)%7==3
w=Wearer(H)
ks=[];pl={'jersey':[],'shorts':[]}
for p in range(4):
	d=np.load(f'{LAB}/planes_{p}.npz'); ks.append(d['ks'])
	for g in pl: pl[g].append(d[g])
ks=np.concatenate(ks); pl={g:np.concatenate(v) for g,v in pl.items()}; fi=np.concatenate([k*90+np.arange(30)*3+k%3 for k in ks])
x=torch.tensor(((np.clip(F[fi],D['lo'],D['hi'])-D['mu'])/D['sd']).astype(np.float32)); te=test[fi]; tr=np.where(~te)[0] if len(sys.argv)<6 else np.arange(len(fi)); tei=np.where(te)[0][::2]
net=[(torch.tensor(W.astype(np.float32),requires_grad=True),torch.tensor(b.astype(np.float32),requires_grad=True)) for W,b in D['net']]
def go(z):
	for k,(W,b) in enumerate(net): z=z@W.T+b; z=torch.tanh(z) if k<2 else z
	return z
T={};Pn={};WW={};CL={};U={};ED={}; ALIKE=6
for g,G in w.g.items():
	T[g]=torch.tensor(L[g][fi].reshape(len(fi),-1)*H); Pn[g]=torch.tensor(pl[g].astype(np.float32)); WW[g]=torch.tensor((D['M'][g]['W']*H).astype(np.float32),requires_grad=True)
	e=G.E[np.isin(G.E,np.unique(G.T)).all(1)]; far=np.linalg.norm(G.made[e[:,0]]-G.made[e[:,1]],axis=1); ED[g]=(torch.tensor(e[:,0]),torch.tensor(e[:,1]),torch.tensor((0.02/np.maximum(far,0.004)).astype(np.float32)))
	u=L[g+'u']; made=G.made[:,2]; U[g]=torch.tensor(u.astype(np.float32)); CL[g]=torch.tensor((np.minimum(G.clear,0.03)*0.75).astype(np.float32))
print('in',round(time.time()-t0,1))
def parts(i,z):
	c=go(z); r={}
	for g,G in w.g.items():
		M=D['M'][g]; K=len(M['V']); p=c[:,M['at']:M['at']+K]*(np.sqrt(G.n)/H); mv=torch.cat([torch.ones(len(p),1),p],1)@WW[g]; q=Pn[g][i]; s=(mv.reshape(len(p),-1,3)*q[:,:,:3]).sum(2)+q[:,:,3]*H
		d=(mv-T[g][i]).reshape(len(p),-1,3); a,b,k=ED[g]; r[g]=((d**2).sum(2).mean(),(torch.relu(CL[g]-s)*U[g]),s,(((d[:,a]-d[:,b])**2).sum(2)*k).mean())
	return r
def report():
	with torch.no_grad():
		r=parts(tei,x[tei]); return ' '.join(f"{g}: rms {float(a)**.5:.4f} in him {float((s<0).float().mean())*100:.2f}% deeper .03ft {float((s<-.03).float().mean())*100:.2f}% unlike {float(al)**.5:.4f}" for g,(a,b,s,al) in r.items())
with torch.no_grad():
	for g in T:
		s=((T[g][tei].reshape(len(tei),-1,3)*Pn[g][tei][:,:,:3]).sum(2)+Pn[g][tei][:,:,3]*H); print('sim',g,'in him %.2f%%'%(float((s<0).float().mean())*100))
print('before',report())
ps=[p for l in net for p in l]; opt=torch.optim.Adam([dict(params=ps,lr=3e-3),dict(params=list(WW.values()),lr=6e-4)]); sch=torch.optim.lr_scheduler.CosineAnnealingLR(opt,steps)
for s in range(steps):
	i=tr[np.random.randint(0,len(tr),48)]; r=parts(i,x[i]+0.03*torch.randn(48,x.shape[1])); loss=0
	for g,k in (('shorts',1.),('jersey',3.)): loss=loss+k*(r[g][0]+lam*(r[g][1]**2).mean()+ALIKE*r[g][3])
	opt.zero_grad(); loss.backward(); opt.step(); sch.step()
print('after',report(),round(time.time()-t0,1))
D['net']=[(W.detach().numpy(),b.detach().numpy()) for W,b in net]
xa=torch.tensor(((np.clip(F,D['lo'],D['hi'])-D['mu'])/D['sd']).astype(np.float32))
with torch.no_grad(): P=go(xa).numpy()
for g,G in w.g.items():
	M=D['M'][g]; K=len(M['V']); p=P[:,M['at']:M['at']+K]*np.sqrt(G.n)/H; M['P']=p; M['W']=WW[g].detach().numpy().astype(np.float64)/H; M['Gmin']=np.percentile(p,0.1,0); M['Gmax']=np.percentile(p,99.9,0)
	G1=np.c_[np.ones(len(p)),p][::3].astype(np.float64); A=G1.T@G1; M['WN']=np.linalg.solve(A+np.eye(K+1)*1e-6*np.trace(A)/(K+1),G1.T@L[g+'n'][::3].reshape(len(G1),-1).astype(np.float64))
pickle.dump(D,open(outp,'wb')); print('done',round(time.time()-t0,1))
