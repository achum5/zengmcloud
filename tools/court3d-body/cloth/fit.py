# fit.py <ways of his shorts> <of his jersey> <hidden> [all]
#
# A TOOL, not part of the game: how his cloth moves, learned. Each garment's
# moves (lift.py) kept as so many ways it goes at once (those that say most of
# it), and a small net told how much of each from how he is posed and moving
# (feats.py); then the ways fitted again to what the net says. One run in
# seven kept out to try it on, unless `all`. -> model.pkl
import os,sys; sys.path.insert(0,os.path.dirname(os.path.abspath(__file__)))
from lift import *
import torch,time,pickle
torch.set_num_threads(4); torch.manual_seed(0); np.random.seed(0)
KS,KJ,HID=int(sys.argv[1]),int(sys.argv[2]),int(sys.argv[3]); ALL=len(sys.argv)>4
t0=time.time()
if os.path.exists(LAB+'/lift.npz'):
	d=np.load(LAB+'/lift.npz'); F,run=d['F'],d['run']; O={g:(d[g],d[g+'n'],d[g+'u']) for g in ('jersey','shorts')}; w=Wearer(TALL)
else:
	w,F,B,run,O=load(); np.savez(LAB+'/lift.npz',F=F,run=run,B=B,**{g:o[0] for g,o in O.items()},**{g+'n':o[1] for g,o in O.items()},**{g+'u':o[2] for g,o in O.items()})
test=(run//2)%7==3; tr=np.ones(len(F),bool) if ALL else ~test; ti=np.where(tr)[0]; H=w.H; print('loaded',len(F),round(time.time()-t0,1))
mu,sd=F[tr].mean(0),F[tr].std(0)+1e-3; lo,hi=np.percentile(F[tr],0.2,0),np.percentile(F[tr],99.8,0); Fc=np.clip(F,lo,hi); x=torch.tensor(((Fc-mu)/sd).astype(np.float32))
M={}; C=[]
for g,K in (('shorts',KS),('jersey',KJ)):
	r,no,u=O[g]; n=r.shape[1]; R=r.reshape(len(r),-1); mean=R[tr].mean(0); A=(R[tr]-mean)[::3]; S,V=svd(A,K+20,3); V=V[:K]; c=(R-mean)@V.T; M[g]=dict(mean=mean,V=V,n=n); C.append(c/np.sqrt(n)*H)
Y=torch.tensor(np.concatenate(C,1).astype(np.float32)); wt=torch.tensor(np.r_[np.ones(KS),np.full(KJ,1.7)].astype(np.float32))
net=torch.nn.Sequential(torch.nn.Linear(x.shape[1],HID),torch.nn.Tanh(),torch.nn.Linear(HID,HID),torch.nn.Tanh(),torch.nn.Linear(HID,KS+KJ))
st=9000; opt=torch.optim.AdamW(net.parameters(),2e-3,weight_decay=2e-2); sch=torch.optim.lr_scheduler.OneCycleLR(opt,6e-3,total_steps=st)
for s in range(st):
	i=torch.tensor(ti[np.random.randint(0,len(ti),768)]); loss=(((net(x[i]+0.04*torch.randn(768,x.shape[1]))-Y[i])*wt)**2).sum(1).mean(); opt.zero_grad(); loss.backward(); opt.step(); sch.step()
with torch.no_grad(): P=net(x).numpy()
print('net',round(time.time()-t0,1))
# what is drawn, fitted again to what the net says
off=0
for g,K in (('shorts',KS),('jersey',KJ)):
	r,no,u=O[g]; n=r.shape[1]; m_=M[g]; p=P[:,off:off+K]*np.sqrt(n)/H; off+=K; m_['at']=off-K
	G1=np.concatenate([np.ones((len(p),1),np.float32),p],1).astype(np.float64); Gt=G1[ti]
	AtA=Gt.T@Gt; lam=np.eye(K+1)*1e-6*np.trace(AtA)/(K+1); lam[0,0]=0
	W=np.linalg.solve(AtA+lam,Gt.T@r.reshape(len(r),-1)[ti]); 
	g_=w.g[g]; n0=rest_n=None
	Nn=no.reshape(len(no),-1)[ti].astype(np.float64); WN=np.linalg.solve(AtA+lam,Gt.T@Nn)
	Rt=r.reshape(len(r),-1)
	def err(q,sel): 
		e=0.;c=0
		for k in range(0,len(sel),4000): i=sel[k:k+4000]; e+=((Rt[i]-q[i]@W)**2).sum(); c+=len(i)
		return np.sqrt(e/c/n)*H
	te=np.where(test)[0]; e0=np.sqrt(((Rt[te]-m_['mean']-p[te]@m_['V'])**2).sum()/len(te)/n)*H; fl=Rt[te]-m_['mean']; fl=np.sqrt(((fl-(fl@m_['V'].T)@m_['V'])**2).sum()/len(te)/n)*H
	print(g,K,'floor',fl.round(4),'net',e0.round(4),'refit train',err(G1,ti[::5]).round(4),'test',err(G1,te).round(4),'no move',np.sqrt((Rt[te]**2).sum()/len(te)/n).round(4)*H)
	m_.update(W=W,WN=WN,P=p,Gmin=np.percentile(p[ti],0.1,0),Gmax=np.percentile(p[ti],99.9,0))
pickle.dump(dict(M=M,mu=mu,sd=sd,lo=lo,hi=hi,net=[(l.weight.detach().numpy(),l.bias.detach().numpy()) for l in net if hasattr(l,'weight')],KS=KS,KJ=KJ,run=run,H=H),open(LAB+'/model.pkl','wb')); print('done',round(time.time()-t0,1))
