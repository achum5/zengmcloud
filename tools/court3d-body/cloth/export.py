# export.py <model.pkl> <clothMoves.data.ts>
#
# A TOOL, not part of the game: what was learned (tune.py) as the game has it:
# each way in bytes, the net in 16 bits, and what of the baked uniform it was
# learned on (clothMoves.ts clothKey, worked out the same).
import base64,pickle,re
import os,sys; sys.path.insert(0,os.path.dirname(os.path.abspath(__file__)))
from lift import *
D=pickle.load(open(sys.argv[1],'rb')); H=D['H']; WR=Wearer(H); m=WR.m; B=m.B
t=open(DATA).read(); g8=lambda n,d: np.frombuffer(base64.b64decode(re.search(r'\b'+n+r':\s*"([^"]*)"',t).group(1)),d)
counts,bone,weight,local=g8('counts',np.uint8),g8('bone',np.uint8),g8('weight',np.uint8),g8('local',np.int16); st=np.concatenate([[0],np.cumsum(counts.astype(int))])
G={}
for name,g in (('jersey',16),('shorts',17)):
	i=np.where(m.garb==g)[0]; G[name]=(g,i,len(i))
h=0x811c9dc5
def fnv(a):
	global h
	for v in a.astype(np.int64).tolist():
		h=((h^(v&0xff))*0x01000193)&0xffffffff; h=((h^((v>>8)&0xff))*0x01000193)&0xffffffff
for name,(g,a,n) in G.items():
	j=np.concatenate([np.arange(st[i],st[i+1]) for i in a]); fnv(counts[a]); fnv(bone[j]); fnv(weight[j]); fnv(local.reshape(-1,3)[j].reshape(-1))
key='%08x'%h
# (How a point slides along the cloth is where the weave went, not its shape:
# only as much of it kept as the points round it slid too, so a stripe or a
# number sewn on stays as straight as cloth has it. And his straps lie taut on
# his shoulders, `taut` of the way: there how far they stand up is what the
# points round them do too, not a ripple of each one's own - the trim over his
# shoulder was in steps by it - and the way they face with it.)
def slid(W,wd,T,n0,taut,WN,turns=20):
	import scipy.sparse as sp
	k=wd.max()+1; F=wd[T]; F=F[(F[:,0]!=F[:,1])&(F[:,1]!=F[:,2])&(F[:,0]!=F[:,2])]
	e=np.concatenate([F[:,[0,1]],F[:,[1,2]],F[:,[2,0]]]); lo=np.minimum(e[:,0],e[:,1]); hi=np.maximum(e[:,0],e[:,1]); u,c=np.unique(lo*k+hi,return_counts=True); a,b=u//k,u%k
	edge=np.zeros(k,bool); o=c==1; edge[a[o]]=edge[b[o]]=True; keep=o|~(edge[a]&edge[b])
	i=np.r_[a[keep],b[keep]]; j=np.r_[b[keep],a[keep]]; ok=~edge[i]|edge[j]; i,j=i[ok],j[ok]
	A=sp.csr_matrix((np.ones(len(i)),(i,j)),(k,k)); d=np.asarray(A.sum(1)).ravel(); d[d==0]=1; A=sp.diags(1/d)@A; lone=np.asarray(A.sum(1)).ravel()==0
	N=np.zeros((k,3)); np.add.at(N,wd,n0); N/=np.maximum(np.linalg.norm(N,axis=1,keepdims=True),1e-9)
	V=np.zeros((len(W),k,3)); V[:,wd]=W; up=(V*N).sum(2,keepdims=True)*N; S=V-up
	for w in range(len(V)):
		x=S[w]
		for _ in range(turns): y=A@x-x; y[lone]=0; x=x+.6*y
		S[w]=x-(x*N).sum(1,keepdims=True)*N
	tw=np.zeros((k,1)); tw[wd,0]=taut; Q=np.zeros_like(V); Q[:,wd]=WN; Q[0,wd]-=n0
	for X in (up,Q):
		for w in range(len(V)):
			x=X[w]
			for _ in range(turns): y=A@x-x; y[lone]=0; x=x+.6*y
			X[w]+=(x-X[w])*tw
	WN=Q[:,wd]; WN[0]+=n0
	print('slide kept',np.sqrt((S**2).sum()/((V-up)**2).sum()).round(3),'up',np.sqrt((up**2).sum()/(V**2).sum()).round(3))
	return (up+S)[:,wd],WN
order=[]; reach=[]; turn=[]; ways=[]; norms=[]; least=[]; most=[]; scale=[]; garm=[]
for name,(g,a,n) in G.items():
	M=D['M'][name]; K=len(M['V']); wd=WR.g[name].weld; W=M['W'].reshape(K+1,-1,3)[:,wd].reshape(K+1,-1); N=M['WN'].reshape(K+1,-1,3)[:,wd].reshape(K+1,-1)
	T=m.tris[(m.wear==2)&(m.garb[m.tris[:,0]]==g)]; full=np.zeros((m.N,3))
	for k in range(3): np.add.at(full,T[:,k],np.cross(m.P[T[:,1]]-m.P[T[:,0]],m.P[T[:,2]]-m.P[T[:,0]]))
	n0=full[a]; n0/=np.maximum(np.linalg.norm(n0,axis=1,keepdims=True),1e-12); c=m.P[a]; assert (n0[:,:2]*c[:,:2]).sum()>0
	inv=np.zeros(m.N,int); inv[a]=np.arange(n); taut=np.clip((c[:,2]-.665)/.035,0,1)*(name=='jersey'); taut*=taut*(3-2*taut); W,N=(x.reshape(K+1,-1) for x in slid(W.reshape(K+1,n,3),wd,inv[T],n0,taut,N.reshape(K+1,n,3)))
	u=np.zeros(m.N,bool); u[T]=True; u=u[a]
	N[0]-=n0.reshape(-1); N.reshape(K+1,-1,3)[:,~u]=0; W.reshape(K+1,-1,3)[:,~u]=0
	r=np.abs(W).max(1); q=(np.abs(N).max(1)/r).max(); reach+=r.tolist(); turn.append(q)
	w8=np.round(W/r[:,None]*127).astype(np.int8); n8=np.round(np.clip(N/(r[:,None]*q),-1,1)*127).astype(np.int8); ways.append(w8); norms.append(n8)
	P=M['P'][::7]; G1=np.c_[np.ones(len(P)),P]; e=np.sqrt((((G1*r)@(w8/127.)-G1@W)**2).mean()*3)*H; en=np.sqrt((((G1*r*q)@(n8/127.)-G1@N)**2).mean()*3)
	print(name,'ways',K+1,'steps cost ft',e.round(4),'normal',en.round(4),'turn',q.round(2)); order+=list(range(M['at'],M['at']+K)); scale+=[np.sqrt(n)/H]*K; least+=M['Gmin'].tolist(); most+=M['Gmax'].tolist(); garm.append(dict(garb=g,points=n,ways=K+1))
net=[(W.copy(),b.copy()) for W,b in D['net']]; W,b=net[-1]; net[-1]=(W[order]*np.array(scale)[:,None],b[order]*np.array(scale))
steps=[]; ws=[]; layers=[]
for W,b in net:
	A=np.c_[b,W]; s=np.abs(A).max()/32767; steps.append(s); ws.append(np.round(A/s).astype(np.int16).reshape(-1)); layers.append([W.shape[1],W.shape[0]])
b64=lambda a: base64.b64encode(a.tobytes()).decode()
f=lambda a,d=5: '['+', '.join(repr(float(f'%.{d}g'%v)) for v in a)+']'
out='''// HOW HIS JERSEY AND SHORTS GO AS CLOTH, LEARNED (see clothMoves.ts) from the
// two of them hung on him through real plays: tools/court3d-body/cloth.
// Do not edit: learn it again.
import type { ClothData } from "./clothMoves.ts";

export const CLOTH_DATA: ClothData = {
	key: "%s",
	garments: [%s],
	reach: %s,
	turn: %s,
	mid: %s,
	wide: %s,
	low: %s,
	high: %s,
	least: %s,
	most: %s,
	layers: [%s],
	weightStep: %s,
	weights: "%s",
	ways: "%s",
	normals: "%s",
};
'''%(key,', '.join('{ garb: %d, points: %d, ways: %d }'%(g['garb'],g['points'],g['ways']) for g in garm),f(reach),f(turn),f(D['mu']),f(D['sd']),f(D['lo']),f(D['hi']),f(least),f(most),', '.join(str(l) for l in layers),f(steps,8),b64(np.concatenate(ws)),b64(np.concatenate([w.reshape(-1) for w in ways])),b64(np.concatenate([w.reshape(-1) for w in norms])))
open(sys.argv[2],'w').write(out); print(key,len(out)//1024,'KB')
