# A TOOL, not part of the game: what his cloth goes by - the same numbers, in
# the same order, as clothMoves.ts clothOn works out (see ref.py).
import numpy as np
# What the cloth goes by, from his bones (his frame, feet) and where he is.
BN=['pelvis','spine1','spine2','spine3','spine4','chest','neck1','neck2','head','shoulderR','shoulderL','upperR','upperL','foreR','foreL','handR','handL','thighR','thighL','shinR','shinL','footR','footL']
I={n:i for i,n in enumerate(BN)}
TAUS=(0.07,0.2)
def world(p,hd):
	c,n=np.cos(hd[:,7]),np.sin(hd[:,7])
	return np.stack([p[:,0]*c+p[:,1]*n+hd[:,4],-p[:,0]*n+p[:,1]*c-hd[:,5],p[:,2]+hd[:,6]],1)
def turnin(d,hd):
	c,n=np.cos(hd[:,7]),np.sin(hd[:,7])
	return np.stack([d[:,0]*c-d[:,1]*n,d[:,0]*n+d[:,1]*c,d[:,2]],1)
def feats(B,hd,H,dt=1/60):
	"""B frames x bones x 14 (ax rad h a f s) of one run: frames x features."""
	ax=lambda n:(B[:,I[n],5:8],B[:,I[n],8:11],B[:,I[n],11:14])
	def into(v,n): a,f,s=ax(n); return np.stack([(v*a).sum(1),(v*f).sum(1),(v*s).sum(1)],1)
	F=[]
	P=ax('pelvis'); C=ax('chest')
	F.append(np.stack([P[0][:,2],P[1][:,2],P[2][:,2]],1))
	for t in ('thighR','thighL'):
		a,f,s=ax(t); F+= [into(a,'pelvis'),into(f,'pelvis')]
	F+=[into(C[0],'pelvis'),into(C[1],'pelvis'),np.stack([C[0][:,2],C[1][:,2],C[2][:,2]],1)]
	for t in ('upperR','upperL'): F.append(into(ax(t)[0],'chest'))
	pts=[B[:,I['pelvis'],2:5],B[:,I['shinR'],2:5],B[:,I['shinL'],2:5],B[:,I['chest'],2:5]]
	for p in pts:
		W=world(p,hd)/H
		for tau in TAUS:
			k=1-np.exp(-dt/tau); e1=W[0].copy(); e2=W[0].copy(); L=np.zeros_like(W); A=np.zeros_like(W)
			for i in range(len(W)):
				e1+=(W[i]-e1)*k; e2+=(e1-e2)*k
				L[i]=W[i]-e1; A[i]=W[i]-2*e1+e2
			F+=[turnin(L,hd)*4,turnin(A,hd)*8]
	return np.concatenate(F,1).astype(np.float32)
