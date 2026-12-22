# planes.py <part> <parts>
#
# A TOOL, not part of the game: his skin by each point of the cloth, every
# third frame kept - how far off it that point is as the uniform is baked, and
# which way is out, turned back with it - for tune.py. -> planes_<part>.npz
import os,sys; sys.path.insert(0,os.path.dirname(os.path.abspath(__file__)))
from lift import *
part,parts=int(sys.argv[1]),int(sys.argv[2])
w=Wearer(TALL); m=w.m; H=w.H; fs=sorted(glob.glob(LAB+'/hung/*.npz'))
out={}
for k in range(part,len(fs),parts):
	d=np.load(fs[k]); B=d['bones'][::2]; A={g:np.zeros((30,G.n,4),np.float16) for g,G in w.g.items()}
	for q in range(30):
		f=q*3+k%3; o,_=w.posed(B[f]); N=normals(o,w.skinT)
		for g,G in w.g.items():
			X=d[g][f].astype(np.float64); ci=np.zeros((G.n,3),np.int64); cw=np.zeros((G.n,3)); near3(X,G.cand,G.cs,o,N,ci,cw)
			nn=(N[ci]*cw[:,:,None]).sum(1); nn/=np.linalg.norm(nn,axis=1,keepdims=True)+1e-9; s=(o[ci]*cw[:,:,None]).sum(1)
			Y=np.zeros((G.n,3)); R=np.zeros((G.n,3,3)); T3=np.zeros((G.n,3)); carry(B[f],m.RF,H,m.start,m.bone,m.w,m.local,G.gi,Y,R,T3)
			A[g][q,:,:3]=np.einsum('nij,ni->nj',R,nn); A[g][q,:,3]=((o[G.gi]-s)*nn).sum(1)/H
	out[k]=A
np.savez(f'{LAB}/planes_{part}.npz',ks=np.array(sorted(out)),**{g:np.concatenate([out[k][g] for k in sorted(out)]) for g in ('jersey','shorts')})
