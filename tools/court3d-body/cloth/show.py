# show.py <out.png> <run:frame:yaw:height:width,...> [model.pkl]
#
# A TOOL, not part of the game: a look at him in moments of the runs hung
# (hangall.py): as baked, as the cloth hung, as learned - one over another.
import pickle
import os,sys; sys.path.insert(0,os.path.dirname(os.path.abspath(__file__)))
from lift import *
from ras import shot
from PIL import Image
class Drawn:
	def __init__(s,fit=LAB+'/tuned.pkl'):
		s.w=Wearer(TALL); s.D=pickle.load(open(fit,'rb')); m=s.m=s.w.m
		uni=np.isin(m.wear,(0,2,5)); s.T=m.tris[uni]; g=m.garb[s.T[:,0]]
		s.col=np.where((g==16)[:,None],(235,235,235),np.where((g==17)[:,None],(200,60,60),np.where((g==18)[:,None],(90,200,90),(150,100,70))))
	def coefs(s,F):
		D=s.D; x=(np.clip(F,D['lo'],D['hi'])-D['mu'])/D['sd']
		for k,(W,b) in enumerate(D['net']): x=x@W.T+b; x=np.tanh(x) if k<2 else x
		return x
	def on(s,o,Bf,x):
		m=s.m; H=s.w.H; L=o.copy()
		for g,G in s.w.g.items():
			M=s.D['M'][g]; K=len(M['V']); p=np.clip(x[M['at']:M['at']+K]*np.sqrt(G.n)/H,M['Gmin'],M['Gmax']); mv=(np.r_[1,p]@M['W']).reshape(-1,3)*H
			Y=np.zeros((G.n,3)); R=np.zeros((G.n,3,3)); T3=np.zeros((G.n,3)); carry(Bf,m.RF,H,m.start,m.bone,m.w,m.local,G.gi,Y,R,T3); L[G.gi]=o[G.gi]+np.einsum('nij,nj->ni',R,mv)
		return L
if __name__=='__main__':
	d_=Drawn(*sys.argv[3:4]); w=d_.w; H=w.H; fs=sorted(glob.glob(LAB+'/hung/*.npz')); ims=[]
	for c in sys.argv[2].split(','):
		k,f,y,cz,ww=c.split(':'); k,f=int(k),int(f); d=np.load(fs[k]); Bf=d['bones'][f*2]; o,q=w.posed(Bf); F=feats(d['bones'],d['head'],H)[::2]; x=d_.coefs(F[f:f+1])[0]
		S=o.copy(); 
		for g,G in w.g.items(): S[G.gi]=d[g][f]
		L=d_.on(o,Bf,x); fl=o[:,2].min()
		ims.append(np.concatenate([shot(A,d_.T,d_.col,float(y),at=(0,0,fl+float(cz)),w=float(ww),W=480,Hh=480)[0] for A in (o,S,L)],0))
	Image.fromarray(np.concatenate(ims,1)).save(sys.argv[1])
