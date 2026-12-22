# ref.py <model.pkl> <hung/run.npz>
#
# A TOOL, not part of the game: what clothMoves.test.ts holds the game's own
# working-out to - a pose, and how much of each way he is in stood in it and a
# second into running (its STILL and RUNNING).
import json
import os,sys; sys.path.insert(0,os.path.dirname(os.path.abspath(__file__)))
from show import *
from feats import I
d_=Drawn(sys.argv[1]); H=d_.w.H; d=np.load(sys.argv[2]); Bf=d['bones'][100]
names=['pelvis','chest','thighR','thighL','shinR','shinL','upperR','upperL']
order=['jersey','shorts']
def out(F):
	x=d_.coefs(F[-1:])[0]; o=[]
	for g in order:
		M=d_.D['M'][g]; K=len(M['V']); G=d_.w.g[g]; o+=[1.0]+np.clip(x[M['at']:M['at']+K]*np.sqrt(G.n)/H,M['Gmin'],M['Gmax']).tolist()
	return [round(v,4) for v in o]
B=np.repeat(np.round(Bf,4)[None],61,0); hd=np.zeros((61,8)); hd[:,7]=.7
still=out(feats(B,hd,H))
run=hd.copy(); s=18/60*np.arange(61); run[:,4]=s*np.cos(.7); run[:,5]=s*np.sin(.7)
r=out(feats(B,run,H))
print(json.dumps(dict(H=H,bones={n:np.round(B[0,I[n],2:],4).tolist() for n in names},still=still,running=r)))
