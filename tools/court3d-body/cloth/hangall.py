# hangall.py <tape> <out> <part> <parts>
#
# Every run of a tape (bones.test.ts: three seconds of a man at 60 a second)
# through the cloth, and the same run mirrored; every other frame kept.
import os,sys; sys.path.insert(0,os.path.dirname(os.path.abspath(__file__)))
from hang import *
from feats import world
path,out,part,parts=sys.argv[1],sys.argv[2],int(sys.argv[3]),int(sys.argv[4])
j,h,b=tape(path); w=Wearer(j['H'],dict(torso=b[0,0,0])); m=w.m; NR=len(h)//180
names=j['bones'][:23]; swap=[names.index(n[:-1]+{'R':'L','L':'R'}[n[-1]]) if n[-1] in 'RL' else i for i,n in enumerate(names)]
def mirror(h,b):
	h=h.copy(); h[:,5]*=-1; h[:,7]*=-1
	b=b[:,swap].copy()
	for k in (2,5,8): b[:,:,k+1]*=-1
	b[:,:,11]*=-1; b[:,:,13]*=-1
	return h,b
SM={k:smoother(G,np.zeros(G.n),4) for k,G in w.g.items()}
res={}
for r in range(NR*2):
	if r%parts!=part: continue
	s=slice((r//2)*180,(r//2)*180+180); H1,B1=h[s],b[s]
	# A run with a cut in it (moved more than a stride in a frame) is left out.
	# (And one where his hips are all at once going another way, faster than
	# any man's do - feet a second, one frame to the next: his cloth flies.)
	mv=np.abs(np.diff(H1[:,4:6],axis=0)).max(); hips=np.linalg.norm(np.diff(world(B1[:,0,2:5],H1),2,axis=0),axis=1).max()*60
	if mv>1.2 or hips>15 or B1[:,9:15,0].max()>1.6: print('skip',r,mv.round(2)); continue
	if r%2: H1,B1=mirror(H1,B1)
	cl,bo=w.run(H1,B1,settle=45)
	J=np.stack([SM['jersey']@x for x in cl['jersey'][::2]]).astype(np.float32); S=np.stack([SM['shorts']@x for x in cl['shorts'][::2]]).astype(np.float32)
	np.savez(f'{out}_r{r:03d}.npz',jersey=J,shorts=S,head=H1,bones=B1,anim=np.array(j['anims'][int(H1[90,2])]))
