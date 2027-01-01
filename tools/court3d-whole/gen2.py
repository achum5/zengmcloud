# gen2.py CKPT TAG [steps] [noise] [seed] [net|ema] : the 2,102 test trips by the second form
import sys,os,json,time,numpy as np,torch
from scipy.ndimage import gaussian_filter1d
from scipy.interpolate import CubicSpline
from wm import *
if len(sys.argv)<3: sys.argv+=['x']*(3-len(sys.argv))
ck,tag=sys.argv[1:3]; KP=sys.argv[3][1:] if len(sys.argv)>3 and sys.argv[3][0]=='k' else ''; steps=int(KP or (sys.argv[3] if len(sys.argv)>3 else 8)); noise=float(sys.argv[4]) if len(sys.argv)>4 else 1.; seed=int(sys.argv[5]) if len(sys.argv)>5 else 0
def load(ck,which='ema'): C=torch.load(ck); net=WM(d=C['d'],h=C['h'],L=C['L'],mlp=C['mlp']); net.load_state_dict(grow(C[which],net)); return net.eval()
PW=8.
def prep(w):
    st=w['start']; r=w['result']; n=w['n']; off=np.array([m['off'] for m in st['men']]); H=gaussian_filter1d(np.array(st['hist'])[::-1],.8,axis=0,mode='nearest'); o=np.nonzero(off)[0]; d=np.nonzero(~off)[0]
    pc=np.array([m['posc'] for m in st['men']]); _,b=lsa(np.minimum(np.hypot(*(H[-1][o][:,None]-H[-1][d][None]).transpose(2,0,1)),60)+PW*np.abs(pc[o][:,None]-pc[d][None])); od=np.r_[o,d[b]]; H=H[:,od]; T=n+20; idx=np.arange(T,-1,-2)[::-1]; kn=idx<=20; X=np.zeros((len(idx),10,2),np.float32); X[kn]=H[idx[kn]]; X[~kn]=H[-1]; ho=list(od).index(st['holder']); ball=-np.ones((len(idx),10,2),np.float32); ball[kn,ho]=1
    k=KN.index(r['kind']); act=list(od).index(r['shooter']); ast=list(od).index(r['ast']) if r['ast']>=0 else -1; sc=st['sc']-n/10; G=word(k,r['spot'],bool(r['made']),ast>=0,(~kn).sum()*.2,0,0,sc,0); G[18]=0; A=np.zeros((10,22),np.float32); A[:5,0]=1; A[:,1]=np.array([m['posc'] for m in st['men']])[od]-1; A[act,2]=1
    if ast>=0: A[ast,3]=1
    A[:,6:22]=np.array([st['men'][q]['rt'] for q in od]); return dict(x=X,ball=ball,known=kn,G=G,A=A,Q=np.r_[5:10,0:5],onat=np.zeros((10,2),np.float32),hason=np.zeros(10,bool),tid=np.array([30,30])),dict(od=od,H=H,idx=idx,n=n,s=act,sp=np.array(r['spot']))
def lay(y,hh,m):                   # back to tenths, in the men's own order; the shooter on his spot
    od,H,idx,n,s,sp=[m[k] for k in('od','H','idx','n','s','sp')]; l=len(idx); y=y[-l:].copy(); hh=hh[-l:]; e=y[-1,s]-sp; tt=(idx-20)/10; end=n/10; u=np.clip((tt-(end-min(2.5,end)))/min(2.5,end),0,1); y[:,s]-=(10*u**3-15*u**4+6*u**5)[:,None]*e; t=np.arange(n+1)/10; Z=np.zeros((n+1,10,2)); kn=idx<=20; tk=np.r_[tt[kn],0] if tt[kn][-1]<0 else tt[kn]; yk=np.concatenate([y[kn],H[-1:]]) if tt[kn][-1]<0 else y[kn]
    Z[:,od]=CubicSpline(np.r_[tk,tt[~kn]],np.concatenate([yk,y[~kn]]),axis=0)(t); a=hh[np.abs(tt[:,None]-t[None]).argmin(0)][:,:,0]; w=a.argmax(1); hol=[int(od[w[q]]) if a[q,w[q]]>0 else -1 for q in range(n+1)]; return Z,hol,np.hypot(*e)
GM=range(0,21,int(os.environ.get('EVG',1)))      # (EVG=4: every fourth of the 21, for a quick look)
if __name__=='__main__':
    if KP:
        sys.argv=['x','a','b','1']; from adv import play as PLAY; sys.argv=['x',ck,tag,'k'+KP]
    net=load(ck,os.environ.get('WHICH','ema')); gen=torch.Generator().manual_seed(seed); J=[(i,k,w) for i in GM for k,w in enumerate(json.load(open(f'{S}/nst/n{i:02d}.json')))]; Q=[prep(w) for *_,w in J]; order=np.argsort([len(q[0]['x']) for q in Q]); out={}; miss=[]; t0=time.time()
    for b in range(0,len(order),64):
        I=order[b:b+64]; B=collate([Q[i][0] for i in I]); x,h=PLAY(net,B,steps,gen) if KP else sample(net,B,steps,gen,noise,float(os.environ.get('POW',1))); x,h=x.numpy(),h.numpy()
        for j,i in enumerate(I): Z,hol,e=lay(x[j],h[j],Q[i][1]); miss.append(e); out[J[i][:2]]=dict(ok=True,xy=np.round(Z.reshape(len(Z),20),2).tolist(),h=hol)
    print(tag,'cpu',round(time.time()-t0,1),'s for',len(out),'trips; shooter off his spot by (ft) median/p90',np.percentile(miss,[50,90]).round(2),flush=True)
    for i in range(21): json.dump([out.get((i,k),dict(ok=False)) for a,k,_ in J if a==i],open(f'{S}/r/{tag}_n{i:02d}.json','w')) if i in GM else 0
