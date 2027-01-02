# touches.py CKPT MINUTES [ema|net] : ball.h's costs (MID, LAST, LAST3, GIVE, ALONE) fitted so that the touches of whole plays, as laid, are as long as the NBA's, on games it is not tested on:
#   those between two passes, the shooter's last before a three, and his last before any other shot (one cost for both let him shoot threes too soon after the catch, before his man was back at him).
#   For it ball.h as a library whose costs can be set: gcc -O3 -shared -fPIC -DC_= -o ballv.so ballpy.c; again after any change of the network. 8 minutes.
import sys,os; A_=sys.argv[1:]; sys.argv=['x','a','b','1']; os.environ['BALL']='./ballv.so'; import ctypes,time,sums
from adv import *; from gen2 import load
SO=sums._B; rng=np.random.default_rng(int(os.environ.get('SEED',5))); D=Data(S+'/all.npz',val=12); z=D.Z; k=z['kind']; off=np.arange(10)<5
T=np.nonzero((k<4)&(z['e']-z['a']>35)&(z['e']-z['a']<240)&~z['test'])[0]; T=rng.permutation(T)[:3000]
Q=[D.one(i,min(int(D.got[i] if D.got[i]>=0 else z['a'][i])+2,int(z['e'][i])-25),rng,drop=False,flip=False,rule=True) for i in T]
for q in Q: q['tid'][:]=30
net=load(A_[0],A_[2] if len(A_)>2 else 'ema'); bn=[1,2,3,4,5,6,7,9,11,13,1000]; H=lambda v:np.histogram(v,bn)[0].astype(float)
def segs(h):
    d=np.r_[0,np.nonzero(np.diff(h))[0]+1,len(h)]; return [(h[a],a,b) for a,b in zip(d[:-1],d[1:]) if h[a]>=0]
def look(x,h,b):
    m=[[],[],[]]; kn=(b['known']|b['pad']).numpy().sum(1); ps=fr=0
    for j in range(len(h)):
        q=h[j,max(kn[j]-1,0):,:5]; g=np.where(q.max(1)>0,q.argmax(1),-1); s=segs(g); ps+=len(s)-1; fr+=len(g)
        if len(s)<2: m[1+int(b['G'][j,3]>0)].append(999); continue
        m[0]+=[b_-a for _,a,b_ in s[1:-1]]; m[1+int(b['G'][j,3]>0)].append(s[-1][2]-s[-1][1])
    return [H([v for v in q if v<999]) for q in m]+[np.array([ps,fr,sum(v>=999 for q in m for v in q),len(h)],float)]
ex=lambda w:[w[0],w[1],w[2],w[3],w[4],w[5],w[6],w[6],w[7],w[7],w[8],w[8],w[9]]; co=lambda a:np.array([a[i] for i in(0,1,2,3,4,5,6,8,10,12)],float)
get=lambda n:co(list((ctypes.c_float*13).in_dll(SO,n))); N=('MID','LAST','LAST3'); W=[get(n) for n in N]; val=lambda n:ctypes.c_float.in_dll(SO,n).value; G,A=val('GIVE'),val('ALONE')
def put():
    for n,w in zip(N,W):
        a=(ctypes.c_float*13).in_dll(SO,n)
        for i,v in enumerate(ex(w)): a[i]=float(v)
    ctypes.c_float.in_dll(SO,'GIVE').value=float(G); ctypes.c_float.in_dll(SO,'ALONE').value=float(A)
gen=torch.Generator().manual_seed(1); t0=time.time(); n=0; ac=None; ar=None; hist=[]; e=.004
while time.time()-t0<float(A_[1])*60:
    put(); I=rng.permutation(len(Q))[:384]; I=I[np.argsort([len(Q[i]['x']) for i in I])]; o=r=0
    for b0 in range(0,len(I),64):
        b=collate([Q[i] for i in I[b0:b0+64]])
        with torch.no_grad(): x,h=play(net,b,4,gen)
        a_=look(x,h[...,0].numpy(),b); c_=look(None,b['ball'][...,0].numpy(),b); o=a_ if o==0 else [u+v for u,v in zip(o,a_)]; r=c_ if r==0 else [u+v for u,v in zip(r,c_)]
    ac=o if ac is None else [.7*u+v for u,v in zip(ac,o)]; ar=r if ar is None else [.97*u+v for u,v in zip(ar,r)]; n+=1; eta=.5/(1+n/12)
    for i in range(3):
        p,t=ac[i]/ac[i].sum(),ar[i]/ar[i].sum(); d=eta*np.log((p+e)/(t+e)); W[i]=W[i]+d; W[i]-=W[i][-1]
    G+=5*eta*np.log(ac[3][0]/ac[3][1]*ar[3][1]/ar[3][0]); A+=6*eta*(ar[3][2]/ar[3][3]-ac[3][2]/ac[3][3]); hist.append((*[w.copy() for w in W],G,A))
    if n%5==0: print(n,f'{time.time()-t0:.0f}s passes/min {300*ac[3][0]/ac[3][1]:.2f} ({300*ar[3][0]/ar[3][1]:.2f}) none {ac[3][2]/ac[3][3]:.3f} ({ar[3][2]/ar[3][3]:.3f})',*['| '+q+' '+str((100*ac[i]/ac[i].sum()).round(0).astype(int).tolist())+' NBA '+str((100*ar[i]/ar[i].sum()).round(0).astype(int).tolist()) for i,q in enumerate(N)],flush=True)
h=hist[len(hist)//2:]; M=[np.mean([q[i] for q in h],0) for i in range(5)]; f=lambda v:'{'+','.join(f'{x:.2f}f' for x in ex(v))+'}'
print(f'C_ float BW=.8f,STAY=.06f,GIVE={M[3]:.2f}f,SELF=.81f,ALONE={M[4]:.2f}f;'); print(f'C_ float MID[13]={f(M[0])},LAST[13]={f(M[1])},LAST3[13]={f(M[2])};')
