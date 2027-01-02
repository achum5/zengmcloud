# touches.py CKPT MINUTES : ball.h's costs fitted so that who has the ball, in whole plays as laid, goes as it does in the NBA's, on games it is not tested on (then passes.py for the others):
#   how long a man has it between two passes in the front court (MID; HELD for the longest), the shooter's last before a three and before any other shot (LAST, LAST3), plays with no pass
#   (ALONE), passes a minute (GIVE), how far they go (FAR), how near the nearest defender is to the way of them (LANE), how long they are in the air (LATE).
#   For it ball.h as a library whose costs can be set: gcc -O3 -shared -fPIC -DC_= -o ballv.so ballpy.c; again after any change of the network. 3 minutes: all match by the 20th round or so.
import sys,os; MIN_=float(sys.argv[2]); sys.argv=['x',sys.argv[1],'1100','./ballv.so']; os.environ['TEST']=os.environ.get('TEST','0')
from passes import *; SO=sums._B
bn=[1,2,3,4,5,6,7,9,11,13,1000]; Hh=lambda v:np.histogram(v,bn)[0].astype(float)
ex=lambda w:[w[0],w[1],w[2],w[3],w[4],w[5],w[6],w[6],w[7],w[7],w[8],w[8],w[9]]; co=lambda a:np.array([a[i] for i in(0,1,2,3,4,5,6,8,10,12)],float)
arr=lambda n,k:(ctypes.c_float*k).in_dll(SO,n); val=lambda n:ctypes.c_float.in_dll(SO,n)
N=('MID','LAST','LAST3'); W=[co(list(arr(n,13))) for n in N]; G,A,LT=val('GIVE').value,val('ALONE').value,val('LATE').value; HD=val('HELD').value; FA=np.array(list(arr('FAR',9)),float); LN=np.array(list(arr('LANE',12)),float)
def put():
    for n,w in zip(N,W):
        for i,v in enumerate(ex(w)): arr(n,13)[i]=float(v)
    for i,v in enumerate(FA): arr('FAR',9)[i]=float(v)
    for i,v in enumerate(LN): arr('LANE',12)[i]=float(v)
    val('GIVE').value=float(G); val('ALONE').value=float(A); val('LATE').value=float(LT); val('HELD').value=float(HD)
kf=lambda d:np.minimum(d/6,8)      # soft bins at the knots
def soft(v,n): i=np.minimum(v.astype(int),n-2); f=v-i; h=np.zeros(n); np.add.at(h,i,1-f); np.add.at(h,i+1,f); return h
def look(x,h,b):
    m=[[],[],[]]; kn=(b['known']|b['pad']).numpy().sum(1); ps=fr=0
    for j in range(len(h)):
        q=h[j,max(kn[j]-1,0):,:5]; g=np.where(q.max(1)>0,q.argmax(1),-1); s=segs(g); ps+=len(s)-1; fr+=len(g); t3=1+int(b['G'][j,3]>0)
        if len(s)<2: m[t3].append(999); continue
        X0=x[j,max(kn[j]-1,0):]; m[0]+=[b_-a for m_,a,b_ in s[1:-1] if X0[a:b_,m_,0].max()<47]; m[t3].append(s[-1][2]-s[-1][1])
    P,_,_=rows(x,h,b); P=np.array(P,float); P=P[(P[:,5]==0)]; d=P[:,0]; w=P[(d>=7)]; exp=.98*np.sqrt(d+.01); r=(d>=8)
    return [Hh([v for v in q if v<999]) for q in m]+[np.array([ps,fr,sum(v>=999 for q in m for v in q),len(h)],float),soft(kf(d),9),np.r_[soft(np.minimum(w[:,6],5),6),soft(np.minimum(w[:,7],5),6)],np.array([(P[r,3]-exp[r]).sum(),r.sum()]),np.array([float(sum(v for v in m[0] if v>12)-12*sum(v>12 for v in m[0])),float(sum(v>12 for v in m[0]))])]
gen=torch.Generator().manual_seed(1); t0=time.time(); n=0; ac=ar=None; hist=[]; e=.004; rng=np.random.default_rng(3)
while time.time()-t0<MIN_*60:
    put(); I=rng.permutation(len(Q))[:384]; I=I[np.argsort([len(Q[i]['x']) for i in I])]; o=r=0
    for b0 in range(0,len(I),64):
        b=collate([Q[i] for i in I[b0:b0+64]])
        with torch.no_grad(): x,h=play(net,b,4,gen)
        a_=look(x.numpy(),h[...,0].numpy(),b); c_=look(b['x'].numpy(),b['ball'][...,0].numpy(),b); o=a_ if o==0 else [u+v for u,v in zip(o,a_)]; r=c_ if r==0 else [u+v for u,v in zip(r,c_)]
    ac=o if ac is None else [.7*u+v for u,v in zip(ac,o)]; ar=r if ar is None else [.97*u+v for u,v in zip(ar,r)]; n+=1; eta=.6/(1+n/15)
    lg=lambda i:eta*np.log((ac[i]/ac[i].sum()+e)/(ar[i]/ar[i].sum()+e))
    for i in range(3): W[i]=W[i]+lg(i); W[i]-=W[i][-1]
    f=2*lg(4); FA=np.clip(FA+f-f[3],-2,8); FA-=FA[3]; l=2*lg(5); LN=np.clip(LN+l,-2,8); LN[:6]-=LN[5]; LN[6:]-=LN[11]
    G+=5*eta*np.log(ac[3][0]/ac[3][1]*ar[3][1]/ar[3][0]); A+=6*eta*(ar[3][2]/ar[3][3]-ac[3][2]/ac[3][3]); LT=float(np.clip(LT+1.2*eta*((ac[6][0]/ac[6][1])-(ar[6][0]/ar[6][1])),-.5,4)); HD=float(np.clip(HD+.25*eta*np.log((ar[7][0]/ar[7][1])/(ac[7][0]/ac[7][1])),-.3,.5)); hist.append((*[w.copy() for w in W],G,A,FA.copy(),LN.copy(),LT,HD))
    if n%8==0: p=lambda i,a:(100*a[i]/a[i].sum()).round(0).astype(int).tolist(); print(n,f'{time.time()-t0:.0f}s passes/min {300*ac[3][0]/ac[3][1]:.2f} ({300*ar[3][0]/ar[3][1]:.2f}) none {ac[3][2]/ac[3][3]:.3f} ({ar[3][2]/ar[3][3]:.3f}) held on {ac[7][0]/ac[7][1]:.1f} ({ar[7][0]/ar[7][1]:.1f}) air {ac[6][0]/ac[6][1]:.2f} ({ar[6][0]/ar[6][1]:.2f})',*[f'| {q} {p(i,ac)} NBA {p(i,ar)}' for i,q in((0,'MID'),(4,'far'),(5,'lane'))],flush=True)
print('done',flush=True); h=hist[len(hist)//2:]; M=[np.mean([q[i] for q in h],0) for i in range(9)]; fm=lambda v:'{'+','.join(f'{x:.2f}f' for x in v)+'}'
print(f'C_ float BW=.8f,STAY=.06f,GIVE={M[3]:.2f}f,SELF=.81f,ALONE={M[4]:.2f}f;'); print(f'C_ float MID[13]={fm(ex(M[0]))},LAST[13]={fm(ex(M[1]))},LAST3[13]={fm(ex(M[2]))};'); print(f'C_ float HELD={M[8]:.3f}f,LATE={M[7]:.2f}f,FAR[9]={fm(M[5])},LANE[12]={fm(M[6])};')
