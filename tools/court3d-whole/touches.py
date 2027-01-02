# touches.py nba TAG.. : touches and passes of the test trips, ours and the NBA's from the same starts to the same shots (10 a second, his first touch and the shooter's apart)
# touches.py fit CKPT MINUTES : ball.h's costs (MID, LAST, GIVE, ALONE) fitted so that the touches of whole plays, as laid, are as long as the NBA's, on games it is not tested on.
#   For it ball.h as a library whose costs can be set: gcc -O3 -shared -fPIC -DC_= -o ballv.so ballpy.c; again after any change of the network. 3 minutes.
import sys,json,os,numpy as np
S=os.path.expanduser('~/study')
def segs(h):
    o=[]; 
    for t,m in enumerate(h):
        if m<0: continue
        if o and o[-1][0]==m and t-o[-1][2]<=12: o[-1][2]=t
        else: o.append([m,t,t])
    return o
def st(tr):
    T=np.array([len(h)/10 for h in tr]); n=[]; mid=[]; first=[]; last=[]; air=[]; tot=0; bn={}
    for h in tr:
        s=segs(h); n.append(len(s)-1); L=[(b-a+1)/10 for m,a,b in s]
        if len(s)>1: first.append(L[0]); last.append(L[-1])
        mid+=L[1:-1]; air+=[(s[i+1][1]-s[i][2]-1)/10 for i in range(len(s)-1)]
    n=np.array(n); mid=np.array(mid)
    print(f'  trips {len(tr)} passes/trip {n.mean():.2f} per min {60*n.sum()/T.sum():.2f} | by length',[round(float(n[(T>=a)&(T<b)].mean()),2) for a,b in((3,5),(5,8),(8,11),(11,14),(14,20))],'none at all %',round(100*(n==0).mean(),1))
    q=lambda v:f'mean {np.mean(v):.2f} med {np.median(v):.2f} <.6 {100*np.mean(np.array(v)<.6):.0f} <1 {100*np.mean(np.array(v)<1):.0f} >3 {100*np.mean(np.array(v)>3):.0f} >4 {100*np.mean(np.array(v)>4):.0f}%'
    print('   middle',q(mid),len(mid)); print('   first',q(first)); print('   last ',q(last)); print('   air',round(np.mean(air),2),np.median(air))
def fit():
    import ctypes,time; ck,mins=sys.argv[2],float(sys.argv[3]); os.environ['BALL']='./ballv.so'; sys.argv=['x','a','b','1']
    import sums; from adv import play,collate; from gen2 import prep,load,S; import torch
    SO=sums._B; net=load(ck); rng=np.random.default_rng(0); G_=[i for i in range(21) if i%4]
    W=[w for i in G_ for w in json.load(open(f'{S}/nst/n{i:02d}.json'))]; Q=[prep(w) for w in W]; real=[w['real']['h'][(len(w['real']['h'])-1)%2::2] for w in W]
    bn=[1,2,3,4,5,6,7,9,11,13,1000]; H=lambda v:np.histogram(v,bn)[0]
    def look(tr):
        m=[];l=[]
        for h in tr:
            s=segs(h); L=[b-a+1 for _,a,b in s]
            if len(s)>1: l.append(L[-1]); m+=L[1:-1]
        return H(m),H(l),np.array([sum(len(segs(h))-1 for h in tr),sum(map(len,tr)),sum(len(segs(h))<2 for h in tr),len(tr)],float)
    TM,TL,TS=look(real); TM,TL=TM/TM.sum(),TL/TL.sum(); print('NBA per min',300*TS[0]/TS[1],'none',TS[2]/TS[3],TM.round(3),TL.round(3))
    ex=lambda w:[w[0],w[1],w[2],w[3],w[4],w[5],w[6],w[6],w[7],w[7],w[8],w[8],w[9]]
    M=np.array([1.5,.9,.95,1.2,1.15,1.2,1.05,.76,.42,0]);L=np.array([3.57,.58,-.15,-.31,-.05,.77,.78,.82,.36,0]);G,A=.15,3.99; P=dict(BW=.8)
    def put():
        for n,w in(('MID',ex(M)),('LAST',ex(L))):
            a=(ctypes.c_float*13).in_dll(SO,n)
            for i,v in enumerate(w): a[i]=float(v)
        for k,v in dict(P,GIVE=G,ALONE=A).items(): ctypes.c_float.in_dll(SO,k).value=float(v)
    gen=torch.Generator().manual_seed(1); t0=time.time(); n=4; am=al=at=0.; hist=[]
    while time.time()-t0<mins*60:
        put(); I=rng.permutation(len(Q))[:384]; I=I[np.argsort([len(Q[i]['x'] if isinstance(Q[i],dict) else Q[i][0]['x']) for i in I])]; tr=[]
        for b in range(0,len(I),64):
            B=collate([Q[i][0] for i in I[b:b+64]]); x,h=play(net,B,4,gen); h=h[:,:,:5,0].numpy(); k=(B['known']|B['pad']).numpy().sum(1)
            for j in range(len(h)): q=h[j,max(k[j]-1,0):]; tr.append(np.where(q.max(1)>0,q.argmax(1),-1).tolist())
        m,l,s=look(tr); rl=look([real[i] for i in I])[2]; am=.6*am+m; al=.6*al+l; at=.6*at+np.r_[s,rl]; n+=1; e=.006; eta=.45/(1+n/12)
        pm,pl=am/am.sum(),al/al.sum(); M+=eta*np.log((pm+e)/(TM+e)); L+=eta*np.log((pl+e)/(TL+e)); M-=M[-1]; L-=L[-1]; G+=5*eta*np.log(at[0]/at[1]*at[5]/at[4]); A+=6*eta*(at[6]/at[7]-at[2]/at[3]); hist.append((M.copy(),L.copy(),G,A))
        if n%4==0: print(n,f'{time.time()-t0:.0f}s per min {300*at[0]/at[1]:.2f} ({300*at[4]/at[5]:.2f}) none {at[2]/at[3]:.3f} ({at[6]/at[7]:.3f})',pm.round(3).tolist(),pl.round(3).tolist(),flush=True)
    h=hist[len(hist)//2:]; M,L,G,A=[np.mean([q[i] for q in h],0) for i in range(4)]
    f=lambda v:'{'+','.join(f'{x:.2f}f' for x in v)+'}'; print(f'C_ float BW={P["BW"]}f,STAY=.06f,GIVE={G:.2f}f,SELF=.81f,ALONE={A:.2f}f;'); print(f'C_ float MID[13]={f(ex(M))},LAST[13]={f(ex(L))};')
if sys.argv[1]=='fit': fit(); sys.exit()
for tag in sys.argv[1:]:
    tr=[]
    for i in range(0,21,int(os.environ.get("EVG",4))):
        W=json.load(open(f'{S}/nst/n{i:02d}.json'))
        if tag=='nba': tr+=[w['real']['h'] for w in W]
        else:
            f=f'{S}/r/{tag}_n{i:02d}.json'
            if os.path.exists(f): R=json.load(open(f)); tr+=[r['h'] for r in R if r['ok']]
    print(tag); st(tr)
