# wm.py : the whole-possession model, second form: any stretch of the live clock (a trip, or the ball loose after it), what it is told in full
import math,json,numpy as np,torch,torch.nn as nn,torch.nn.functional as F
from aside import Aside
from scipy.optimize import linear_sum_assignment as lsa
from trunk import Trunk
DT=.2; PATCH=2; S='.'
P1,P2,SG=1.87,-.87,.25             # (how smooth the way is that is laid through where the net has him: see fuse)
NG=36; NM=48+17; NO=6
# THE PLAINEST MEN THERE ARE (prior.py): one with the ball's five goes on as he goes, his pace wearing off, drifting to where his kind stand; the one who guards him is drawn to between him and the rim, and goes with him.
# Pushes at random on such men (the noise) leave them as far from where they were, and from each other, as the NBA's after any time: what the net lays is what men do beyond that
FO,KO,HX,HP,SO,RO=[0.9433, 0.9157],[0.00325, 0.00216],21.5,-0.45,[0.2183, 0.2106],[0.4169, 0.3121]
FD,KD,GR,KV,SD,RD=[0.897, 0.8691],[0.01029, 0.01016],[0.4391, 0.5215],[0.0341, 0.0451],[0.1897, 0.1742],[0.5304, 0.4274]      # (RO, RD: a push comes on and goes off, this much of it left a frame later)
def imp(H):                        # (2,H) what a push on him does to where he is, H frames on: the five's, their guards', a man's to his guard
    o=np.zeros((2,H+1)); d=o.copy(); m=o.copy()
    for c in(0,1):
        o[c,1]=SO[c]; d[c,1]=SD[c]
        for i in range(2,H+1): o[c,i]=o[c,i-1]*(1+FO[c]-KO[c])-FO[c]*o[c,i-2]; d[c,i]=d[c,i-1]*(1+FD[c]-KD[c])-FD[c]*d[c,i-2]; m[c,i]=m[c,i-1]*(1+FD[c]-KD[c])-FD[c]*m[c,i-2]+KD[c]*(1-GR[c])*o[c,i-1]+KV[c]*(o[c,i-1]-o[c,i-2])
    fl=lambda q,v:np.stack([np.convolve(q[c]**np.arange(H),v[c,1:])[:H] for c in(0,1)]); return fl(RO,o),fl(RD,d),fl(RO,m)
_K={}
def K(M):
    if M not in _K:
        D=np.arange(M)[:,None]-np.arange(M)[None]; _K[M]=[torch.tensor(np.where(D>=0,r[:,np.maximum(D,0)],0),dtype=torch.float32) for r in imp(M)]
    return _K[M]
def integ(z): o,d,m=K(z.shape[1]); f=lambda k,q:torch.einsum('cmn,bnac->bmac',k,q); return torch.cat([f(o,z[:,:,:5]),f(d,z[:,:,5:])+f(m,z[:,:,:5])],2)
_T=lambda v:torch.tensor(v)
def plain(a,b,pc):                 # a two before, b one before (..,10,2): where each is next with no push
    o0,o,d0,d=a[...,:5,:],b[...,:5,:],a[...,5:,:],b[...,5:,:]; h=torch.stack([HX+HP*pc[...,:5],torch.full_like(pc[...,:5],25.)],-1); return torch.cat([o+_T(FO)*(o-o0)-_T(KO)*(o-h),d+_T(FD)*(d-d0)-_T(KD)*(d-o-_T(GR)*(_T([5.25,25.])-o))+_T(KV)*(o-o0)],-2)
def innov(x,un,b): u=torch.zeros_like(x); u[:,2:]=(x[:,2:]-plain(x[:,:-2],x[:,1:-1],b['A'][:,None,:,1]))/torch.tensor([SO]*5+[SD]*5); u=u*un; z=u.clone(); z[:,1:]-=torch.tensor([RO]*5+[RD]*5)*u[:,:-1]; return z*un     # un (B,M,1,1): not known, not padding
def free(x,un,b): return x-integ(innov(x,un,b))   # where each goes with no push from now on (known frames as they were)
def sin(t,d,mx=100.): f=torch.exp(-math.log(mx)*torch.arange(d//2)/(d//2)); a=t[...,None]*f; return torch.cat([a.sin(),a.cos()],-1)
C0=torch.tensor([23.,25.])
def crowd(x,b):                    # how near each man's mates and theirs are, and where he is of his man and the rim (each 0.4 s)
    B,M,A,_=x.shape; q=x.view(B,M//PATCH,PATCH,A,2).mean(2); D=q[:,:,:,None]-q[:,:,None]; dd=(D.square().sum(-1)+1e-4).sqrt(); f=torch.exp(-((dd[...,None]-torch.tensor([1,2.5,4,6,8.5,12,17.]))/torch.tensor([1,1.2,1.6,2,2.6,3.5,5.]))**2); sm=(b['same']-torch.eye(A))[:,None,...,None]; op=(1-b['same'])[:,None,...,None]
    m=torch.gather(q,2,b['Q'][:,None,:,None].expand(-1,M//PATCH,-1,2)); u=torch.tensor([5.25,25.])-m; L=(u.square().sum(-1,keepdim=True)+1).sqrt(); u=u/L; r=q-m; return torch.cat([(f*sm).sum(3),(f*op).sum(3),(r*u).sum(-1,keepdim=True)/8,(r[...,:1]*u[...,1:]-r[...,1:]*u[...,:1])/8,L/20],-1)
MU=.07; _S={}                      # his pushes say how he goes from one moment to the next, where the net has him says where that takes him: the way nearest both (slower than about 2.5 s from where, quicker from the pushes)
def SM(n):
    if n not in _S: D=np.eye(n)-P1*np.eye(n,k=-1)-P2*np.eye(n,k=-2); D/=SG; _S[n]=torch.tensor(MU*np.linalg.inv(D.T@D+MU*np.eye(n)),dtype=torch.float32)
    return _S[n]
def fuse(p,y,base,un,b):
    B,M,A,_=p.shape; N=un[:,:,0,0].sum(1).long().tolist(); My=torch.zeros(B,M,M); xp=base+integ(p*un)
    for i,n in enumerate(N): My[i,M-n:,M-n:]=SM(n)
    return innov(xp+(My@((y-xp)*un).reshape(B,M,-1)).view(B,M,A,2),un,b)
_R=[None]; ZS=.85                   # (ZS: how big the NBA's own pushes are)
def tune(o,z,x,b,t):               # what it says is said of what is seen: the little noise there is, taken off by a little (each output as wide as what is left to say at that noise)
    if _R[0] is None: o_,d_,m_=imp(400); _R[0]=torch.tensor(np.sqrt(np.stack([(o_**2).cumsum(1)]*5+[(d_**2+m_**2).cumsum(1)]*5)).transpose(2,0,1),dtype=torch.float32)      # (frames,10,2) how far off his plain way by then
    un=(~b['known']&~b['pad']); s_=_R[0][un.long().cumsum(1).clamp(min=1)-1]; a=t[:,None,None,None]; q=1-a; d=(ZS*ZS*q*q+a*a); p=ZS*ZS*q/d*z+ZS*a/d.sqrt()*o[...,:2]
    base=x-integ(z); d=(q*q+a*a); y=base+q/d*(x-base)+a/d.sqrt()*s_*o[...,4:]; return p,o[...,2:4],y
def grow(o,net):                   # weights from before an input was added: nothing of it at first
    n=net.state_dict(); [o.setdefault(k,torch.zeros_like(v)) for k,v in n.items() if k.startswith('asd.')]
    for k in o:
        if o[k].shape!=n[k].shape:
            w=torch.zeros_like(n[k])
            if 'out.' in k: c=o[k].shape[0]//PATCH; [w[q*NO:q*NO+c].copy_(o[k][q*c:q*c+c]) for q in range(PATCH)]
            else: w[:,:o[k].shape[1]]=o[k]
            o[k]=w
    return o
class WM(nn.Module):
    def __init__(s,d=160,h=5,L=5,mlp=480,cls=0):
        super().__init__(); s.d=d; s.cfg=dict(d=d,h=h,L=L,mlp=mlp); s.inp=nn.Linear(NM,d); s.g1=nn.Linear(NG+64,d); s.g2=nn.Linear(d,d); s.eo=nn.Embedding(31,d); s.ed=nn.Embedding(31,d); s.tt=nn.Linear(65,d); s.tr=Trunk(d,h,L,mlp); s.on=nn.LayerNorm(d); s.out=nn.Linear(d,NO*PATCH); s.asd=Aside()
        for m in(s.eo,s.ed): nn.init.zeros_(m.weight)
        nn.init.zeros_(s.out.weight); nn.init.zeros_(s.out.bias)
    def body(s,z,x,ball,b,t):
        # z noise (B,M,A,2), x where that puts them (B,M,A,2), ball (B,M,A,2): has it, on his dribble; b: the batch; t (B) how much noise
        B,M,A,_=x.shape; T=M//PATCH; P=lambda a:a.reshape(B,T,PATCH,A,-1).permute(0,1,3,2,4).reshape(B,T,A,-1); G,att=b['G'],b['A']
        v=torch.zeros_like(x); v[:,1:]=(x[:,1:]-x[:,:-1])/DT/8; sp=G[:,None,None,4:6]*12+C0; k=b['known'][:,:,None,None].float().expand(-1,-1,A,-1); oa=b['onat'][:,None]; oh=b['hason'][:,None]
        f=torch.cat([P((x-C0)/12),P(z)*.7,P(v),P((x-sp)/12),P(ball[...,:1]),P(k),P(ball[...,1:]),P((x-oa)/12*oh[...,None]),att[:,None].expand(-1,T,-1,-1),crowd(x,b)*(1-t)[:,None,None,None]],-1)
        c=s.g2(F.silu(s.g1(torch.cat([G,sin(t*50,64)],-1))))+s.eo(b['tid'][:,0])+s.ed(b['tid'][:,1]); tr=(torch.arange(T).flip(0)*2+.5)*DT; hh=s.inp(f)+s.tt(torch.cat([sin(tr*4,64),tr[...,None]/10],-1))[None,:,None]
        q=x.view(B,T,PATCH,A,2).mean(2); D=(q[:,:,:,None]-q[:,:,None]); dd=(D.square().sum(-1)+1e-6).sqrt(); rb=torch.exp(-((dd[...,None]-torch.tensor([0,3,6,10,15,22,32.]))/torch.tensor([2,2,3,4,5,7,10.]))**2)
        cl=(1-t)[:,None,None,None,None].expand(-1,T,A,A,-1); pf=torch.cat([rb*cl,b['mine'][:,None,:,:,None].expand(-1,T,-1,-1,-1),b['same'][:,None,:,:,None].expand(-1,T,-1,-1,-1),cl,D/20*cl],-1)
        return s.on(s.tr(hh,c,pf,b['pad'].view(B,T,PATCH).all(-1).sum(1)))
    def forward(s,z,x,ball,b,t):
        B,M,A,_=x.shape; T=M//PATCH; o=s.out(s.body(z,x,ball,b,t)).view(B,T,A,PATCH,NO).permute(0,1,3,2,4).reshape(B,M,A,NO); return tune(o,z,x,b,t)
def init_from(net,f):              # what the first form knows: its blocks and the inputs the two have in common
    o=torch.load(f)['ema']; n=net.state_dict(); L=net.cfg['L']
    for l in range(L):
        for a,b in(('q1','q1'),('o1','o1'),('q2','q2'),('o2','o2'),('m.0','m1'),('m.2','m2'),('ada','ada')):
            for w in('weight','bias'): n[f'tr.bl.{l}.{b}.{w}'].copy_(o[f'bl.{l}.{a}.{w}'])
        n['tr.pw'][l].copy_(o[f'bl.{l}.pair.weight']); n['tr.pb'][l].copy_(o[f'bl.{l}.pair.bias'])
    n['tr.tau'].copy_(o['tau']); n['inp.weight'].zero_(); n['inp.weight'][:,:20]=o['inp.weight'][:,:20]; n['inp.weight'][:,26:30]=o['inp.weight'][:,20:24]; n['inp.bias'].copy_(o['inp.bias'])
    n['g1.weight'].zero_(); n['g1.weight'][:,:9]=o['glob.0.weight'][:,:9]; n['g1.weight'][:,NG:]=o['glob.0.weight'][:,9:]; n['g1.bias'].copy_(o['glob.0.bias']); n['g2.weight'].copy_(o['glob.2.weight']); n['g2.bias'].copy_(o['glob.2.bias'])
    for w in('weight','bias'): n['tt.'+w].copy_(o['tt.'+w]); n['on.'+w].copy_(o['on.'+w])
    for q in range(PATCH):
        for a,b in((0,0),(1,1),(2,2)): n['out.weight'][q*4+b].copy_(o['out.weight'][q*3+a]); n['out.bias'][q*4+b].copy_(o['out.bias'][q*3+a])
    net.load_state_dict(n)
def ends(b):                       # who has to be where as it ends: (B,A) 1 for him, (B,2) where: the man it is about, or who comes away with the ball
    G=b['G']; aft=G[:,11:14].sum(1)>0; w=torch.where(aft[:,None],b['hason']*(G[:,12:13]==0),b['A'][:,:,2]); return w,torch.where(aft[:,None],(b['onat']*b['hason'][...,None]).sum(1),G[:,4:6]*12+C0)
def pin1(p,w,at,base,un):          # the least more push, all along his way, that has him there
    M=p.shape[1]; o,d,m=[k[:,-1] for k in K(M)]; r=torch.cat([o.T[:,None].expand(M,5,2),d.T[:,None].expand(M,5,2)],1); r=(r[None]*w[:,None,:,None]).sum(2)*un[:,:,0]; r=r/(r**2).sum(1,keepdim=True).clamp(min=1e-6)
    e=at-((base[:,-1]+integ(p)[:,-1])*w[...,None]).sum(1); e=e*(w.sum(1,keepdim=True)>0); return p+(r*e[:,None])[:,:,None]*w[:,None,:,None],e
def pin(p,b,base,un):              # him, then the man who is told to be on him by then
    w,at=ends(b); p,e=pin1(p,w,at,base,un); w=b['hason']*(b['G'][:,11:14].sum(1)==0)[:,None]*(1-w)
    if w.sum()==0: return p,e
    p,e2=pin1(p,w,(b['onat']*w[...,None]).sum(1),base,un); return p,torch.cat([e,e2],1)
CH=float(__import__('os').environ.get('CH',0))      # (each step first a little back into the noise, CH times it)
@torch.no_grad()
def sample(net,b,steps=8,gen=None,noise=1.,pow=1.):
    x0,ball0=b['x'],b['ball']; B,M,A,_=x0.shape; un=(~b['known']&~b['pad'])[:,:,None,None].float(); base=free(x0,un,b); z=torch.randn(B,M,A,2,generator=gen)*un*noise; hn=torch.randn(B,M,A,2,generator=gen); ts=torch.linspace(1,0,steps+1)**pow
    for a,e in zip(ts[:-1],ts[1:]):
        if CH and a<1: a2=min(float(a)*CH,.98); a2=torch.tensor(a2); c=(1-a2)/(1-a); s_=(a2**2-(a*c)**2).clamp(min=0).sqrt(); z=(c*z+s_*torch.randn(z.shape,generator=gen))*un; hn=c*hn+s_*torch.randn(hn.shape,generator=gen); a=a2
        xx=base+integ(z); hh=torch.where(un>0,hn,ball0); p,ph,y=net(z,xx,hh,b,torch.full((B,),float(a))); p=fuse(p,y,base,un,b); z=(z+(e-a)*(z-p)/a)*un; hn=hn+(e-a)*(hn-ph)/a
    return base+integ(z),torch.where(un>0,hn,ball0)
# ---- the word, as numbers
KN=['rim','post','mid','three','lose','foul','board','net','took']
def word(kind,spot,made,hasast,secs,foul,blk,sc,how,rim=None,sat=None,sk=-1,hason=False):
    g=np.zeros(NG,np.float32)
    if kind<4: g[kind]=1
    g[4:6]=(np.asarray(spot)-[23,25])/12; g[6]=made; g[7]=hasast; g[8]=secs/8
    if kind>=4: g[9+kind-4]=1
    g[14]=foul; g[15]=blk
    if sc is not None and np.isfinite(sc): g[16]=sc/24; g[17]=1
    g[18+how]=1                    # how it came: cut made board oboard steal dead shot lose
    if rim is not None: g[26]=rim/2; g[27:29]=(np.asarray(sat)-[23,25])/12
    if sk>=0: g[29+min(sk,5)]=1
    g[35]=hason; return g
def pairs(b):                      # b['Q'] (B,10) his man
    Q=b['Q']; off=b['A'][:,:,0]; b['mine']=F.one_hot(Q,10).float(); b['same']=(off[:,:,None]==off[:,None]).float(); return b
def preof(z):                      # a trip off a dead ball: since when the man who throws it in has it in his hands behind the line (its first tenth live, where it is not seen)
    z['hold']=z['hold'].copy(); p=z['a'].astype(np.int64).copy(); W=np.nonzero((z['how']==5)&(z['kind']<6))[0]; P,H,sg=z['P'],z['hold'],z['segst']
    for i in W:
        a=int(z['a'][i]); lo=max(int(sg[a]),a-50); off=z['off'][i]; h=H[lo:a+4]; X=P[lo:a+4].astype(np.float32)/100; q=np.nonzero((h>=0)&off[np.maximum(h,0)])[0]
        if len(q)==0: continue
        x=X[q,h[q]]; out=(x[:,0]<.3)|(x[:,0]>93.7)|(x[:,1]<.3)|(x[:,1]>49.7); q=q[out]
        if len(q)==0: continue
        m=h[q[-1]]; k=q[-1]                     # (the last who had it out there, back to when he got it: two tenths of somebody else's or nobody's forgiven)
        while k>0 and (h[k-1]==m or (h[max(0,k-3):k]==m).any()): k-=1
        p[i]=min(a,lo+k)
        H[lo+k:lo+q[-1]+1]=m                    # (his all that time)
    return p
def madeof(z):                     # a trip after a basket begins as the man who throws it in has it: who that is, and since when (the first near it under the net is not him 1 in 4); the ball loose before it ends there, with him
    for k in('e','on','onat','spot'): z[k]=z[k].copy()
    got=np.full(len(z['a']),-1,np.int64); thrown=got.copy(); W=np.nonzero((z['how']==1)&(z['kind']<6))[0]; P,H=z['P'],z['hold']; net={int(z['rim'][n]):n for n in np.nonzero(z['kind']==7)[0]}
    for i in W:
        a,e=int(z['a'][i]),int(z['e'][i]); h=H[a:min(e,a+90)].copy(); n=np.arange(len(h)); ok=(h>=0)&z['off'][i][np.maximum(h,0)]; x=P[a:a+len(h),:,0].astype(np.float32)/100; x=x if z['h'][i] else 94-x
        hx=np.where(ok,x[n,np.maximum(h,0)],99.); q=np.nonzero(hx<1.5)[0]                # (behind him, out: less than 0)
        if len(q)==0: continue
        m=h[q[0]]; last=q[0]
        for j in range(q[0],len(h)):
            if not ok[j]: continue
            if h[j]==m:
                if hx[j]<1.5 or j-last<4: last=j
                elif hx[j]>6: break
            elif hx[j]<1.5: m=h[j]; last=j
            else: break
        k=last
        while k>0 and (h[k-1]==m or (h[max(0,k-4):k]==m).any()): k-=1
        got[i]=a+k; thrown[i]=a+last; H[a+k:a+last+1]=m; w=net.get(a-1,net.get(a,-1))
        if w>=0 and a+k>int(z['rel'][w]): z['e'][w]=a+k; z['on'][w]=m; z['onat'][w]=z['spot'][w]=P[a+k,m].astype(np.float32)/(100 if z['onat'].dtype!=np.int16 else 1); H[a:a+k]=-1
    return got,thrown
class Data:
    def __init__(s,f=S+'/all.npz',val=12):
        Z=np.load(f); s.Z={k:Z[k] for k in Z.files}; z=s.Z; ok=~z['test']; k=z['kind']; n=z['e']-z['a']; g=z['g']; gs=np.unique(g[ok]); v=np.isin(g,gs[:val]); s.pre=preof(z); s.got,s.thrown=madeof(z); s.trip=np.nonzero(ok&~v&(k<6))[0]; s.aft=np.nonzero(ok&~v&(k>=6))[0]; s.vtrip=np.nonzero(ok&v&(k<6))[0]; s.vaft=np.nonzero(ok&v&(k>=6))[0]
    def start(s,i,rng):
        z=s.Z; a,e=int(z['a'][i]),int(z['e'][i])
        if z['kind'][i]<6:
            r=rng.random()
            if s.pre[i]<a and rng.random()<.6: c=int(rng.integers(s.pre[i],a+1)); return min(c,e-14)
            if s.got[i]>=0:
                a=int(s.got[i])
                if r<.55: return min(a+int(rng.integers(0,6)),e-14)
                r=rng.uniform(.3,1)
            if r<.45: c=a+int(rng.integers(0,8))
            elif r<.8: X=z['P'][a:e+1,:,0]/100.; X=94-X if z['h'][i] else X; w=np.nonzero((X<47).all(1))[0]; c=a+(int(w[0]) if len(w) else 0)+int(rng.integers(0,8))
            else: c=int(rng.integers(a,e))
            return min(max(c,a),e-(14 if rng.random()<.8 else 6))
        return min(a+int(rng.integers(-6,12)) if rng.random()<.5 else a+int(rng.integers(0,3)),e-3)
    def one(s,i,c,rng,drop=True,flip=None,rule=False):
        z=s.Z; e=int(z['e'][i]); lo=max(int(z['segst'][e]),c-20); idx=np.arange(e,lo-1,-2)[::-1]
        if (idx<=c).sum()<2: idx=np.arange(e,lo-1,-1)[::-1][-2*((e-lo)//2)-1::2] if e-lo>2 else idx
        kn=idx<=c; o=np.nonzero(z['off'][i])[0]; d=np.nonzero(~z['off'][i])[0]; X=z['P'][idx].astype(np.float32)/100; h=z['h'][i]; tr=lambda p:np.stack([94-p[...,0],50-p[...,1]],-1) if h else p
        X=tr(X); sp,oa,sat=[tr(z[k][i]).astype(np.float32) for k in('spot','onat','sat')]
        fl=(rng.random()<.5) if flip is None else flip
        if fl: X[...,1]=50-X[...,1]; sp,oa,sat=[np.array([p[0],50-p[1]],np.float32) for p in(sp,oa,sat)]
        c_=max(int(kn.sum())-1,0); D=np.hypot(*(X[:,o][:,:,None]-X[:,d][:,None]).transpose(3,0,1,2)); hf=np.nonzero((X[c_:,:,0]<47).all(1))[0]; cost=np.minimum(D[c_+(hf[0] if len(hf) and len(X)-c_-hf[0]>3 else 0):],25).mean(0)      # (whom each has: the one he comes to have; in the game, chosen, and so it goes)
        if rule: cost=np.minimum(D[c_],60)+8*np.abs(z['posc'][i][o][:,None]-z['posc'][i][d][None])      # (as the game chooses)
        _,m=lsa(cost); od=np.r_[o,d[m]]; X=X[:,od]
        H=z['hold'][idx]; dr=z['drib'][idx]; has=(H[:,None]==od[None]).astype(np.float32)*2-1; dd=np.where((has>0)&(dr[:,None]>0),1.,-1.).astype(np.float32); inv=np.full(11,-1); inv[od]=np.arange(10); k=int(z['kind'][i]); on=int(z['on'][i]); on=inv[on] if on>=0 else -1; ast=int(z['ast'][i]); ast=inv[ast] if ast>=0 else -1; act=inv[int(z['act'][i])]
        sc=float(z['sc'][e]); sc=None if (not np.isfinite(sc) or rng.random()<.1*drop) else sc; ho=bool(z['hason'][i]); aft=k>=6
        G=word(k,sp,z['made'][i],ast>=0,(~kn).sum()*.2,z['foul'][i],z['blk'][i],sc,int(z['how'][i]),(e-int(z['rim'][i]))/10 if aft else None,sat if aft else None,int(z['sk'][i]),ho)
        if k<6 and c<int(z['a'][i]): G[26]=(int(z['a'][i])-c)/20; G[27]=(e-int(z['a'][i]))/80; G[29]=1      # (the clock starts again so long after it begins, and so long before it ends)
        A=np.zeros((10,22),np.float32); A[:5,0]=1; A[:,1]=z['posc'][i][od]-1; A[act,2]=1
        if ast>=0: A[ast,3]=1
        if on>=0: A[on,4]=1
        b=int(z['brd'][i])
        if b>=0 and rng.random()>.3*drop: A[inv[b],5]=1
        R=z['R'][z['rx'][i][od]]; 
        if drop: R=R*(rng.random(10)>.1)[:,None]*(rng.random()>.1)
        A[:,6:22]=R; O=np.zeros((10,2),np.float32)
        if ho and on>=0: O[on]=oa
        q=np.r_[5:10,0:5]; T=(z['tid'][i]-1610612737)%31; T=np.where(rng.random(2)<(1. if drop else 0.),30,T)      # (the game never says which teams they are)
        G[18:26]*=rng.random()>=.25*drop; pre=np.stack([has,dd],-1)
        return dict(x=X,ball=pre,known=kn,G=G,A=A,Q=q,onat=O,hason=(np.arange(10)==on)&ho,tid=T,cls=({1:0,2:1,4:2,5:3}.get(int(z['how'][i]),-1) if k<6 else 4 if k<8 else 5),beg=np.float32((int(idx[max(int(kn.sum())-1,0)])-(int(s.got[i]) if s.got[i]>=0 else int(z['a'][i])))/10))      # (how it began, and how long ago by the last that is known: what the sums hold apart)
    def batch(s,I,rng,cs=None,**k): return collate([s.one(i,s.start(i,rng) if cs is None else cs[j],rng,**k) for j,i in enumerate(I)])
def collate(R):
    M=(max(len(r['x']) for r in R)+3)//4*4; B=len(R); X=np.zeros((B,M,10,2),np.float32); H=-np.ones((B,M,10,2),np.float32); Kn=np.zeros((B,M),bool); pad=np.ones((B,M),bool)
    for j,r in enumerate(R): l=len(r['x']); X[j,M-l:]=r['x']; X[j,:M-l]=r['x'][0]; H[j,M-l:]=r['ball']; Kn[j,M-l:]=r['known']; pad[j,M-l:]=False
    b=dict(x=X,ball=H,known=Kn,pad=pad); 
    for k in('G','A','Q','onat','hason','tid','cls','beg'): b[k]=np.stack([r[k] for r in R])
    b={k:torch.from_numpy(np.ascontiguousarray(v)) for k,v in b.items()}; b['hason']=b['hason'].float(); b['tid']=b['tid'].long(); b['Q']=b['Q'].long(); return pairs(b)
def lots(B,gen=None):              # who stands how near whom is made out late, with little noise left: most of it there
    u=torch.rand(B,generator=gen); return torch.where(u<.3,.35+.65*torch.rand(B,generator=gen),torch.sigmoid(torch.randn(B,generator=gen)*1.1-1.2).clamp(min=.004))
def loss(net,b,t=None,gen=None):
    x,ball=b['x'],b['ball']; B,M,A,_=x.shape; un=(~b['known']&~b['pad'])[:,:,None,None].float(); z0=innov(x,un,b); base=x-integ(z0); t=lots(B,gen) if t is None else t; tt=t[:,None,None,None]
    e=torch.randn(z0.shape,generator=gen)*un; zt=(1-tt)*z0+tt*e; xt=base+integ(zt); ht=torch.where(un>0,(1-tt)*ball+tt*torch.randn(ball.shape,generator=gen),ball); p,ph,y=net(zt,xt,ht,b,t); p=fuse(p,y,base,un,b)
    dz=(p-z0)*un; dx=integ(dz); w=(1/t.clamp(min=.03)**2)[:,None,None,None]/3; n=un.sum()*20; far=1/(1+(1-un).sum(1,keepdim=True)*0+un.sum(1,keepdim=True)/60)
    lz=(w*dz**2).sum()/n; lx=(w*(dx/4)**2*un*far).sum()/n; lv=(w*((dx[:,1:]-dx[:,:-1])/.8)**2*un[:,1:]).sum()/n; off=b['A'][:,None,:,0:1]; dh=(ph-ball)**2*un; lh=(w*dh[...,:1]).sum()/(un.sum()*5); ld=(w*dh[...,1:]*off).sum()/(un.sum()*5)
    lr=(w*((dx-torch.gather(dx,2,b['Q'][:,None,:,None].expand(-1,M,-1,2)))/2.5)**2*un*far).sum()/n; pr=x[:,:,:,None]-x[:,:,None]; nw=torch.exp(-(pr.square().sum(-1,keepdim=True)+1).sqrt()/6)*(1-torch.eye(A))[None,None,...,None]; lp=(w[...,None]*((dx[:,:,:,None]-dx[:,:,None])/2.5)**2*nw*un[...,None]*far[...,None]).sum()/n/2; hs=(ball[...,:1]>0).float(); bd=(dx-(dx*hs).sum(2,keepdim=True))*(1-hs); hb=hs.sum(2,keepdim=True); lb=(w*(bd/3)**2*un*hb*far).sum()/n
    return lz+lx+lv+.5*lh+.2*ld+lr+lb+lp,(lz.item(),lx.item(),lv.item(),lh.item(),ld.item())
