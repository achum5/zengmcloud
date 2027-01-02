# sums.py : what the NBA's plays come to in all (how near mates and guards are, how fast they go, how sharply, who fills the corners), each 2 s of a play: ours are held to the same
import ctypes,torch,torch.nn.functional as F
E5=torch.eye(5)*99.; IU=torch.triu_indices(5,5,1); rb=lambda v,c,w:torch.exp(-((v[...,None]-torch.tensor(c))/torch.tensor(w))**2); sg=lambda v,c,w=.6:torch.sigmoid((torch.tensor(c)-v[...,None])/w)
NBIN=8
def group(x,b):                    # (B,M,R) how the five stand and go as five: each of them in order, and what they come to
    q=lambda a:(a.square().sum(-1)+1e-4).sqrt(); o,d=x[:,:,:5],x[:,:,5:]; lag=lambda k:torch.cat([torch.zeros_like(x[:,:k]),x[:,k:]-x[:,:-k]],1); v=q(lag(1))/.2; l1,l2=q(lag(5)),q(lag(10)); w=torch.cumsum(v*.2,1); path=torch.cat([torch.ones_like(w[:,:5]),w[:,5:]-w[:,:-5]],1); st=(l1+.3)/(path+.3); F_=[]
    for a in(o,d): F_+=[a[...,0].sort(2)[0],a[...,1].sort(2)[0],a.mean(2),(a[...,1].amax(2)-a[...,1].amin(2))[...,None],(a[...,0].amax(2)-a[...,0].amin(2))[...,None]]
    for a in(v[:,:,:5],v[:,:,5:],l1[:,:,:5],l1[:,:,5:],l2[:,:,:5],l2[:,:,5:]): F_+=[a.sort(2)[0],a.mean(2,keepdim=True),(a.var(2,keepdim=True)+1e-3).sqrt()]
    F_+=[st[:,:,:5].sort(2)[0],st[:,:,5:].sort(2)[0]]; dv=lag(1)/.2; z=lambda a:(a.sum(3)).abs() ; F_+=[q(dv[:,:,:5].mean(2))[...,None],q(dv[:,:,5:].mean(2))[...,None],q((dv[:,:,5:]-dv[:,:,:5])).sort(2)[0]]; return torch.cat(F_,-1)
QS=[None]; FEET=float(__import__('os').environ.get('FEET',8)); LETS=float(__import__('os').environ.get('LETS',4)); NEAR=float(__import__('os').environ.get('NEAR',4)); OFFB=float(__import__('os').environ.get('OFFB',1))
_B=ctypes.CDLL(__import__('os').environ.get('BALL','./ball.so'))
def goes(h,x,b):                   # (B,M) who has it (-1: in the air): the likeliest way it goes round for a ball as the NBA's go, out of what the net says (ball.h, the same in the game)
    B,M=h.shape[:2]; kn=(b['known']|b['pad']); first=kn.long().sum(1).int(); h0=b['ball'][torch.arange(B),(first-1).clamp(min=0).long(),:5,0]; s0=torch.where(h0.amax(1)>0,h0.argmax(1),-1).int(); act=b['A'][:,:,2]; end=torch.where(b['G'][:,:4].sum(1)>0,act.argmax(1),-1).int(); at=b['A'][:,:5,3]; ast=torch.where((at.amax(1)>0)&(end>=0),at.argmax(1),-1).int(); out=torch.full((B,M),-1,dtype=torch.int32)
    H=h.detach().contiguous().float(); X=x.detach().contiguous().float(); _B.many(B,M,*[ctypes.c_void_p(q.data_ptr()) for q in(H,X,first,s0,end,ast,out)]); aft=b['G'][:,11:14].sum(1)>0
    if aft.any(): i=torch.nonzero(aft)[:,0]; out[i]=-1; out[i,-1]=b['A'][i][:,:,4].argmax(1).int()      # (loose from the shot, or his hands, till the man it is told about has it: nobody else's)
    return out.long()
def hard(h,x,b):                   # that, one or none (he learns from how much he says so)
    o=(F.one_hot(goes(h,x,b)+1,11)[...,1:].float()*2-1)[...,None]; d=torch.where((h[...,1:]>0)&(o>0),1.,-1.); g=torch.tanh(2*h); return torch.cat([o,d],-1).detach()+g-g.detach()
def marks(D,rng):                  # where the NBA's stand in each of those: what ours are measured at
    R=[]
    for _ in range(10): b=D.batch(rng.choice(D.trip,48),rng); un=~b['known']&~b['pad']; R.append(torch.cat([group(b['x'],b),more(b['x'],b['ball'])],-1)[un])
    R=torch.cat(R); n=R.shape[1]; c=torch.quantile(R[torch.randperm(len(R))[:12000]],torch.tensor([.04,.15,.35,.65,.85,.96]),dim=0).T; QS[0]=(c,((c[:,4]-c[:,1])*.12).clamp(min=.02)[:,None]); g=torch.Generator().manual_seed(int(rng.integers(1<<30))); W=torch.randn(NJT,3,generator=g)*.9; W[:NJT//3,2]=0; JT[0]=(R.mean(0),R.std(0).clamp(min=.05),torch.randint(0,2*n,(NJT,3),generator=g),W,torch.rand(NJT,generator=g)*6.283)
def by(a,c,same):                  # (B,M,8) two men going by each other between this frame and the last: how near they come, by how fast they go against each other (at 8 ft/s and more they are through each other between two frames, and neither frame shows it)
    r=a[:,:,:,None]-c[:,:,None]; r=r[...,IU[0],IU[1],:] if same else r.flatten(2,3); r0,r1=r[:,:-1],r[:,1:]; v=r1-r0; vv=v.square().sum(-1); u=-(r0*v).sum(-1)/(vv+1e-3); by_=((u>0)&(u<1)).float().detach(); m=((r0+u.clamp(0,1)[...,None]*v).square().sum(-1)+1e-3).sqrt(); s=(vv+1e-4).sqrt()/.2
    f=torch.cat([(torch.sigmoid((torch.tensor([.8,1.5,2.2,3.2])-m[...,None])/.25)*(by_*g)[...,None]).sum(2) for g in(torch.sigmoid((s-3.5)/.6)*torch.sigmoid((8-s)/.6),torch.sigmoid((s-8)/.6))],-1); return torch.cat([f[:,:1]*0,f],1)
def onball(x,h,b=None):                   # the man with the ball (as much as he has it), who is on him, and the ball between men
    q=lambda a:(a.square().sum(-1)+1e-4).sqrt(); o,d=x[:,:,:5],x[:,:,5:]; rim=torch.tensor([5.25,25.]); w=(h[:,:,:5,0]+1)/2; v=torch.zeros_like(x); v[:,1:]=(x[:,1:]-x[:,:-1])/.2; vo=q(v[:,:,:5]); u=rim-o; u=u/q(u)[...,None]; od=q(o[:,:,:,None]-d[:,:,None]).sort(3)[0]; r=d-o; al=(r*u).sum(-1); T=lambda z,c,k:(sg(z,c,k)*w[...,None]).sum(2)
    ch=torch.zeros_like(w); ch[:,1:]=(w[:,1:]-w[:,:-1]).abs(); dr=(h[:,:,:5,1]+1)/2*w; t=w.sum(2,keepdim=True)
    P=lambda a,c:q(a[:,:,:,None]-c[:,:,None]).flatten(2); nr=lambda z,c,k:torch.exp(-((z[...,None]-torch.tensor(c))/torch.tensor(k))**2).sum(2); I5=IU[0]*5+IU[1]; fine=torch.cat([nr(P(o,d),[.7,1.4,2.1,2.8,3.5,4.3,5.3,6.5],[.5,.5,.5,.5,.5,.6,.8,.9]),nr(P(o,o)[...,I5],[1.,2.2,3.4,4.8],[.9,.8,.8,1.]),nr(P(d,d)[...,I5],[1.,2.2,3.4,4.8],[.9,.8,.8,1.])],-1)      # (how near exactly, as near as they get: nobody through anybody, and as often shoulder to shoulder as they are)
    fine=torch.cat([fine,by(o,d,False),by(o,o,True),by(d,d,True)],-1)
    AC=[1,2,3,4,5,6,8,10,13,17]; st=torch.stack([torch.cat([torch.zeros_like(w[:,:k,0]),(w[:,k:]*w[:,:-k]).sum(2)],1) if k<w.shape[1] else torch.zeros_like(w[:,:,0]) for k in AC],-1); fine=torch.cat([fine,st,st*b['G'][:len(x),7][:,None,None]],-1)      # (the same man still has it so long after: how long each has it, and how soon he shoots)
    return torch.cat([fine,t,ch.sum(2,keepdim=True),dr.sum(2,keepdim=True),(1-t.clamp(max=1)),T(vo,[1.,3,6,9,13],.5),T((v[:,:,:5]*u).sum(-1),[-4.,-1,2,6,10],.6),T(od[...,0],[2.5,4,5.5,7.5,10],.4),T(od[...,1],[6.,9,13],.7),T(q(o-rim),[6.,12,18,24,28],1.),T(q(r),[3.,4.5,6,9],.4),T(al,[1.5,3,4.5,6.5,9],.4),(sg(vo,[1.,3,6,9,13],.5)*dr[...,None]).sum(2)],-1)
def alls(x,b,h): c,w=QS[0]; return torch.cat([feats(x,b),onball(x,h,b),torch.sigmoid((c-torch.cat([group(x,b),more(x,h)],-1)[...,None])/w).flatten(2),cells(x,h)],-1)
def feats(x,b):                    # (B,M,F)
    q=lambda a:(a.square().sum(-1)+1e-4).sqrt(); o,d=x[:,:,:5],x[:,:,5:]; rim=torch.tensor([5.25,25.]); P=lambda a:q(a[:,:,:,None]-a[:,:,None]); dd,oo,od=P(d),P(o),q(o[:,:,:,None]-d[:,:,None]); C,W=[1.,3,5,7.5,11,15,20,27],[1.5,1.6,1.8,2.4,3,4,5,7]
    f=[rb(dd[:,:,IU[0],IU[1]],C,W).mean(2),rb(oo[:,:,IU[0],IU[1]],C,W).mean(2),sg((dd+E5).amin((2,3)),[3.,5,8]),sg((oo+E5).amin((2,3)),[4.,6,10]),sg((dd+E5).amin(3),[3.,5,8,12]).mean(2),sg((oo+E5).amin(3),[4.,6,10,15]).mean(2)]
    hm=q(o-d); near=od.amin(3); f+=[rb(hm,C,W).mean(2),sg(near,[2.5,4,6,9,12.]).mean(2),sg(near.amax(2),[6.,9,12,16]),rb(od.reshape(*od.shape[:2],25),C,W).mean(2)]
    ro,rd=q(o-rim),q(d-rim); R,RW=[2.,6,11,16,21,25,30,40],[3.,3.5,4,4,4,4,5,9]; f+=[rb(ro,R,RW).mean(2),rb(rd,R,RW).mean(2),sg(ro.sort(2)[0],[8.,18,26],1.5).flatten(2),sg(rd.sort(2)[0],[6.,12,20],1.5).flatten(2)]
    u=rim-o; u=u/q(u)[...,None]; r=d-o; al=(r*u).sum(-1); ac=(r[...,0]*u[...,1]-r[...,1]*u[...,0]).abs(); f+=[rb(al,[-4.,0,3,6,10,16],[3.,2.5,2.5,3,4,6]).mean(2),rb(ac,[0.,2,5,9,15],[1.5,2,3,4,6]).mean(2)]
    v=torch.zeros_like(x); v[:,1:]=(x[:,1:]-x[:,:-1])/.2; s=q(v); a=torch.zeros_like(x); a[:,1:]=(v[:,1:]-v[:,:-1])/.2; A=q(a); f+=[g(z).mean(2) for z,g in((s[:,:,:5],lambda k:sg(k,[.7,1.5,3,5,8,12,16],.4)),(s[:,:,5:],lambda k:sg(k,[.7,1.5,3,5,8,12,16],.4)),(A[:,:,:5],lambda k:sg(k,[2.,5,9,14,20,30],1.)),(A[:,:,5:],lambda k:sg(k,[2.,5,9,14,20,30],1.)))]
    f+=[rb(o[...,1],[1.5,7,14,25,36,43,48.5],[2.5,4,5,7,5,4,2.5]).mean(2)]; cn=torch.sigmoid((15-o[...,0])/.8)*(torch.sigmoid((5-o[...,1])/.6)+torch.sigmoid((o[...,1]-45)/.6)); f+=[torch.stack([cn.amax(2),cn.mean(2)],-1)]; return torch.cat(f,-1)
def more(x,h):                     # (B,M,R) round the ball, each man and his guard, and how sharply they go
    q=lambda a:(a.square().sum(-1)+1e-4).sqrt(); o,d=x[:,:,:5],x[:,:,5:]; rim=torch.tensor([5.25,25.]); w=(h[:,:,:5,0]+1)/2; t=w.sum(2,keepdim=True); wn=w/(t+.05); bp=(wn[...,None]*o).sum(2)+(1-wn.sum(2,keepdim=True))*o.mean(2); v=torch.zeros_like(x); v[:,1:]=(x[:,1:]-x[:,:-1])/.2; ac=torch.zeros_like(x); ac[:,1:]=(v[:,1:]-v[:,:-1])/.2
    db=q(d-bp[:,:,None]).sort(2)[0]; ob=q(o-bp[:,:,None]).sort(2)[0]; L=q(bp-rim)[...,None]; u=(rim-bp)/L; r=d-bp[:,:,None]; al=(r*u[:,:,None]).sum(-1).clamp(min=torch.zeros(()),max=L); ln=q(r-al[...,None]*u[:,:,None]).sort(2)[0][:,:,:2]; hv=(wn[...,None]*v[:,:,:5]).sum(2); gp=q(o-d); sag=q(o-rim)-q(d-rim); vo,vd=v[:,:,:5],v[:,:,5:]; mi=(vo*vd).sum(-1)/(q(vo)*q(vd)+1); am=q(ac)
    n=9; mv=lambda a:(lambda c:torch.cat([c[:,:n]/torch.arange(1,n+1)[None,:,None],(c[:,n:]-c[:,:-n])/n],1))(a.cumsum(1)); vs=(v+torch.cat([v[:,:1],v[:,:-1]],1))/2; a2=torch.zeros_like(x); a2[:,2:]=(vs[:,2:]-vs[:,:-2])/.4; am2=mv(q(a2)); sp=q(vs); sm=mv(sp); sd=(mv(sp.square())-sm.square()).clamp(min=1e-3).sqrt(); pv=mv(v.transpose(2,3).flatten(2)).view(*v.shape[:2],2,10).transpose(2,3); un_=q(pv)/(sm+.5)      # (each man's last 1.8 s: how much he pushes, how fast, how unsteady, how straight)
    k_=q(o-bp[:,:,None]).detach().argsort(2); by=lambda a:a.gather(2,k_); m5=lambda a:q(torch.cat([a[:,1:6]-a[:,:1],a[:,5:]-a[:,:-5]],1)[:,:a.shape[1]]); m5o,m5d=m5(o),m5(d); nb=torch.cat([by(q(vo)),by(m5o),by(m5d),by(q(o-rim)),by(gp)],-1)      # (each mate by how near the ball he is: how fast he goes, how far in a second, he and his guard, how far out he is)
    return torch.cat([nb,t,db,ob[:,:,1:],L,bp,ln,q(hv)[...,None],(hv*u).sum(-1,keepdim=True),(wn*am[:,:,:5]).sum(2,keepdim=True),(wn*gp).sum(2,keepdim=True),(wn*mi).sum(2,keepdim=True),gp.sort(2)[0],sag.sort(2)[0],mi.sort(2)[0],am[:,:,:5].sort(2)[0],am[:,:,5:].sort(2)[0]]+[a[:,:,g].sort(2)[0] for a in(am2,sm,sd,un_) for g in(slice(0,5),slice(5,10))]+[mv(mi).sort(2)[0],mv(gp).sort(2)[0]],-1)
def cells(x,h):                    # (B,M,240) each mate by how near the ball he is, where he is and how fast he goes, both at once: over 2 s (stands, drifts, moves, cuts) and just now
    q=lambda a:(a.square().sum(-1)+1e-4).sqrt(); o=x[:,:,:5]; w=(h[:,:,:5,0]+1)/2; t=w.sum(2,keepdim=True); wn=w/(t+.05); bp=(wn[...,None]*o).sum(2)+(1-wn.sum(2,keepdim=True))*o.mean(2); k_=q(o-bp[:,:,None]).detach().argsort(2); by=lambda a:a.gather(2,k_); v=torch.zeros_like(o); v[:,1:]=(o[:,1:]-o[:,:-1])/.2; v=q(v)
    n=10; c=v.cumsum(1); sm=torch.cat([c[:,:n]/torch.arange(1,n+1)[None,:,None],(c[:,n:]-c[:,:-n])/n],1); L=by(q(o-torch.tensor([5.25,25.]))); g=torch.sigmoid((L[...,None]-torch.tensor([14.,21.,25.5]))/1.); R=torch.stack([1-g[...,0],g[...,0]-g[...,1],g[...,1]-g[...,2],g[...,2]],-1)
    f=lambda z,c,k:torch.sigmoid((torch.tensor(c)-z[...,None])/torch.tensor(k)); A=torch.cat([f(by(sm),[.55,1.,1.8,3.,4.7,7.5],[.08,.12,.2,.3,.4,.6]),f(by(v),[.5,1.2,2.5,5,8.5,13],[.1,.2,.3,.5,.7,1.])],-1); sl=f(by(sm),[1.9],[.3]); yy=o[...,1]; e_=by(torch.minimum(yy,50-yy)); xx=by(o[...,0]); fi=torch.cat([f(L,[20.5,21.5,22.2,22.8,23.3,23.8,24.5,25.5,27.5],[.4,.3,.25,.25,.25,.25,.3,.4,.6]),f(e_,[1.,2.,2.8,3.6,5,8,14],[.3,.3,.3,.3,.5,.8,1.5]),f(xx,[1.5,4,7,10,15,23],[.5,.6,.8,.9,1.,1.5])],-1); rk=lambda a:torch.cat([a[:,:,1:3].mean(2),a[:,:,3],a[:,:,4]],-1)      # (where exactly the ones who stand there stand, and the ones who go by: the corner is a foot wide)
    return torch.cat([(A[...,None]*R[...,None,:]).flatten(2),rk(fi*sl),rk(fi)],-1)
def two(x,h):                      # (B,M,5,F) each man and who is on him, (B,M,5,K) what he is doing just then: who is how near him, on which side, how fast each goes, each of it apart for a man who has just caught it, has had it a while, is about to get it, stands far from it, runs, stands
    q=lambda a:(a.square().sum(-1)+1e-4).sqrt(); o,d=x[:,:,:5],x[:,:,5:]; rim=torch.tensor([5.25,25.]); v=torch.zeros_like(x); v[:,2:]=(x[:,2:]-x[:,:-2])/.4; vo,vd=v[:,:,:5],v[:,:,5:]; u=rim-o; L=q(u); u=u/L[...,None]; S=q(vo); ga=lambda a,i:a[:,:,None].expand(-1,-1,5,-1,-1).gather(3,i[...,None,None].expand(*i.shape,1,2))[:,:,:,0]
    D_=q(o[:,:,:,None]-d[:,:,None]); near,i=D_.detach().topk(2,dim=3,largest=False); dn,vn=ga(d,i[...,0]),ga(vd,i[...,0]); d2=q(ga(d,i[...,1])-o); F_=[]; dt=lambda a,c:(a*c).sum(-1)
    for a,va in((dn,vn),(d,vd)):
        r=a-o; n=q(r); F_+=[sg(n,[2.,3.2,4.5,6,8,11,15],.35),sg(dt(r,u),[-1.5,0,1.5,3,4.5,6.5,10],.35),sg(r[...,0]*u[...,1]-r[...,1]*u[...,0],[-5.,-2.2,-1,-.35,.35,1,2.2,5],.2),sg(q(va),[1.,2.5,5,8,12],.4),sg(dt(vo-va,r)/n,[-6.,-2.5,-.8,.8,2.5,6],.4),sg(q(vo-va),[1.,2.2,4,7,11],.35),sg(dt(vo,va)/(S*q(va)+1),[-.3,.3,.7,.9],.08)]
    ac=torch.zeros_like(x); ac[:,1:]=(v[:,1:]-v[:,:-1])/.2; F_+=[sg(S,[1.,2.5,5,8,12],.4),sg(dt(vo,u),[-6.,-2,0,2,6,11],.5),sg(q(ac[:,:,:5]),[2.5,6,12,20],.8),sg(q(ac[:,:,5:]),[2.5,6,12,20],.8),sg(d2,[4.,6,9,13],.5),sg(94-o[...,0],[-2.,-1,-.3,.5,2,5,9],.35)]; r0,r1=dn-o,d-o; F_+=[torch.stack([q(r0).clamp(max=22),(r0*u).sum(-1).clamp(-10,20),q(r1).clamp(max=22),(r1*u).sum(-1).clamp(-10,20),(r1[...,0]*u[...,1]-r1[...,1]*u[...,0]).abs().clamp(max=15),(q(dn-o).clamp(max=22)-7).clamp(min=0)],-1)]; F_=torch.cat(F_,-1)      # (and how near in feet: past the last mark above, or well between two, nothing else says it)
    with torch.no_grad():
        w=(h[:,:,:5,0]>0).float(); M=w.shape[1]; r=torch.zeros_like(w); c=torch.zeros_like(w[:,0])
        for m in range(M): c=(c+1)*w[:,m]; r[:,m]=c
        sh=lambda k:torch.cat([w[:,k:],w[:,:k]*0],1) if k>0 else torch.cat([w[:,k:]*0,w[:,:k]],1); off=1-w; has=w.sum(2,keepdim=True); come=off*(sh(1)+sh(2)+sh(3)).clamp(max=1); gave=off*(sh(-1)+sh(-2)+sh(-3)).clamp(max=1)*(1-come); bp=(w[...,None]*o).sum(2); db=q(o-bp[:,:,None]); I=lambda a,lo,hi:((a>=lo)&(a<hi)).float(); of=off*has*(1-come)*(1-gave)
        C=[I(r,1,2),I(r,2,5),I(r,5,11),I(r,11,999)]+[w*I(S,*k) for k in((0,3),(3,7),(7,99))]+[w*I(L,*k) for k in((0,10),(10,18),(18,26),(26,42))]+[come,gave]+[of*I(db,*k) for k in((0,13),(13,20),(20,29),(29,99))]+[of*I(S,*k) for k in((0,1.8),(1.8,5),(5,9),(9,99))]+[of*I(L,*k) for k in((0,10),(10,20),(20,27),(27,50))]
        C=torch.stack(C,-1)*(o[...,:1]<46)
    return F_,C
JT=[None]; NJT=1536
def joint(x,b,h):                  # how all of it goes together: waves over three of them at a time, now and a second before
    if JT[0] is None: return None
    mu,sd,I,W,ph=JT[0]; V=torch.cat([group(x,b),more(x,h)],-1); V=torch.tanh((V-mu)/sd/2.5)*2.5; V=torch.cat([V,torch.cat([V[:,:1].expand(-1,5,-1),V[:,:-5]],1)],-1); return torch.cos((V[:,:,I]*W).sum(-1)+ph)
def early(b,h):                    # (B,M,16) how it began, and how long ago: off a basket, a board, a steal, a dead ball; the ball loose, and another's
    c,t=b['cls'][:,None],b['beg'][:,None]+h*.2; return torch.stack([((c==k)&(t>=lo)&(t<hi)).float() for k in range(4) for lo,hi in((0,2.05),(2.05,4.5),(4.5,8))]+[((c==3)&(t<0)).float(),((c==4)&(t<1.05)).float(),((c==4)&(t>=1.05)).float(),((c==5)&(t>-99)).float()],-1)
def after(x,b,h):                  # (B,M,5,6) the shooter as it leaves his hand, a second on, and later: off a shot at the rim, off any other
    t=b['beg'][:,None]+h*.2; w=((b['cls']==4)[:,None]&(b['A'][:,:5,2]>0)).float(); r=(b['G'][:,29:31].sum(1)>0)[:,None]; S=torch.stack([((t>=lo)&(t<hi)&(r==q)).float() for q in(True,False) for lo,hi in((-9,.65),(.65,1.25),(1.25,99))],-1); return S[:,:,None]*w[:,None,:,None]
def throws(x,ball,b,h):            # (B,M,5,2) the one out there with it after a basket or a dead ball, and as he throws it in
    w=(ball[:,:,:5,0]>0).float(); w=w*(x[:,:,:5,0]>84)*(((b['cls']==0)|(b['cls']==3))[:,None]&(b['beg'][:,None]+h*.2<3.5))[...,None].float(); g=w*torch.cat([(ball[:,1:,:5,0]<=0).float(),w[:,:1]*0],1); return torch.stack([w,g],-1).detach()
def lets(ball,b):                  # (B,M,5,20) the man who shoots it as he lets go, just before, and before that: a three he has just caught, one he has had a while, from nearer, at the rim; and as he catches that three, and while it is on its way to him
    w=(ball[:,:,:5,0]>0).float(); B,M=w.shape[:2]; e=torch.arange(M-1,-1,-1)[None]; s=(b['A'][:,:5,2]>0).float(); k=b['G'][:,:4]; r=torch.cumprod(w.flip(1),1).sum(1); r=(r*s).sum(1); three=k[:,3]; cs=three*(r<=5.5); own=three*(r>5.5); at=torch.stack([e==0,(e>=1)&(e<=2),(e>=3)&(e<=6)],-1).float()
    S=torch.stack([cs,own,k[:,2],k[:,0]+k[:,1]],-1); c0=(e==(r[:,None]-1)).float()*cs[:,None]; fl=((e>=r[:,None])&(e<r[:,None]+3)).float()*cs[:,None]; g=b['G'][:,4:6]*12; deep=(((g[:,0]+17.75).square()+g[:,1].square())>25.25**2).float(); S=torch.cat([S,S[:,:2]*deep[:,None]],-1); O=torch.cat([(at[:,:,:,None]*S[:,None,None,:]).expand(B,-1,-1,-1).flatten(2),c0[...,None],fl[...,None]],-1); return (O[:,:,None]*s[:,None,:,None]).detach()      # (and threes from well behind the line by themselves: our leagues take far more of them than the NBA of 2015-16)
NL=20
BEK=[torch.tensor([0.]*(NBIN+3)+[.985]*16)[:,None],torch.tensor([0.]*25+[.985]*8+[.99]*NL)[:,None]]
class Sums:
    def __init__(s,KS,be=.95): s.be=be; s.S={}; s.KS=KS; s.J=False; s.w=None
    def feet(s,n): w=torch.ones(n); w[-6:]=FEET; return w*n/(n-6)*(33+NL)/33      # (the rest pulls as hard as it did without these)
    def nigh(s,n):                 # (of the shooter: how near the man on him is counts for most)
        w=torch.ones(NL,n); i=list(range(7))+list(range(42,49))+list(range(n-6,n)); w[:,i]=NEAR; return torch.cat([torch.ones(33,n),w])
    def far(s,n,x,h,b):            # (how it goes round the ball counts for more: few of the sums say it, and it is what one watches)
        if s.w is None or len(s.w)!=n:
            with torch.no_grad(): nf,no,ng=feats(x[:1],b).shape[-1],onball(x[:1],h[:1],b).shape[-1],group(x[:1],b).shape[-1]
            w=torch.ones(n); w[nf:nf+no]=4; 
            if n>nf+no: w[nf+no+ng*6:nf+no+(ng+45)*6]=4; w[-372:]=4
            s.w=w/w.mean()
        return s.w
    def tot(s,x,b,un,ball):
        f=alls(x,b,ball); h=un[:,:,0,0].cumsum(1); w=un[:,:,0,0]; k=((h-1)//10).clamp(0,NBIN-1).long(); e=(x.shape[1]-torch.arange(x.shape[1])); e=(e>5).long()+(e>15).long()+(e>30).long(); O=torch.cat([F.one_hot(k,NBIN).float(),F.one_hot(e[None].expand(len(x),-1),4).float()[...,:3],early(b,h)],-1)*w[...,None]; (j,C)=two(x,ball) if s.J else (None,None); C=None if C is None else torch.cat([C,after(x,b,h),throws(x,ball,b,h),lets(ball,b)],-1); O2=None if C is None else C*w[:,:,None,None]
        S=lambda f,O:(torch.einsum('bmk,bmf->kf',O,f),torch.einsum('bmk,bmf->kf',O,f.detach()**2),O.sum((0,1))[:,None])
        if not s.J: return (S(f,O),)
        fl=lambda a:a.flatten(1,2); return S(f,O),S(fl(j),fl(O2))
    def __call__(s,key,x,ball,b,un):
        with torch.no_grad(): R_=s.tot(b['x'],b,un,b['ball'])
        G_=s.tot(x,b,un,ball); L=[]; Off=[]
        for q,((R,R2,N),(G,_,_n),B_) in enumerate(zip(R_,G_,(s.be,s.be))):
            o=s.S.get((key,q)) or dict(R=R*0,R2=R2*0,G=R*0,N=N*0,NG=N*0,c=0); be=min(B_,1-1/(o['c']+1)); be=torch.maximum(torch.tensor(be),BEK[q].clamp(max=1-1/(o['c']+1))); nw=dict(R=be*o['R']+(1-be)*R,R2=be*o['R2']+(1-be)*R2,G=(be*o['G']+(1-be)*G.detach()),N=be*o['N']+(1-be)*N,NG=be*o['NG']+(1-be)*(_n if q else N),c=o['c']+1); s.S[(key,q)]=nw
            n=nw['N'].clamp(min=1e-3); sd=(nw['R2']/n-(nw['R']/n)**2).clamp(min=1e-4 if q==0 else 6e-3).sqrt(); wt=(n/(n+20.)); ng=nw['NG'].clamp(min=1e-3); gr=((nw['G']/ng-nw['R']/n)/sd).detach(); Off.append((gr.square()*wt).mean()); L.append((2*gr*wt*(G/ng/sd)*(s.far(gr.shape[1],x,ball,b) if q==0 else torch.tensor([2.5]*13+[OFFB]*12+[2.5]*8+[LETS]*NL)[:,None]/1.8*(1 if q==0 else s.feet(gr.shape[1])*s.nigh(gr.shape[1])))).mean()*min(1.,nw['c']/8))      # (its pull: along how far the sums are off now)
        return L,Off
