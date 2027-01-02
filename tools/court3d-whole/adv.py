# adv.py GEN.pt OUT.pt MIN [K] [resume] : teach the net to do it in K passes, by a judge of whole possessions (a net of the same make, begun from the same weights)
import sys,time,copy,os,numpy as np,torch,torch.nn as nn,torch.nn.functional as F,threading,queue,math
from wm import *
from sums import Sums,marks,hard
from fisher import Fisher,chans,team
RF=float(os.environ.get('RF',1.)); MF=float(os.environ.get('MF',300.))
E=lambda k,v:float(os.environ.get(k,v))
gen_,out,mins=sys.argv[1],sys.argv[2],float(sys.argv[3]); KS=int(sys.argv[4]) if len(sys.argv)>4 else 2
LG,LD=E('LG','5e-5'),E('LD','1e-4'); BS=int(E('BS',24)); LAM=E('LAM',20); SIG=E('SIG',.1); DN=E('DN',.01); ENDW=E('ENDW',.003); TSP=E('TSP',1.); HN=E('HN',.15); AFT=E('AFT',.2); MW=E('MW',1.); RM=E('RM',1.); RJ=E('RJ',1.); MJ=E('MJ',30.); LOW=E('LOW',.4)
TS={2:[1,.35,0],3:[1,.4,.1,0],4:[1,.4,.12,.035,0]}      # (who stands how near whom is made out with little noise left)
def sched(K): return [float(v) for v in (os.environ['TSV'].split(',') if 'TSV' in os.environ else TS[K])]
NX=17; KB=int(E('KB',1))       # (KB: who has the ball is settled before the last pass: in it the men are laid round the ball as it goes, clean)
class Judge(nn.Module):
    def __init__(s,wm): super().__init__(); s.b=copy.deepcopy(wm); s.h1=nn.Linear(s.b.d+NX,s.b.d); s.h2=nn.Linear(s.b.d,1); nn.init.zeros_(s.h2.weight); nn.init.zeros_(s.h2.bias)
    def forward(s,z,x,h,b,t): return s.h2(F.silu(s.h1(torch.cat([s.b.body(z,x,h,b,t),crowd(x,b)],-1))))[...,0]      # (B,T,A): each man, each 0.4 s
    def take(s,o):
        w=o['h1.weight']
        if w.shape[1]<s.b.d+NX: o['h1.weight']=torch.cat([w,torch.randn(len(w),s.b.d+NX-w.shape[1])*.02],1)
        [o.setdefault(k,v) for k,v in s.state_dict().items() if '.asd.' in k]; s.load_state_dict(o)
def seen(z,h,b,un,base,t,ez,eh,ball):          # what the judge sees of a play: a little noise on all of it, so it judges the play, not the last decimal; who has it only as clearly as HN lets it
    tt=t[:,None,None,None]; zt=((1-tt)*z+tt*ez)*un; th=tt.clamp(min=HN); ht=torch.where(un>0,(1-th)*h+th*eh,ball); return zt,base+integ(zt),ht
def roll(net,b,un,base,ts,s,grad,z0=None):             # play it from noise to pass s of the K; the last pass with its gradient
    B,M,A,_=b['x'].shape; zn=torch.randn(B,M,A,2)*un; hn=torch.randn(B,M,A,2); p,ph=(None,None) if z0 is None else (z0,b['ball'])      # (z0: begun from the NBA's own play with this pass's noise on it: the two then differ in just what this pass has to do)
    for k in range(s+1) if z0 is None else (s,):
        a=ts[k]
        if k: zn=((1-a)*p+a*torch.randn(B,M,A,2))*un; hn=(1-a)*ph+a*torch.randn(B,M,A,2)
        last=KB and k>=2; h0=ph
        with torch.set_grad_enabled(grad and k==s): p,ph,y=net(zn,base+integ(zn),torch.where(un>0,h0 if last else hn,b['ball']),b,torch.full((B,),float(a))); p,off=pin(fuse(p,y,base,un,b),b,base,un); ph=h0+0*ph if last else ph
        if k<s: p,ph=p.detach(),hard(ph,base+integ(p),b).detach()
    return p,ph,off
def fixed(b): return (ends(b)[0]+b['hason']*(b['G'][:,11:14].sum(1)==0)[:,None]).clamp(max=1)
def step(net,x,ph,un,b): u=un[:,:,0,0]>0; return x+net.asd(x,(ph[...,0]>0).float()*u[...,None],u,fixed(b))[0]      # (two about to meet step round each other: aside.py)
@torch.no_grad()
def play(net,b,K,gen=None):                    # K passes, fresh noise each (whole.c's mode 1)
    ts=sched(K); x0=b['x']; B,M,A,_=x0.shape; un=(~b['known']&~b['pad'])[:,:,None,None].float(); base=free(x0,un,b); R=lambda:torch.randn(B,M,A,2,generator=gen); NZ=E('NZ',1); zn=R()*un*NZ; hn=R(); ph=None
    for k in range(K):
        a=ts[k]
        if k: zn=((1-a)*p+a*NZ*R())*un; hn=(1-a)*ph+a*R()
        last=KB and k>=2; h0=ph; p,ph,y=net(zn,base+integ(zn),torch.where(un>0,h0 if last else hn,b['ball']),b,torch.full((B,),float(a))); p,_=pin(fuse(p,y,base,un,b),b,base,un); ph=hard(h0 if last else ph,base+integ(p),b)
    return step(net,base+integ(p),ph,un,b),torch.where(un>0,ph,b['ball'])
if __name__=='__main__':
    S0=int(E('S0',0))      # (S0: how many steps the mean already goes back)
    torch.manual_seed(int(time.time())); D=Data(); C=torch.load(gen_); net=WM(**{k:C[k] for k in('d','h','L','mlp')}); net.load_state_dict(grow(C['ema'],net)); J=Judge(net)
    if 'J' in C: J.take(C['J']); net.load_state_dict(grow(C['net'],net))
    ema=copy.deepcopy(net); 
    if 'J' in C: ema.load_state_dict(grow(C['ema'],net))
    EM=E('EM',.999); og=torch.optim.AdamW(net.parameters(),lr=LG,betas=(0.,.99),weight_decay=.001); oj=torch.optim.AdamW(J.parameters(),lr=LD,betas=(0.,.99),weight_decay=.001); ts=sched(KS); print('passes',KS,ts,'BS',BS,flush=True)
    z=D.Z; i=D.trip; sx=np.where(z['h'][i]>0,94-z['spot'][i,0],z['spot'][i,0]); sy=z['spot'][i,1]; w=1+(E('DEEP',4)-1)*((z['kind'][i]==3)&(np.hypot(sx-5.25,sy-25)>25.25)&(sx<47)); hw=z['how'][i]; w=w*np.where(hw==4,E('STL',1.),1.); pt=w/w.sum(); print('threes from well behind the line',float(pt[w>1].sum()),'of the trips, were',float((w>1).mean()),flush=True)      # (each asked about more often, the NBA's and ours alike: our leagues' shots come from there)
    gTe={}          # (how hard the man-and-guard sums pull as a rule: a batch that has little for them to say, all of it after a shot, is pulled that much less, not as hard by the little there is)
    q=queue.Queue(6)
    def feed(seed):
        rng=np.random.default_rng(seed); ln=D.Z['e']
        while True:
            n=int(BS*16*(1-AFT)); I=np.r_[rng.choice(D.trip,n,p=pt),rng.choice(D.aft,BS*16-n)]; c=np.array([D.start(i,rng) for i in I]); L=np.minimum(ln[I]-c,240)/2+10; o=np.argsort(L+rng.random(len(I))*2); I,c,L=I[o],c[o],L[o]; cut=[0]
            for j in range(len(I)):
                if (j+1-cut[-1])*L[j]>BS*64 or j+1-cut[-1]>BS*4: cut.append(j)
            cut.append(len(I))
            for k in rng.permutation(len(cut)-1):
                if cut[k+1]-cut[k]>3: q.put(D.batch(I[cut[k]:cut[k+1]],rng,c[cut[k]:cut[k+1]]))
    threading.Thread(target=feed,args=(int(time.time()),),daemon=True).start(); rs=np.random.default_rng()
    def prep(b): un=(~b['known']&~b['pad'])[:,:,None,None].float(); z0=innov(b['x'],un,b); w=un[:,:,0,0].view(len(un),-1,PATCH).amax(2)[:,:,None]; return un,z0,b['x']-integ(z0),w
    def lev(B,s): lo=ts[s+1]; a=torch.where(torch.rand(B)<.6,torch.full((B,),.02),torch.rand(B)*.3); return torch.where(torch.rand(B)<LOW,a,lo+torch.rand(B)*.35) if lo>0 else a      # each pass as real as the noise that goes back on it lets one see
    marks(D,np.random.default_rng(3)); SU=Sums(KS,E("BE",.95)); SU.J=True; RG=E('RG',1.5); so2=np.zeros(2*KS); FRL=E('FRL',.6); PS=[.25,.3,.3,.15] if KS==4 else [1/KS]*KS; FS=[Fisher(D,np.random.default_rng(4)),Fisher(D,np.random.default_rng(5),seed=12,see=team)]; EV_=int(E('EVJ',4)); ld=nj=torch.zeros(()); sep=.5; pen=False; gM=0.; dn=torch.zeros(()); gA=.05; fq=0; gK=0.; fd={}; ft=[[],[]]
    def cut(x,b,un):               # up to the shot, or up to some moment before it
        M=x.shape[1]; n=un[:,:,0,0].sum(1).long()
        if rs.random()<.3:          # (or the first seconds of it: off a board or a steal, off a basket or a dead ball)
            l=int(rs.integers(2)); c=b['cls']; i=torch.nonzero((((c==1)|(c==2)) if l else ((c==0)|(c==3)))&(b['beg']>-.5)&(b['beg']<2.5)&(n>=12))[:,0]
            if len(i)>=6: return (M-n[i]+torch.minimum(torch.randint(6,33,(len(i),)),n[i]-1)),2+l,i
        e=torch.full((len(x),),M-1); i=torch.arange(len(x))
        return (e,0,i) if rs.random()<.6 else (M-1-(torch.rand(len(x))*(n-12).clamp(min=0)*.8).long()-5,1,i)
    gA=gM=gO=0.; gQ=0.; so=np.zeros((2*KS,2)); jn=0; gl=0.; PE=int(E('PE',4)); t0=time.time(); step=0; ac=np.zeros(10)
    while (time.time()-t0)/60<mins:
        step+=1; wu=min(1,step/100); full=step%EV_==0; fq=int(rs.integers(2)); FI=FS[fq]
        # the judge
        for _ in range(int(E('NJ',1)) if full else 0):
            b=q.get(); un,z0,base,w=prep(b); B=len(un); s=int(rs.integers(KS)); fr_=s>0 and rs.random()<FRL; zf,hf,_=roll(net,b,un,base,ts,s,False,z0 if fr_ else None); hf=hard(hf,base+integ(zf),b); t=lev(B,s); R=lambda:torch.randn(z0.shape); ez,eh=R(),R(); N=w.sum()*10
            r=J(*seen(z0,b['ball'],b,un,base,t,ez,eh,b['ball']),b,t); f=J(*seen(zf,hf,b,un,base,t,ez,eh,b['ball']),b,t); ld=(F.softplus(f-r)*w).sum()/N
            jn+=1; pen=jn%PE==0; gp=torch.zeros(())
            if pen: qz,qh=R()*SIG,R()*SIG; pr=J(*[u for u in seen(z0+qz,b['ball']+qh,b,un,base,t,ez,eh,b['ball'])],b,t); pf=J(*[u for u in seen(zf+qz,hf+qh,b,un,base,t,ez,eh,b['ball'])],b,t); gp=(((pr-r)**2+(pf-f)**2)*w).sum()/N
            if s>=1 and b['x'].shape[1]>=16:
                with torch.no_grad(): e,q_,i_=cut(b['x'],b,un); b_={'A':b['A'][i_]}; ky=(s+KS*fr_ if q_<2 else 10+s,q_); FI.add(ky,FI.phi(FI.see(b['x'][i_],b['ball'][i_],b_,e)),FI.phi(FI.see((base+integ(zf))[i_],torch.where(un>0,hf,b['ball'])[i_],b_,e)))
            oj.zero_grad(); (ld+LAM*PE*gp).backward(); nj=torch.nn.utils.clip_grad_norm_(J.parameters(),5.); [g.update(lr=LD*wu) for g in oj.param_groups]; oj.step()
            with torch.no_grad(): mr,mf=[(u*w).sum((1,2))/w.sum((1,2))/10 for u in(r,f)]; cl=t<.05; sep=(mr[cl][:,None]>mf[cl][None]).float().mean().item() if cl.any() else .5
        # the net
        b=q.get(); un,z0,base,w=prep(b); B=len(un); s=int(rs.integers(KS)) if full else int(rs.choice(KS,p=PS)); fr_=s>0 and rs.random()<FRL; zf,hf,off=roll(net,b,un,base,ts,s,True,z0 if fr_ else None); N=w.sum()*10; zd,hd=zf.detach().requires_grad_(),hf.detach().requires_grad_(); gJ=torch.zeros_like(zd); hd.grad=torch.zeros_like(hd); lg=torch.zeros(())
        if full:
            t=lev(B,s); ez,eh=torch.randn(z0.shape),torch.randn(z0.shape)
            for p in J.parameters(): p.requires_grad_(False)
            with torch.no_grad(): r=J(*seen(z0,b['ball'],b,un,base,t,ez,eh,b['ball']),b,t)
            f=J(*seen(zd,hard(hd,base+integ(zd),b),b,un,base,t,ez,eh,b['ball']),b,t); lg=(F.softplus(r-f)*w).sum()/N; lg.backward(); gJ=zd.grad; zd.grad=None
            for p in J.parameters(): p.requires_grad_(True)
            gA=.9*gA+.1*gJ.norm().item()
        c=c4=0.; gS=gB=gT=torch.zeros(())
        if full or step%2:             # (the sums pull as hard as the judge, no harder)
            hd2=hf.detach().requires_grad_(); sk=s+KS*fr_; ls,o_=SU(sk,base+integ(zd),torch.where(un>0,hard(hd2,base+integ(zd),b),b['ball']),b,un); o_=torch.stack(o_).numpy(); so[sk]=.9*so[sk]+.1*o_[0] if so[sk].any() else o_[0]; gS,gB=torch.autograd.grad(ls[0],[zd,hd2],retain_graph=True); gT,=torch.autograd.grad(ls[1],[zd]); so2[sk]=.9*so2[sk]+.1*o_[1] if so2[sk] else o_[1]; gt_=gT.norm().item(); gTe[sk]=.95*gTe.get(sk,gt_)+.05*gt_; c4=min(RG*gA/max(gTe[sk],.5*gt_,1e-9),MW*2)*min(1.,(float(o_[1])/(E('OREF',.01) if not fr_ else E('OREFR',.0015)))**.5); gM=gS.norm().item(); c=min(RM*gA/max(gM,1e-9),MW)*min(1.,(float(o_[0])/(E('OREF',.01) if not fr_ else E('OREFR',.0015)))**.5)
        gF=gG=torch.zeros(()); c3=0.
        if s>=1 and b['x'].shape[1]>=16:
            hd3=hf.detach().requires_grad_(); xx=base+integ(zd); e,q_,i_=cut(xx,b,un); b_={'A':b['A'][i_]}; ky=(s+KS*fr_ if q_<2 else 10+s,q_); fk=FI.phi(FI.see(xx[i_],torch.where(un>0,hard(hd3,xx,b),b['ball'])[i_],b_,e))
            with torch.no_grad(): fr=FI.phi(FI.see(b['x'][i_],b['ball'][i_],b_,e))
            wl=FI.line(ky) if ky in FI.S else None
            if wl is not None:
                sc=((fk.detach()@wl)[:,None]>(fr@wl)[None]).float().mean().item(); fd[(fq,)+ky]=.95*fd.get((fq,)+ky,sc)+.05*sc; gF,gG=torch.autograd.grad((fk@wl).mean(),[zd,hd3]); gK=gF.norm().item(); c3=min(RF*gA/max(gK,1e-9),MF)*min(1.,FI.S[ky]['d']/(E('DREF',4.) if not fr_ else E('DREFR',1.2)))
            FI.add(ky,fr,fk.detach())
        le=((off/3)**2).sum(1).clamp(max=9).mean(); lb=((hf[:,-1,:,:1]-b['ball'][:,-1,:,:1])**2).mean(); lo=ENDW*(le+3*lb)+.01*((hf.abs()-1).clamp(min=.3)-.3).square().mean(); dn=torch.zeros(())
        if DN and step%4==1: a=float(ts[int(rs.integers(KS))]); dn,_=loss(net,b,torch.full((B,),a)); dn=dn*4*a*a; lo=lo+4*DN*dn
        og.zero_grad(); only=step%50==2; torch.autograd.backward([lo] if only else [lo,zf,hf],[None] if only else [None,gJ+c*gS+c4*gT+c3*gF,hd.grad+c*gB+c3*gG]); ng=torch.nn.utils.clip_grad_norm_(net.parameters(),1.); [g.update(lr=LG*wu) for g in og.param_groups]
        if only: gO=ng.item()
        else: og.step()
        with torch.no_grad(): torch._foreach_lerp_(list(ema.parameters()),list(net.parameters()),1-min(EM,(step+S0+1)/(step+S0+20)))
        gl=gp.item() if pen else gl; v=np.array([ld.item(),gl,lg.item(),le.item(),float(dn),float(nj),float(ng),((z0**2).sum()/un.sum()/20).item()**.5,((zf.detach()**2).sum()/un.sum()/20).item()**.5,sep]); ac=(.98*ac+.02*(v if np.isfinite(v).all() else ac)) if full else ac
        if step%100==0: print(step,f'{(time.time()-t0)/60:.1f}m judge {ac[0]/(1-.98**(step//EV_)):.3f} pen {ac[1]/(1-.98**(step//EV_)):.4f} net {ac[2]/(1-.98**(step//EV_)):.3f} end {ac[3]/(1-.98**(step//EV_)):.3f} dn {ac[4]/(1-.98**(step//EV_)):.2f} grads {ac[5]/(1-.98**(step//EV_)):.2f} {ac[6]/(1-.98**(step//EV_)):.2f} pushes {ac[7]/(1-.98**(step//EV_)):.3f} {ac[8]/(1-.98**(step//EV_)):.3f} told {ac[9]/(1-.98**(step//EV_)):.3f} sums off {np.round(so[:,0],4).tolist()} man and guard {np.round(so2,4).tolist()} pull judge {gA:.4f} sums {gM:.4f} the rest alone {gO:.2f} second judge {[(k,round(v,3),round(FS[k[0]].S[k[1:]].get('d',0),2)) for k,v in sorted(fd.items())]} pull {gK:.4f}',flush=True)
        if step%500==0: torch.save({'wm':1,'ema':ema.state_dict(),'net':net.state_dict(),'J':J.state_dict(),'ts':ts,**net.cfg},out+'.tmp'); os.replace(out+'.tmp',out)
    torch.save({'wm':1,'ema':ema.state_dict(),'net':net.state_dict(),'J':J.state_dict(),'ts':ts,**net.cfg},out); print('done',step)
