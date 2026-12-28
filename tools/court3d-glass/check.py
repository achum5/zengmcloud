# Usage: SHOTS=dir check.py mate|off|on NET.pt L..
# The four games kept out of the fit, begun L tenths before it leaves the hand:
# real beside learned.
import sys,numpy as np,torch; from sees import load
who,nt=sys.argv[1:3]; Ls=[int(x) for x in sys.argv[3:]]; sd=torch.load(nt); KN=np.array([0,.2,.4,.7,1.0,1.4,1.9,2.5,3.2,4.0]); K=len(KN)
fine=np.arange(0,4.0001,.005); hat=np.stack([np.interp(fine,KN,np.eye(K)[k]) for k in range(K)],1)
vel=np.concatenate([np.zeros((1,K)),np.cumsum((hat[1:]+hat[:-1])/2*.005,0)]); pos=np.concatenate([np.zeros((1,K)),np.cumsum((vel[1:]+vel[:-1])/2*.005,0)]); ix=(np.arange(41)*20); BP,BV=pos[ix],vel[ix]
S={k:v.numpy().astype(float) for k,v in sd.items()}; m=16; rng=np.random.default_rng(3); D=load(who,True,Ls)
for L0 in Ls:
    g=D[1]==L0; X,ix0,fl=D[0][g].astype(float),D[2][g],D[3][g]; W,U,O=D[5][ix0].astype(float),D[6][ix0].astype(float),D[7][ix0]; F=np.stack([np.ones_like(fl),fl],1)[:,None]; W=W*F; U=U*F
    z=rng.standard_normal((m,len(X),3)); q=np.concatenate([np.broadcast_to(X,(m,)+X.shape),z],-1)
    h=np.maximum(0,q@S['a.weight'].T+S['a.bias']); h=np.maximum(0,h@S['b.weight'].T+S['b.bias']); a=((h@S['c.weight'].T+S['c.bias'])*10+(q@S['d.weight'].T+S['d.bias'])*10).reshape(m,len(X),2,K)
    b=10-L0; t=np.arange(41-b)/10.; P=W[:,b];V=U[:,b]; p=P[None,:,None]+V[None,:,None]*t[:,None]+np.einsum('mnck,tk->mntc',a,BP[:len(t)]); v=V[None,:,None]+np.einsum('mnck,tk->mntc',a,BV[:len(t)])
    W=W[:,b:];U=U[:,b:];O=O[:,b:]; r0=L0
    print(who,'begun %.1f s before, n %d'%(L0/10,len(X)))
    if L0:
        def dirs(w,vv):
            sp=np.hypot(vv[...,0],vv[...,1]); d=np.maximum(.1,np.hypot(w[...,0],w[...,1])); inn=-(w*vv).sum(-1)/d/np.maximum(sp,.1); f=(sp>=4)&(inn<=.5); x=vv/np.maximum(sp,.1)[...,None]
            return 'going 4+ %.0f%%, not in %.0f%%: up the floor %.0f, end line %.0f, sideline %.0f, middle %.0f | pace %.1f | within 8 ft %.1f%% 12 ft %.1f%%'%(100*(sp>=4).mean(),100*f.mean(),*[100*c[f].mean() for c in (x[...,0]>.7,x[...,0]<-.7,x[...,1]>.7,x[...,1]<-.7)],sp.mean(),100*(d<8).mean(),100*(d<12).mean())
        o=O[:,r0]; print('   at the release, real: ',dirs(W[o,r0],U[o,r0])); print('                learned: ',dirs(p[:,o,r0],v[:,o,r0]))
    sp=np.hypot(U[:,r0,0],U[:,r0,1]); 
    # along from the release on, by their own pace then
    def keep(w,vv,ok):
        s0=np.hypot(vv[...,r0,0],vv[...,r0,1]); u=vv[...,r0,:]/np.maximum(s0,.1)[...,None]; d=np.maximum(.1,np.hypot(w[...,r0,0],w[...,r0,1])); inn=-(w[...,r0,:]*u).sum(-1)/d; out=[]
        for c in (inn>.5,inn<=.5):
            f=c&(s0>=4)&ok; al=(vv*u[...,None,:]).sum(-1)/np.maximum(s0,.1)[...,None]; out.append(' '.join('%.2f'%al[f][:,r0+k].mean() for k in (2,5,8,12)))
            mn=np.hypot(vv[...,0],vv[...,1])[...,r0:r0+13].min(-1); g=c&(s0>=7)&ok; out[-1]+=' stood %.0f%%'%(100*(mn[g]<2).mean())
        return ' ; out/across '.join(out)
    ok=O[:,min(r0+12,O.shape[1]-1)]; print('   kept .2/.5/.8/1.2 s on: in, real   ',keep(W,U,ok)); print('                              learned ',keep(p,v,np.broadcast_to(ok,(m,len(ok)))))
    A=(X[:,13]*10).round().astype(int); i=np.arange(len(X))
    for off,nm in ((0,'rim'),(6,'+.6')):
        k=np.minimum(r0+A+off,O.shape[1]-1); f=O[i,k]; r=np.hypot(W[i,k,0],W[i,k,1])[f]; o=np.hypot(p[:,i,k,0],p[:,i,k,1])[:,f]
        print('   at the %-4s within 4/8/12 ft %s | %s ; 25/50/75th %s | %s'%(nm,' '.join('%.0f%%'%(100*(r<x).mean()) for x in (4,8,12)),' '.join('%.0f%%'%(100*(o<x).mean()) for x in (4,8,12)),' '.join('%.1f'%x for x in np.percentile(r,(25,50,75))),' '.join('%.1f'%x for x in np.percentile(o,(25,50,75)))))
