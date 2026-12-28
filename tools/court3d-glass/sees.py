# What a man sees as a shot comes, L tenths of a second before it leaves the hand:
# the same, in the same order, as ../../src/ui/views/LiveGame/court3d/glassGoes.ts.
import glob,os,numpy as np
SHOTS=os.environ.get('SHOTS','shots')
# (Kept out of the fit, to check it on.)
TEST={'0021500094','0021500393','0021500491','0021500504'}; B0=10
def feats(z,who,Ls):
    """each man but the shooter from L tenths before it leaves the hand. X, start frame, and the shot+man it is of"""
    W=z['W'];VV=z['V'];mate=z['mate'];mt=z['mt'];sh=z['sh'];A=z['A'];had=z['had'];ours=z['ours'];made=z['made'];far=z['far'];hb=z['hb'];hw=z['hw']; S=len(W); ii=np.arange(S)
    rel=W[ii,B0,sh]; ds=np.hypot(*np.moveaxis(W[:,B0]-rel[:,None],2,0)); out=[]
    for L in Ls:
        b=B0-L; p0=W[:,b];v0=VV[:,b]; d=np.hypot(p0[...,0],p0[...,1]); sp=np.hypot(v0[...,0],v0[...,1])
        for j in range(10):
            on=ds[:,j]<6; busy=(hb[:,b:]==j).any(1) if L>0 else np.zeros(S,bool)
            sel=(sh==j)&(hw!=j) if who=='shooter' else (sh!=j)&{'mate':mate[:,j],'off':~mate[:,j]&~on,'on':~mate[:,j]&on}[who]
            sel=sel&(d[:,j]<62)&(sp[:,j]<26)&~busy&np.isfinite(v0).all((1,2))
            k=np.nonzero(sel)[0]
            if not len(k): continue
            fl=np.where(p0[k,j,1]>=0,1.,-1.); F=np.stack([np.ones_like(fl),fl],1); P=p0[k,j]*F; V=v0[k,j]*F
            Q=rel[k]*F; Q0=p0[k,sh[k]]*F; m=mt[k,j]; Mp=p0[k,m]*F-P; Mv=v0[k,m]*F; Mw=W[k,:,m]*F[:,None]
            D=d[k,j]; u=-P/np.maximum(D,.5)[:,None]; vin=(V*u).sum(1); vr=V[:,0]*u[:,1]-V[:,1]*u[:,0]
            a=A[k]; h=np.where(had[k]>0,had[k],99); after=np.where(made[k],2.5,np.clip((h-a)/10.,0,2.5)); al=np.arange(10)
            o=~((al[None]==sh[k][:,None])); nr=d[k]<D[:,None]; sm=mate[k]==mate[k,j][:,None]
            same=(nr&sm&o).sum(1); opp=(nr&~sm).sum(1)
            x=[P[:,0]/20,P[:,1]/20,D/20,vin/10,vr/10,V[:,0]/10,V[:,1]/10,np.hypot(*V.T)/10,Q[:,0]/20,Q[:,1]/20,np.hypot(*(Q-P).T)/20,far[k]/20,np.full(len(k),L/10.),a/10.,made[k]*1.,after,(ours[k]&~made[k])*1.,((hw[k]==j)&~made[k])*1.,(Q0-Q)[:,0]/10,(Q0-Q)[:,1]/10,Mp[:,0]/10,Mp[:,1]/10,Mv[:,0]/10,Mv[:,1]/10,np.hypot(*Mp.T)/10,same/4.,opp/5.]
            # (Whoever of his own is nearest him, the shooter aside.)
            nx=np.hypot(*np.moveaxis(p0[k]-p0[k,j][:,None],2,0)); nx=np.where(sm&o&(al[None]!=j),nx,1e9); nn=nx.argmin(1); r=np.arange(len(k)); Np=(p0[k][r,nn]-p0[k,j])*F; Nv=v0[k][r,nn]*F
            far1=np.minimum(1,15/np.maximum(.1,np.hypot(*Np.T)))[:,None]; Np=Np*far1
            x+=[Np[:,0]/10,Np[:,1]/10,Nv[:,0]/10,Nv[:,1]/10]
            if who in ('off','on'):
                fin=np.isfinite(Mw[...,0]); last=40-np.argmax(fin[:,::-1],1)
                for g in (np.full(len(k),5),a,a+6):
                    q=np.minimum(np.minimum(B0+g,40),last); w=Mw[np.arange(len(k)),q]-Mw[:,b]; x+=[w[:,0]/10,w[:,1]/10]
            X=np.stack(x,1); good=(np.abs(X).max(1)<6); out.append((X[good],np.full(good.sum(),L),k[good],np.full(good.sum(),j),fl[good]))
    return [np.concatenate(q) for q in zip(*out)]
def load(who,test,Ls):
    R=[];Wa=[];Va=[];Ok=[];n=0
    for f in sorted(glob.glob(SHOTS+'/*.npz')):
        g=f.split('/')[-1][:-4]
        if (g in TEST)!=test: continue
        z=np.load(f); z={k:z[k] for k in z.files}; r=feats(z,who,Ls); S=len(z['W']); t=np.arange(41)
        ok=np.isfinite(z['W']).all(3)&np.isfinite(z['V']).all(3)&(np.nan_to_num(np.abs(z['V'])).max(3)<30); h=np.where(z['had']>0,z['had'],99); ok&=(t[None]<=np.minimum(B0+h+5,40)[:,None])[...,None]
        Wa.append(np.moveaxis(np.nan_to_num(z['W']),2,1).reshape(-1,41,2)); Va.append(np.moveaxis(np.nan_to_num(z['V']),2,1).reshape(-1,41,2)); Ok.append(np.moveaxis(ok,2,1).reshape(-1,41))
        R.append((r[0].astype(np.float32),r[1],r[2]*10+r[3]+n,r[4],np.full(len(r[0]),int(g[-4:])))); n+=S*10
    return [np.concatenate([r[i] for r in R]) for i in range(5)]+[np.concatenate(Wa).astype(np.float32),np.concatenate(Va).astype(np.float32),np.concatenate(Ok)]
