# window features shared by the real and the staged trips: positions of the ten + who holds it
import numpy as np,os
SIG=float(os.environ.get('SIG','2'))
from scipy.ndimage import gaussian_filter1d
RIM=np.array([5.25,25.])
nn=lambda a:np.hypot(a[...,0],a[...,1])
def feats(P,h,off):
    """P (21,10,2) smoothed, h (21,), off (10,) bool -> dict"""
    X=P-RIM; o=np.nonzero(off)[0]; d=np.nonzero(~off)[0]; c=10
    hh=h[h>=0]; H=int(hh[np.argmin(abs(np.nonzero(h>=0)[0]-c))]) if len(hh) else int(o[np.argmin(nn(X[c,o]))])
    if X[c,H,1]<0: X=X*[1,-1]
    O,D=X[:,o],X[:,d]; b=X[:,H]
    V=lambda Q:(Q[3:]-Q[:-3])/.3
    vO,vD=V(O),V(D); sO,sD=nn(vO),nn(vD); aO=nn(vO[4:]-vO[:-4])/.4; aD=nn(vD[4:]-vD[:-4])/.4
    od=np.argsort(np.where(o==H,-1,nn(O[c]-b[c]))); O,vO,sO,aO=O[:,od],vO[:,od],sO[:,od],aO[:,od]
    dm=nn(O[:,:,None]-D[:,None]).mean(0); g=[]; left=list(range(5))
    for r in range(5): j=min(left,key=lambda x:dm[r,x]); g.append(j); left.remove(j)
    D,vD,sD,aD=D[:,g],vD[:,g],sD[:,g],aD[:,g]
    f={}; rO,rD=nn(O),nn(D)
    for nm,Q,v,sp,ac,r in(('O',O,vO,sO,aO,rO),('D',D,vD,sD,aD,rD)):
        y=Q[c,:,1]; x=Q[c,:,0]
        f[nm+' width']=np.ptp(y); f[nm+' length']=np.ptp(x); f[nm+' mean x']=x.mean(); f[nm+' near rim']=r[c].min(); f[nm+' in 8']=(r[c]<8).sum(); f[nm+' in 15']=(r[c]<15).sum()
        f[nm+' sides']=min((y<-6).sum(),(y>6).sum()); dd=nn(Q[c][:,None]-Q[c][None])+np.eye(5)*99
        f[nm+' mate min']=dd.min(); f[nm+' mate mean']=dd.min(1).mean(); f[nm+' pairs<8']=(dd<8).sum()/2
        f[nm+' speed']=sp[:,1:].mean(); f[nm+' speed sd men']=sp.mean(0).std(); f[nm+' speed sd time']=sp.std(0).mean()
        f[nm+' push']=ac[:,1:].mean(); f[nm+' push max']=ac[:,1:].max(); f[nm+' push min man']=ac.mean(0).min(); f[nm+' still']=(sp.mean(0)<1.5).sum(); f[nm+' fast']=(sp.max(0)>14).sum()
        u=v/np.maximum(nn(v),.5)[...,None]; f[nm+' together']=nn(u.mean(1)).mean()
        pth=(sp*.1).sum(0); net=nn(Q[-1]-Q[0]); f[nm+' straight']=net[1:].sum()/max(pth[1:].sum(),1)
        f[nm+' mean vx']=v[...,0].mean(); f[nm+' vx man']=v[...,0].mean(0).min()
    f['holder speed']=sO[:,0].mean(); f['holder push']=aO[:,0].mean(); f['holder push max']=aO[:,0].max(); f['holder rim']=rO[c,0]; f['holder vx']=vO[:,0,0].mean()
    f['holders']=len(set(hh.tolist())); f['in air']=(h<0).mean()
    gp=nn(O[c]-D[c])
    for j in range(5):
        f[f'gap{j}']=gp[j]; f[f'O{j} ball']=nn(O[c,j]-b[c]); f[f'O{j} speed']=sO[:,j].mean(); f[f'D{j} speed']=sD[:,j].mean(); f[f'D{j} sag']=rO[c,j]-rD[c,j]; f[f'O{j} rim']=rO[c,j]
    mir=lambda L:np.mean([(vO[:len(vO)-L,j]*vD[L:,j]).sum()/max(1,np.sqrt((vO[:len(vO)-L,j]**2).sum()*(vD[L:,j]**2).sum())) for j in range(1,5)])
    f['mirror 0']=mir(0); f['mirror .4']=mir(4)
    f['mirror ball']=(vO[:14,0]*vD[4:,0]).sum()/max(1,np.sqrt((vO[:14,0]**2).sum()*(vD[4:,0]**2).sum()))
    f['opp<3']=(nn(O[c][:,None]-D[c][None])<3).sum(); q=np.sort(nn(D[c]-b[c])); f['2nd D ball']=q[1]; f['3rd D ball']=q[2]
    # way to the rim: nearest defender to the line from holder to rim
    A=O[c,0]; L=nn(A); t=np.clip((D[c]@(-A))/max(L*L,1)+1,0,1) if L>1 else np.zeros(5)
    pr=A[None]*(1-t)[:,None]; f['lane']=nn(D[c]-pr).min()
    return f
def smooth(xy): return gaussian_filter1d(np.asarray(xy,float).reshape(len(xy),10,2),SIG,axis=0,mode='nearest')
def windows(xy,h,off,taus=(1.0,2.0,3.0,5.0,8.0)):
    P=smooth(xy); n=len(P)-1; h=np.asarray(h); off=np.asarray(off,bool); out=[]
    for tau in taus:
        c=n-int(round(tau*10))
        if c-10<0: break
        f=feats(P[c-10:c+11],h[c-10:c+11],off); out.append((tau,c/10,f))
    return out
