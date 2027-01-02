# nearg.py NAME=GLOB .. : whole games as they are played: how often two men go by each other within 1.6 ft at 8 ft/s and more (4-8 too) a minute of live clock, mates and opponents; the NBA's 21 games asked the same
import sys,json,glob,numpy as np; np.seterr(all='ignore')
iu=np.triu_indices(10,1)
def cnt(x,mate,A):                 # x (n,10,2) each tenth, smoothed the same as the tape is
    if len(x)<10: return
    k=np.array([1,2,1])/4; y=x.copy(); y[1:-1]=k[0]*x[:-2]+k[1]*x[1:-1]+k[2]*x[2:]; x=y; p=x[:,iu[0]]-x[:,iu[1]]; a,c=p[:-1],p[1:]; e=c-a; L=(e**2).sum(-1)+1e-9; u=-(a*e).sum(-1)/L; on=(u>0)&(u<=1); n=np.sqrt(((a+np.clip(u,0,1)[...,None]*e)**2).sum(-1)); v=np.full(x.shape,np.nan); v[2:-2]=(x[4:]-x[:-4])/.4; r=np.linalg.norm(v[:,iu[0]]-v[:,iu[1]],axis=-1)[:-1]
    for j,(lo,hi) in enumerate(((4,8),(8,60))):
        for w in(0,1):
            m=mate if w else ~mate; q=on&m[None]&(r>=lo)&(r<hi); A['n'][j,w]+=[(q&(n<c)).sum() for c in(.8,1.6,3.)]
    A['t']+=len(x)/600
def show(nm,A): print(f"{nm:8s} {A['t']:6.1f} min | "+' | '.join(f"{('opp','mates')[w]} {('4-8','8+')[j]}: "+' '.join(f'{v:.2f}' for v in A['n'][j,w]/A['t']) for w in(0,1) for j in(0,1)))
new=lambda:dict(n=np.zeros((2,2,3)),t=0.)
if __name__=='__main__':
    z=np.load('nst/all.npz') if glob.glob('nst/all.npz') else None
    import importlib; 
    try:
        from wm import Data; Z=Data().Z; A=new()
        for i in np.nonzero(Z['test']&(Z['kind']<4))[0]: x=Z['P'][int(Z['a'][i]):int(Z['e'][i])+1].astype(float)/100; off=Z['off'][i]; cnt(x,off[iu[0]]==off[iu[1]],A)
        show('NBA',A)
    except Exception as ex: print('nba?',ex)
    for a in sys.argv[1:]:
        nm,gl=a.split('='); A=new()
        for f in sorted(glob.glob(gl)):
            for p in json.load(open(f)):
                T={int(q):v for q,v in p['team'].items()}; run=[]; on=None; last=-999
                for r in p['X']+[[1e12]+[None]*9]:
                    live=r[0]<1e12 and len(r[7])==10 and any(s<=r[0]<=e for s,e in p['played'])
                    if live and r[7]==on and r[0]-last<=100: run.append(r[8])
                    else:
                        if run: tm=np.array([T[q] for q in on]); cnt(np.array(run,float).reshape(-1,10,2),tm[iu[0]]==tm[iu[1]],A)
                        run=[r[8]] if live else []; on=r[7] if live else None
                    last=r[0]
        show(nm,A)
