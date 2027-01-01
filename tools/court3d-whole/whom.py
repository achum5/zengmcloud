# whom.py : who will have whom: at the start of a trip, out of where they are and what they play, beside who it comes to be (NBA)
from wm import *
D=Data(); z=D.Z; rng=np.random.default_rng(0); I=[i for i in rng.choice(D.trip,6000,replace=False) if z['e'][i]-z['a'][i]>80 and z['kind'][i]<4]
def tru(i,c):
    a,e=int(z['a'][i]),int(z['e'][i]); X=z['P'][c:e+1:2].astype(float)/100; h=z['h'][i]; o=np.nonzero(z['off'][i])[0]; d=np.nonzero(~z['off'][i])[0]; q=X[...,0] if not h else 94-X[...,0]; w=np.nonzero((q<47).all(1))[0]; 
    D_=np.hypot(*(X[:,o][:,:,None]-X[:,d][:,None]).transpose(3,0,1,2)); w=w[0] if len(w) else 0; return lsa(np.minimum(D_[w:],25).mean(0))[1],D_[0],z['posc'][i][o],z['posc'][i][d],o,d
R=[tru(i,int(z['a'][i])) for i in I]; print(len(R))
for b in(0,2,4,8,16):
    for cap in(15,25,60):
        acc=np.mean([(lsa(np.minimum(dd,cap)+b*np.abs(po[:,None]-pd[None]))[1]==t).mean() for t,dd,po,pd,_,_ in R]); print(b,cap,round(acc,3),end=' | ')
    print()
print('by what they play alone',np.mean([(lsa(np.abs(po[:,None]-pd[None])**1.)[1]==t).mean() for t,dd,po,pd,_,_ in R]).round(3))
# the last trip the other way, if it is right before: whoever had him
P={}; 
for i in np.argsort(z['a']): P.setdefault(int(z['g'][i]),[]).append(i)
last={}
for g,L in P.items():
    for a,b in zip(L[:-1],L[1:]):
        if z['kind'][a]<6 and z['a'][b]-z['e'][a]<400: last[b]=a
n=0;hit=0;A=[]
for i,(t,dd,po,pd,o,d) in zip(I,R):
    j=last.get(i)
    if j is None or z['h'][j]==z['h'][i] or z['e'][j]-z['a'][j]<40: continue
    if (z['off'][j]==z['off'][i]).any(): continue
    tj,_,_,_,oj,dj=tru(j,int(z['a'][j])); m={dj[k]:oj[q] for q,k in enumerate(tj)}; M=np.array([[0. if m.get(x)==y else 1. for y in d] for x in o]); n+=1; A.append([(lsa(w*M+np.minimum(dd,25)+4*np.abs(po[:,None]-pd[None]))[1]==t).mean() for w in(0,5,10,20,40)])
print('with who had whom the other way (0,5,10,20,40)',n,np.mean(A,0).round(3) if A else '')
