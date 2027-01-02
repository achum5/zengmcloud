# cross.py CKPT.. : every time two men come nearest to each other on their way past: how near, by how fast they go against each other, a minute; the NBA's and the net's own from the same starts (FROM=k: from the NBA's play with pass k's noise on it), and how many ft of floor each has: is it that they don't step aside, or that there are more of them?
import sys,os; CK=sys.argv[1:]; sys.argv=['x']
src=open('t/nearfrom.py').read(); src=src[:src.index('for n,net in [')]; exec(compile(src.replace('CK=sys.argv[1:]','pass'),'nf','exec'))
NB=[0,.8,1.6,2.4,3.2,4,5,6.5,8,10,13]
def ev(net):
    g=torch.Generator().manual_seed(1); H=np.zeros((2,2,len(NB)-1)); T=0
    for I in B:
        b=collate([Q[i] for i in I]); un=(~b['known']&~b['pad']).numpy()
        with torch.no_grad(): x=b['x'] if net is None else (play_from if FROM else play)(net,b,4,g)[0]
        x=x.numpy().astype(float); P=x[:,:,iu[0]]-x[:,:,iu[1]]; a,c=P[:,:-1],P[:,1:]; e=c-a; L=(e**2).sum(-1)+1e-9; u=-(a*e).sum(-1)/L; on=(u>0)&(u<=1)&un[:,1:,None]; n=np.sqrt(((a+np.clip(u,0,1)[...,None]*e)**2).sum(-1)); r=np.sqrt(L)/.2; T+=un.sum()/300
        for w in(0,1):
            m=(MATE if w else ~MATE)[None,None]
            for j,(lo,hi) in enumerate(((4,8),(8,60))): H[w,j]+=np.histogram(n[on&m&(r>=lo)&(r<hi)],NB)[0]
    return H/T
R=ev(None); print('bins',NB)
for w in(0,1):
    for j in(0,1): print('NBA',('opp','mates')[w],('4-8','8+')[j],np.round(R[w,j],2).tolist())
for c in CK:
    h=ev(load(c))
    for w in(0,1):
        for j in(0,1): print(os.path.basename(c),('opp','mates')[w],('4-8','8+')[j],'x',np.round(h[w,j]/R[w,j],2).tolist())
