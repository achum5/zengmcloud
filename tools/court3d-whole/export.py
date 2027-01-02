# export.py CKPT OUT [steps] : the weights as whole.c wants them (8 bits a number, each column its own size)
import sys,struct,numpy as np,torch
from wm import *
def blob(net,ts,TM=70):
    d,h,L,mlp=[net.cfg[k] for k in('d','h','L','mlp')]; n=net.state_dict(); up=lambda x,m:(x+m-1)//m*m; out=[]
    def put(b): out.append(b+b'\0'*(-len(b)%16))
    f=lambda t:put(np.asarray(t,np.float32).tobytes())
    def mat(w,b,K=None,N=None):
        w=w.numpy(); b=b.numpy(); N=N or up(w.shape[0],16); K=K or up(w.shape[1],16); W=np.zeros((N,K),np.float32); W[:w.shape[0],:w.shape[1]]=w; B=np.zeros(N,np.float32); B[:len(b)]=b; s=np.abs(W).max(1)/127; s[s==0]=1; q=np.round(W/s[:,None]).astype(np.int8)
        put(q.reshape(N//16,16,K//2,2).transpose(0,2,1,3).tobytes()); f(s); f(B)
    put(struct.pack('<8i',d,h,mlp,L,NM,NG,len(ts)-1,TM)); f(list(ts)+[0]*(17-len(ts)))
    mat(n['inp.weight'],n['inp.bias']); mat(n['g1.weight'][:,:NG],n['g1.bias']); mat(n['g2.weight'],n['g2.bias'])
    for l in range(L):
        for k in('q1','o1','q2','o2','m1','m2','ada'): mat(n[f'tr.bl.{l}.{k}.weight'],n[f'tr.bl.{l}.{k}.bias'])
    mat(n['out.weight'],n['out.bias']); f(n['tr.pw']); f(n['tr.pb']); f(F.softplus(n['tr.tau'])*.2); r=(torch.arange(TM)*2+.5)*DT; f(net.tt(torch.cat([sin(r*4,64),r[...,None]/10],-1)).detach()); t=torch.tensor(ts[:-1],dtype=torch.float32); f(sin(t*50,64)@n['g1.weight'][:,NG:].T); f(n['on.weight']); f(n['on.bias']); f(n['eo.weight']); f(n['ed.weight']); f(torch.cat([n['asd.'+k].flatten() for k in('a.weight','a.bias','b.weight','b.bias','c.weight')])); return b''.join(out)
if __name__=='__main__':
    from gen2 import load
    net=load(sys.argv[1]); K_=int(sys.argv[3]) if len(sys.argv)>3 else 8; ts=np.linspace(1,0,K_+1); b=blob(net,ts); open(sys.argv[2],'wb').write(b); print(len(b)/1e6,'MB')
