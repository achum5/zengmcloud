# bin.py CKPT OUT K : the file the game loads: the program (whole.wasm), what its ratings are measured by, and the weights, for K passes
import sys,struct,os,json,numpy as np
A=sys.argv[1:]; sys.argv=['x','a','b','1']; from export import blob; from gen2 import load; from adv import sched
k=int(A[2]); w=open('./w/whole.wasm','rb').read(); b=blob(load(A[0],os.environ.get('WHICH','ema')),sched(k)); up=lambda v:v+b'\0'*(-len(v)%16)
e=open('/home/user/zengmcloud/public/img/possessions/engine.bin','rb').read(); rt=json.loads(e[4:4+struct.unpack('<I',e[:4])[0]])['settings']['rt']; j=json.dumps(dict(rt=rt),separators=(',',':')).encode()
open(A[1],'wb').write(struct.pack('<4I',len(w),k,len(j),0)+up(w)+up(j)+b); print(len(b)/1e6,'MB')
