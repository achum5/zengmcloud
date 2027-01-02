# putas.py CKPT ASIDE OUT : the step aside put into a net
import sys,torch; c=torch.load(sys.argv[1]); a=torch.load(sys.argv[2])
for w in('ema','net'): c[w].update({'asd.'+k:v for k,v in a.items()})
torch.save(c,sys.argv[3])
