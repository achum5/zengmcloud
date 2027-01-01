# mean.py OUT CK.. : the middle of several nets
import sys,torch
o,*F=sys.argv[1:]; C=[torch.load(f) for f in F]; E=C[-1]; E['ema']={k:sum(c['ema'][k].float() for c in C)/len(C) if E['ema'][k].is_floating_point() else E['ema'][k] for k in E['ema']}; torch.save(E,o)
