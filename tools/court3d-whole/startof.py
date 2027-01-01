# startof.py OUT MEAN JUDGE : a start for adv.py: the net = the mean of MEAN, the judge as JUDGE has it
import sys,torch; o,m,j=sys.argv[1:]; a=torch.load(m); b=torch.load(j); b['ema']=a['ema']; b['net']={k:v.clone() for k,v in a['ema'].items()}; torch.save(b,o)
