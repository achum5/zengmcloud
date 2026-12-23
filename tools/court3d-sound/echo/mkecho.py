import numpy as np,soundfile as sf,scipy.signal as ss,subprocess,os
SR=48000; B=[125,250,500,1000,2000,4000,8000]; SECS=1.75  # (the game's files then cut to 1.45 s, faded over the last quarter)
def e5(k): d=np.load(f"ir_{k}.npz"); return d["H"][:,3,5:].sum()/d["dr"].sum()
ref=e5("arena")
for name,k in(("echo-arena","arena"),("echo-hall","barn"),("echo-gym","gym")):
    d=np.load(f"ir_{k}.npz"); H=d["H"].copy()/d["dr"].sum(); H[:,:,:5]=0; n=int(SECS*SR); o=[]; r=np.random.default_rng(11)
    for c in range(2):
        y=np.zeros(n)
        for j,b in enumerate(B):
            z=ss.sosfiltfilt(ss.butter(2,[b/2**.5,min(b*2**.5,15000)],"band",fs=SR,output="sos"),r.normal(size=n)); z/=z.std()
            h=H[c,j]; # (one ms at a time for the first tenth of a second, smoother after: what is counted there is the wash)
            w=np.convolve(np.pad(h,30,"edge"),np.hanning(61)/np.hanning(61).sum(),"valid"); u=np.clip((np.arange(len(h))-60)/80,0,1); e=h*(1-u)+w*u
            y+=z*np.sqrt(np.interp(np.arange(n)/48,np.arange(len(e))+.5,e)/48)
        y[int(-.25*SR):]*=np.cos(np.linspace(0,np.pi/2,int(.25*SR)))**2; o.append(y)
    o=np.stack(o,1)[int(.0045*SR):]; o*=np.sqrt(e5(k)/ref)/np.sqrt(e5("arena")*0+ (o**2).sum()/2)
    # kept at its own peak in the file; how loud it is to be is said in the game (GAIN)
    p=np.abs(o).max(); g=p/.9; sf.write("t.wav",o/g,SR,subtype="PCM_16"); subprocess.run(["ffmpeg","-v","error","-y","-i","t.wav","-ar","32000","-c:a","libmp3lame","-b:a","80k","-map_metadata","-1",f"new/{name}.mp3"],check=True)
    print(name,"gain",round(g,4),"energy dB",round(10*np.log10((o**2).sum()/2),1),"L/R corr",round(np.corrcoef(o.T)[0,1],2),os.path.getsize(f"new/{name}.mp3"))
