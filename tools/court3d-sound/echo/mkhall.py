# How an arena and an old hall give a sound back to a broadcast: nothing to
# speak of for the first tenth of a second (what comes back sooner says "small
# room", whatever comes after), then the wash of a big one, low end first and
# last. Shaped noise, a different one in each ear: the walls are too far off
# for anything to come back as a clap of its own.
#   python3 mkhall.py      (-> echo-arena.mp3, echo-hall.mp3, and their `gain`)
import subprocess

import numpy as np
import soundfile as sf
from scipy.signal import butter, sosfilt

SR = 48000
BANDS = [(50, 180), (180, 500), (500, 1500), (1500, 4000), (4000, 9000)]


# Dies away by 60 dB in `rt` s, starts coming back `pre` s after, most of it
# at `peak` s; `low`: how loud its low end is (dB).
def echo(name, rt, pre, peak, secs, low):
    r = np.random.default_rng(11)
    n = int(secs * SR)
    t = np.arange(n) / SR
    o = np.zeros((n, 2))
    longer = [1.2, 1.1, 1, 0.78, 0.45]
    louder = [low, low / 3, 0, -1, -3]
    for (a, b), k, g in zip(BANDS, longer, louder):
        s = butter(2, [a, b], "band", fs=SR, output="sos")
        for c in (0, 1):
            y = sosfilt(s, r.standard_normal(n))
            o[:, c] += (
                y / y.std() * np.sqrt((b - a) / 9000)
                * 10 ** (g / 20) * 10 ** (-3 * t / (rt * k))
            )
    o *= (np.clip((t - pre * 0.6) / (peak - pre * 0.6), 0, 1) ** 1.5)[:, None]
    f = int(0.35 * SR)
    o[-f:] *= np.cos(np.linspace(0, np.pi / 2, f))[:, None] ** 2
    o = o[int(0.004 * SR):]
    # As loud out as in; a small first knock, for the game to find where it
    # starts whatever the decoder puts in front.
    o /= np.sqrt((o**2).sum() / 2)
    peak_of = np.abs(o).max()
    o[0] = 0.12 * peak_of
    gain = peak_of / 0.9
    sf.write("t.wav", o / gain, SR, subtype="FLOAT")
    subprocess.run(
        ["ffmpeg", "-v", "error", "-y", "-i", "t.wav", "-ar", "32000",
         "-c:a", "libmp3lame", "-b:a", "80k", "-map_metadata", "-1",
         f"{name}.mp3"],
        check=True,
    )
    print(name, "gain", round(gain, 4), "secs", round(len(o) / SR, 2))


echo("echo-arena", rt=2.3, pre=0.045, peak=0.13, secs=1.45, low=-4)
echo("echo-hall", rt=1.8, pre=0.03, peak=0.085, secs=1.3, low=-4)
