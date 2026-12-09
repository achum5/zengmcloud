# Pictures of flagged moments from above, for scan.py's `pics`:
#   python3 scan.py pics --out /tmp/scan/out --tapes /tmp/scan/tapes --det facing_whip --n 6
# One panel a moment: the half of the floor it is in, every man's path from
# 2 s before to 1.5 s after (ours red/blue, the flagged men thick and
# labelled), the ball's path in orange, and a dot where each man is at the
# flagged moment. Writes <out>/pics/<det>.png.
import csv
import os

import numpy as np

import scan

BEFORE, AFTER = 2.0, 1.5


def court(ax, right):
    import matplotlib.patches as pa

    ax.set_xlim((47, 94) if right else (0, 47))
    ax.set_ylim(0, 50)
    ax.set_aspect("equal")
    ax.set_xticks([])
    ax.set_yticks([])
    ax.add_patch(pa.Rectangle((0, 0), 94, 50, fill=False, lw=1, color="#888"))
    hx = 88.75 if right else 5.25
    base = 94 if right else 0
    sgn = -1 if right else 1
    ax.add_patch(pa.Rectangle((min(base, base + sgn * 19), 17), 19, 16, fill=False, lw=0.8, color="#aaa"))
    ax.add_patch(pa.Circle((hx, 25), 0.75, fill=False, color="#c60"))
    th = np.linspace(-np.arccos(22 / 23.75), np.arccos(22 / 23.75), 60)
    ax.plot(hx + sgn * 23.75 * np.cos(th), 25 + 23.75 * np.sin(th), color="#aaa", lw=0.8)
    for y in (3, 47):
        ax.plot([base, base + sgn * 14], [y, y], color="#aaa", lw=0.8)


def draw(a):
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    rows = [r for r in csv.DictReader(open(os.path.join(a.out, "moments.tsv")), delimiter="\t") if r["detector"] == a.det and r["seen"] == "1"]
    if not rows:
        print("nothing flagged for", a.det)
        return
    rng = np.random.default_rng(1)
    pick = [rows[k] for k in sorted(rng.choice(len(rows), min(a.n, len(rows)), replace=False))]
    tapes = {}
    cols = 3
    nrow = (len(pick) + cols - 1) // cols
    fig, axs = plt.subplots(nrow, cols, figsize=(cols * 4.2, nrow * 4.6), squeeze=False)
    for ax in axs.flat:
        ax.axis("off")
    for ax, r in zip(axs.flat, pick):
        ax.axis("on")
        g = r["game"]
        if g not in tapes:
            tapes[g] = scan.load_tape(os.path.join(a.tapes, g))["R"]
        R = tapes[g]
        t = float(r["t"])
        f = int(np.searchsorted(R["t"], t))
        fa = int(np.searchsorted(R["t"], t - BEFORE))
        fb = int(np.searchsorted(R["t"], t + AFTER))
        pids = [int(p) for p in r["pids"].split(",") if p]
        mx = np.nanmean(R["xy"][f, :, 0])
        court(ax, mx > 47)
        for s in range(10):
            pid = R["pid"][f, s]
            if pid < 0:
                continue
            same = R["pid"][fa:fb, s] == pid
            P = R["xy"][fa:fb, s][same]
            col = "#c33" if R["team"][f, s] == 0 else "#36c"
            hi = pid in pids
            ax.plot(P[:, 0], P[:, 1], color=col, lw=2.2 if hi else 0.8, alpha=1 if hi else 0.6)
            ax.plot(*R["xy"][f, s], "o", color=col, ms=7 if hi else 4, mec="k" if hi else col)
            if hi:
                ax.annotate(str(pid), R["xy"][f, s], fontsize=8, xytext=(3, 3), textcoords="offset points")
        B = R["ball"][fa:fb]
        ax.plot(B[:, 0], B[:, 1], color="#f90", lw=1)
        ax.plot(*R["ball"][f, :2], "o", color="#f90", ms=4)
        gc = float(r["game_clock"])
        ax.set_title(f"{g} t={t:.1f}s clock {int(gc // 60)}:{gc % 60:04.1f}\n{r['note'][:60]}", fontsize=7)
    fig.suptitle(scan.DETS[a.det]["title"] if a.det in scan.DETS else a.det, fontsize=10)
    fig.tight_layout()
    os.makedirs(os.path.join(a.out, "pics"), exist_ok=True)
    path = os.path.join(a.out, "pics", f"{a.det}.png")
    fig.savefig(path, dpi=110)
    print(path)
