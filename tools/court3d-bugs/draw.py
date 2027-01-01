# A MOMENT DRAWN FROM THE RECORDING ITSELF, plain figures on a plain floor: a
# sheet of pictures (and a clip with --mp4) in a second or two, every joint
# where it was recorded - what a detector really saw. (For the game's own
# picture of it.)
#
#   python3 draw.py --out DIR --bug board_jump_far --n 6     the worst six, a row each
#   python3 draw.py --out DIR --at 1201_5:452300 --men 4     one moment
#   [--secs 1.2 --frames 8 --wide 30 --mp4]
import argparse
import csv
import json
import os
import subprocess
import sys

import numpy as np
from PIL import Image, ImageDraw

from part import HOOPS, HZ, Part

BONES = [
    ("pelvis", "chest", 0.95), ("shoulderL", "shoulderR", 0.5), ("hipL", "hipR", 0.6),
    ("shoulderL", "elbowL", 0.32), ("elbowL", "wristL", 0.26), ("wristL", "handL", 0.24),
    ("shoulderR", "elbowR", 0.32), ("elbowR", "wristR", 0.26), ("wristR", "handR", 0.24),
    ("hipL", "kneeL", 0.5), ("kneeL", "ankleL", 0.36), ("ankleL", "toeL", 0.3),
    ("hipR", "kneeR", 0.5), ("kneeR", "ankleR", 0.36), ("ankleR", "toeR", 0.3),
]
SHIRT = [(36, 74, 140), (196, 44, 52)]
SKIN = (196, 150, 112)


class Cam:
    """From up over the near sideline, as the game is watched - closer."""

    def __init__(self, x, y, wide, W, H, turn=0.0, high=0.35):
        a = np.array([x, y, 2.6])
        far = wide * 2.4
        self.eye = a + far * np.array([np.sin(turn) * np.cos(high), np.cos(turn) * np.cos(high), np.sin(high)])
        f = a - self.eye
        f /= np.linalg.norm(f)
        r = np.array([-f[1], f[0], 0])
        r /= np.linalg.norm(r)
        # (y runs toward the near sideline: right is the way x grows.)
        if r[0] * np.cos(turn) < 0:
            r = -r
        u = np.cross(r, f)
        u *= np.sign(u[2])
        self.r, self.u, self.f, self.k, self.W, self.H = r, u, f, W * far / wide, W, H

    def __call__(self, p):
        d = np.asarray(p, float) - self.eye
        z = np.maximum(d @ self.f, 1)
        return np.stack([self.W / 2 + d @ self.r * self.k / z, self.H / 2 - d @ self.u * self.k / z], -1), self.k / z, z


def court(dr, cam):
    def line(P, w=2, c=(245, 240, 230)):
        q, _, _ = cam(np.array(P, float))
        dr.line([tuple(v) for v in q], fill=c, width=w)

    line([(0, 0, 0), (94, 0, 0), (94, 50, 0), (0, 50, 0), (0, 0, 0)])
    line([(47, 0, 0), (47, 50, 0)])
    t = np.linspace(0, 2 * np.pi, 40)
    line(np.c_[47 + 6 * np.cos(t), 25 + 6 * np.sin(t), 0 * t])
    for h, s in ((HOOPS[0], 1), (HOOPS[1], -1)):
        b = 0 if s > 0 else 94
        line([(b, 17, 0), (b + 19 * s, 17, 0), (b + 19 * s, 33, 0), (b, 33, 0)])
        a = np.linspace(-1.186, 1.186, 30)
        arc = np.c_[h[0] + s * 23.75 * np.cos(a), 25 + 23.75 * np.sin(a), 0 * a]
        line(np.r_[[(b, 3, 0)], arc, [(b, 47, 0)]])
        line(np.c_[h[0] + 0.75 * np.cos(t), 25 + 0.75 * np.sin(t), 10 + 0 * t], 3, (235, 90, 30))
        g = b + 4 * s
        line([(g, 22, 9), (g, 28, 9), (g, 28, 12.5), (g, 22, 12.5), (g, 22, 9)], 2, (120, 130, 150))


def picture(G, f, men, W, H, wide, at, turn, high, say=""):
    im = Image.new("RGB", (W, H), (214, 178, 130))
    dr = ImageDraw.Draw(im)
    cam = Cam(at[0], at[1], wide, W, H, turn, high)
    court(dr, cam)
    things = []
    for c in np.nonzero(G.on[f])[0]:
        X = G.J[f, c].astype(float)
        if np.isnan(X).any():
            continue
        q, k, z = cam(X)
        # (His shadow: where he is over the floor.)
        s, ks, _ = cam(np.array([X[0, 0], X[0, 1], 0]))
        r = 0.9 * ks
        dr.ellipse([s[0] - r, s[1] - r * 0.4, s[0] + r, s[1] + r * 0.4], fill=(178, 142, 100))
        things.append((z[0], "man", c, q, k))
    b = G.ball[f]
    q, k, z = cam(b)
    s, ks, _ = cam(np.array([b[0], b[1], 0]))
    dr.ellipse([s[0] - 0.4 * ks, s[1] - 0.16 * ks, s[0] + 0.4 * ks, s[1] + 0.16 * ks], fill=(150, 110, 70))
    things.append((z, "ball", 0, q, k))
    for _, what, c, q, k in sorted(things, key=lambda t: -t[0]):
        if what == "ball":
            r = 0.39 * k
            dr.ellipse([q[0] - r, q[1] - r, q[0] + r, q[1] + r], fill=(240, 120, 20), outline=(90, 40, 0))
            continue
        shirt = SHIRT[int(G.team[c])]
        for a, b_, w in BONES:
            i, j = G.j[a], G.j[b_]
            col = shirt if a in ("pelvis", "hipL", "hipR") and b_ in ("chest", "hipR", "kneeL", "kneeR") or b_ == "shoulderR" else (40, 40, 46) if b_.startswith("toe") else SKIN
            wd = max(1, int(w * k[i]))
            dr.line([tuple(q[i]), tuple(q[j])], fill=col, width=wd)
            for p in (i, j):
                r = wd / 2 - 0.5
                dr.ellipse([q[p][0] - r, q[p][1] - r, q[p][0] + r, q[p][1] + r], fill=col)
        h = q[G.j["head"]]
        r = 0.42 * k[G.j["head"]]
        dr.ellipse([h[0] - r, h[1] - r, h[0] + r, h[1] + r], fill=SKIN, outline=(250, 240, 60) if c in men else (90, 60, 40), width=3 if c in men else 1)
        if c in men:
            dr.polygon([(h[0], h[1] - r - 3), (h[0] - 6, h[1] - r - 13), (h[0] + 6, h[1] - r - 13)], fill=(250, 240, 60))
    dr.text((4, 3), say, fill=(20, 20, 20))
    return im


def moment(G, f, men, a, label):
    """A row of pictures round a frame; with a.mp4, all of them as a clip."""
    men = [c for c in men if c is not None]
    span = int(a.secs * HZ)
    lo, hi = max(0, f - int(span * 0.55)), min(G.n - 1, f + int(span * 0.45))
    b = G.ball[f, :2]
    at = np.nanmean(G.xy[f, men], 0) if men else b
    wide = a.wide
    if not wide:
        far = np.linalg.norm(b - at)
        wide = float(np.clip(2.4 * far + 8, 11, 46))
        if men and far < 22:
            at = (at + b) / 2
    pick = np.linspace(lo, hi, a.frames).round().astype(int)
    pick[np.abs(pick - f).argmin()] = f
    ims = [
        picture(G, i, men, a.w, a.h, wide, at, a.turn, a.high, f"{(i - f) / HZ:+.2f} s" + (f"  {label}" if n == 0 else ""))
        for n, i in enumerate(pick)
    ]
    row = Image.new("RGB", (a.w * len(ims), a.h))
    for n, im in enumerate(ims):
        row.paste(im, (n * a.w, 0))
    if a.mp4:
        file = os.path.join(a.to, label.split()[0].replace(":", "_") + ".mp4")
        p = subprocess.Popen(
            ["ffmpeg", "-y", "-loglevel", "error", "-f", "rawvideo", "-pix_fmt", "rgb24", "-s", "960x600", "-r", "30", "-i", "-", "-pix_fmt", "yuv420p", file],
            stdin=subprocess.PIPE,
        )
        for i in range(lo, hi, 2):
            p.stdin.write(picture(G, i, men, 960, 600, wide, at, a.turn, a.high, label).tobytes())
        p.stdin.close()
        p.wait()
    return row


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", required=True)
    ap.add_argument("--bug")
    ap.add_argument("--at", help="PART:MS")
    ap.add_argument("--men", default="")
    ap.add_argument("--n", type=int, default=6)
    ap.add_argument("--every", type=int, default=0, help="a sample spread over all of them, not the worst")
    ap.add_argument("--secs", type=float, default=1.2)
    ap.add_argument("--frames", type=int, default=7)
    ap.add_argument("--wide", type=float, default=0)
    ap.add_argument("--w", type=int, default=250)
    ap.add_argument("--h", type=int, default=210)
    ap.add_argument("--turn", type=float, default=0.0)
    ap.add_argument("--high", type=float, default=0.3)
    ap.add_argument("--to", default="/tmp")
    ap.add_argument("--mp4", action="store_true")
    ap.add_argument("--top", type=int, default=0, help="the worst of each of the first so many of the list, to OUT/pics")
    a = ap.parse_args()
    if a.top:
        R = json.load(open(os.path.join(a.out, "bugs.json")))["rates"]
        names = [n for n in sorted(R, key=lambda n: -R[n]["score"]) if R[n]["score"] > 0][: a.top]
        os.makedirs(os.path.join(a.out, "pics"), exist_ok=True)
        L = [subprocess.Popen([sys.executable, __file__, "--out", a.out, "--bug", n, "--n", "5", "--to", os.path.join(a.out, "pics")], stdout=subprocess.DEVNULL) for n in names]
        sys.exit(max(p.wait() for p in L))
    if a.bug:
        L = [r for r in csv.DictReader(open(os.path.join(a.out, "moments.tsv")), delimiter="\t") if r["bug"] == a.bug]
        seen = [r for r in L if float(r["eyes"]) > 0] or L
        if a.every:
            seen = seen[:: max(1, len(seen) // a.n)]
        L = seen[: a.n]
    else:
        part, ms = a.at.split(":")
        L = [dict(part=part, ms=ms, men=a.men, note="", clock="")]
    Gs = {}
    rows = []
    for r in L:
        G = Gs.get(r["part"]) or Gs.setdefault(r["part"], Part(os.path.join(a.out, "rec", r["part"])))
        men = [G.col.get(int(p)) for p in r["men"].split(",") if p != ""]
        rows.append(moment(G, G.f(G.ms(float(r["ms"]))), men, a, f"{r['part']}:{r['ms']} {r['clock']} {r['note'][:60]}"))
    if not rows:
        print("none")
        return
    W = max(r.width for r in rows)
    sheet = Image.new("RGB", (W, sum(r.height + 3 for r in rows)))
    y = 0
    for r in rows:
        sheet.paste(r, (0, y))
        y += r.height + 3
    file = os.path.join(a.to, f"{a.bug or 'moment'}.png")
    sheet.save(file)
    print(file, len(rows), "moments")


if __name__ == "__main__":
    main()
