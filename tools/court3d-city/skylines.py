# THE SKYLINES ON THE GAME'S OWN FLOORS (src/ui/views/LiveGame/courtArt/
# skylines.data.ts): each city's baked film (public/img/cities, see bake.py)
# seen side on from where its film looks, everything in front of its middle
# laid flat and cut out.
#   python skylines.py out.json   (numpy, opencv-python-headless, pillow)
# writes {city: outline}, 940 across, up from 0.
import gzip
import json
import math
import struct
import sys
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

import cv2
import numpy as np
from PIL import Image, ImageDraw

CITIES = Path(__file__).resolve().parents[2] / "public/img/cities"


def rd(k):
    b = gzip.decompress((CITIES / (k + ".bin")).read_bytes())
    n = struct.unpack("<I", b[:4])[0]
    h = json.loads(b[4 : 4 + n])
    return b, n, h


def part(b, n, h, p):
    at = h["at"][p]
    a, l = at[0], at[1]
    raw = np.frombuffer(b, np.uint8, l, 4 + n + a)
    f = at[2]
    st = sum(x[0] * x[1] for x in f)
    N = l // st
    out = np.zeros((N, st), np.uint8)
    put = 0
    for fl in f:
        s, m = fl[0], fl[1]
        on = fl[2] if len(fl) > 2 else 0
        for kk in range(m):
            c = (kk + on) % m
            fr = (put + c * s) * N
            mine = put + c * s
            theirs = mine + on * s if c < on else mine
            v = np.zeros(N, np.int64)
            for q in range(s):
                v += raw[fr + q * N : fr + (q + 1) * N].astype(np.int64) << (8 * q)
            mod = 1 << (8 * s)
            if theirs == mine:
                r = np.cumsum(v) % mod
            else:
                t = np.zeros(N, np.int64)
                for q in range(s):
                    t += out[:, theirs + q].astype(np.int64) << (8 * q)
                r = (v + np.concatenate([[0], t[:-1]])) % mod
            for q in range(s):
                out[:, mine + q] = (r >> (8 * q)) & 255
        put += s * m
    return out.copy()


def sil(k, shot=0, W=1200, H=400, half=None, az=None, up=None):
    b, n, h = rd(k)
    s = h["shots"][shot]
    w = part(b, n, h, "walls")
    xy = w[:, :8].copy().view("<i2") * 0.25
    z = w[:, 8:12].copy().view("<u2") * 0.1 - 300
    so = part(b, n, h, "solids")
    sxy = so[:, :4].copy().view("<i2") * 0.25
    sz = so[:, 4:6].copy().view("<u2")[:, 0] * 0.1 - 300
    return h, s, xy, z, sxy, sz


def proj(k, shot, span, topq=None, rng=2500, slide=0, az=None):
    h, s, xy, z, sxy, sz = sil(k, shot)
    fx, fy = s["from"][:2]
    lx, ly = s["look"][:2]
    d = (
        np.array([lx - fx, ly - fy], float)
        if az is None
        else np.array([math.sin(math.radians(az)), math.cos(math.radians(az))])
    )
    d /= np.linalg.norm(d)
    r = np.array([d[1], -d[0]])
    L = np.array([lx, ly]) + r * slide
    W, H = 1600, int(1600 * 0.32)
    g = np.percentile(z[:, 0], 30)
    im = Image.new("L", (W, H), 0)
    dr = ImageDraw.Draw(im)
    sc = W / span

    def P(x, y, zz):
        q = np.array([x, y]) - L
        return (q @ r) * sc + W / 2, q @ d, H - (zz - g) * sc * 1.0

    a = ((xy[:, 0] - L[0]) * r[0] + (xy[:, 1] - L[1]) * r[1]) * sc + W / 2
    bb = ((xy[:, 2] - L[0]) * r[0] + (xy[:, 3] - L[1]) * r[1]) * sc + W / 2
    dep = (xy[:, 0] - L[0]) * d[0] + (xy[:, 1] - L[1]) * d[1]
    ok = abs(dep) < rng
    y1 = H - (z[:, 1] - g) * sc
    y0 = H - (z[:, 0] - g) * sc
    for i in np.nonzero(ok & (np.maximum(a, bb) > 0) & (np.minimum(a, bb) < W))[0]:
        x0, x1 = sorted((a[i], bb[i]))
        if x1 - x0 > 0.3:
            dr.rectangle([x0, y1[i], x1, max(y0[i], y1[i])], fill=255)
    X = ((sxy[:, 0] - L[0]) * r[0] + (sxy[:, 1] - L[1]) * r[1]) * sc + W / 2
    Y = H - (sz - g) * sc
    dd = (sxy[:, 0] - L[0]) * d[0] + (sxy[:, 1] - L[1]) * d[1]
    for i in range(0, len(X) - 2, 3):
        if abs(dd[i]) < rng and max(X[i : i + 3]) > 0 and min(X[i : i + 3]) < W:
            dr.polygon([(X[j], Y[j]) for j in (i, i + 1, i + 2)], fill=255)
    return im


# city: (film, shot, meters across, meters slid along, times as tall)
S = {
    "Atlanta": ("atl", 0, 2300, 150, 1.5),
    "Austin": ("aus", 0, 2100, 150, 1.4),
    "Beijing": ("bei", 0, 2300, -100, 1.15),
    "Berlin": ("ber", 0, 2500, 0, 1.5),
    "Boston": ("bos", 0, 2500, 100, 1.7),
    "Brooklyn": ("bkn", 0, 2500, -250, 1.1),
    "Buffalo": ("buf", 0, 1800, 0, 1.9),
    "Cairo": ("cai", 0, 2000, 0, 2.0),
    "Calgary": ("cgy", 1, 2100, 250, 1.5),
    "Charlotte": ("cha", 1, 1900, 150, 1.5),
    "Chicago": ("chi", 1, 2500, 0, 1.15),
    "Cincinnati": ("cin", 1, 1700, 250, 1.7),
    "Cleveland": ("cle", 0, 2200, 150, 1.45),
    "Dallas": ("dal", 0, 2200, 50, 1.5),
    "Denver": ("den", 1, 2000, 0, 1.8),
    "Detroit": ("det", 1, 2500, -50, 1.8),
    "Edmonton": ("edm", 0, 2000, 100, 1.6),
    "Houston": ("hou", 0, 2200, 0, 1.4),
    "Indianapolis": ("ind", 1, 1800, 0, 1.7),
    "Istanbul": ("ist", 1, 2600, 0, 2.0),
    "Jacksonville": ("jax", 1, 2000, 0, 1.8),
    "Jakarta": ("jkt", 1, 2500, 0, 1.25),
    "Johannesburg": ("joh", 1, 2600, 0, 1.35),
    "Kansas City": ("kc", 0, 2000, 0, 1.6),
    "Las Vegas": ("lv", 0, 2600, 150, 1.7),
    "London": ("lon", 0, 2600, 0, 1.4),
    "Los Angeles": ("la", 0, 2200, 0, 1.4),
    "Melbourne": ("mel", 1, 2600, 0, 1.3),
    "Memphis": ("mem", 1, 2600, 300, 2.2),
    "Miami": ("mia", 0, 2400, 0, 1.6),
    "Milwaukee": ("mil", 1, 2300, 350, 1.8),
    "Minneapolis": ("min", 1, 2100, 0, 1.6),
    "Manila": ("mnl", 0, 2500, 0, 1.4),
    "Moscow": ("mos", 1, 2300, 0, 1.3),
    "Nashville": ("nash", 1, 2200, -150, 1.8),
    "New Orleans": ("nola", 1, 2000, -100, 1.8),
    "New York": ("nyc", 1, 2600, 0, 1.1),
    "Oklahoma City": ("okc", 1, 1900, 0, 1.5),
    "Paris": ("par", 0, 2200, -100, 1.5),
    "Philadelphia": ("phi", 1, 2400, 150, 1.35),
    "Pittsburgh": ("pit", 0, 2000, 0, 1.7),
    "Portland": ("pdx", 1, 2100, -300, 2.1),
    "Riyadh": ("riy", 0, 2100, 0, 1.4),
    "San Antonio": ("sat", 0, 1900, 0, 1.9),
    "San Diego": ("sd", 1, 2300, 400, 1.9),
    "San Francisco": ("sf", 0, 2000, 50, 1.5),
    "Santiago": ("san", 0, 2400, 0, 1.45),
    "Seattle": ("sea", 0, 2300, -250, 1.35),
    "Seoul": ("seo", 1, 2400, 0, 1.4),
    "Singapore": ("sin", 0, 2600, 0, 1.3),
    "St. Louis": ("stl", 1, 2600, 0, 1.8),
    "Sydney": ("syd", 0, 2600, 0, 1.35),
    "Tampa": ("tam", 0, 2000, 0, 1.8),
    "Taipei": ("tpe", 1, 2300, 150, 1.15),
    "Tel Aviv": ("tlv", 1, 2500, 0, 1.4),
    "Tokyo": ("tyo", 0, 2600, 300, 1.3),
    "Toronto": ("tor", 0, 2600, 0, 1.05),
    "Vancouver": ("van", 1, 2700, 0, 2.0),
    "Warsaw": ("war", 0, 2100, 0, 1.5),
    "Washington": ("was", 0, 2300, 200, 1.9),
    "Kentucky": ("lou", 1, 2400, 100, 1.7),
}
# (With something to be seen through - a bridge, an arch, a tower's legs.)
GAP = {
    "Detroit",
    "Istanbul",
    "Lisbon",
    "San Francisco",
    "Singapore",
    "St. Louis",
    "Sydney",
    "Vancouver",
    "Memphis",
    "Riyadh",
    "Paris",
    "Tokyo",
    "Milwaukee",
    "Cincinnati",
}


def cut(a):
    r, (k, j, span, slide, hx) = a
    im = np.array(proj(k, j, span, slide=slide))
    H, W = im.shape
    im[-14:] = 255
    if r in GAP:
        im = (
            cv2.dilate(im, np.ones((2, 2), np.uint8))
            if r in ("San Francisco", "Lisbon")
            else im
        )
    else:
        n, lab, st, _ = cv2.connectedComponentsWithStats(im)
        for q in range(1, n):
            if st[q, 4] < 60:
                im[lab == q] = 0
        im = np.maximum.accumulate(im, axis=0)
    n, lab = cv2.connectedComponents(im)
    im = np.where(lab == lab[-1, W // 2], 255, 0).astype(np.uint8)
    cs, hi = cv2.findContours(im, cv2.RETR_CCOMP, cv2.CHAIN_APPROX_NONE)
    d = ""
    K = 940 / W
    for c, h in zip(cs, hi[0]):
        ar = cv2.contourArea(c)
        if h[3] >= 0 and ar < (18 if r in GAP else 70):
            continue
        p = cv2.approxPolyDP(c, 1.3, True)[:, 0, :]
        if len(p) < 3:
            continue
        q = [(round(x * K), -round((H - 1 - y) * K * hx)) for x, y in p]
        o = [q[0]]
        for u in q[1:]:
            if u != o[-1]:
                o.append(u)
        s = "M%d %d" % o[0]
        first = True
        for u, v in zip(o, o[1:]):
            for w in (v[0] - u[0], v[1] - u[1]):
                w = str(w)
                s += ("l" if first else "") + (w if first or w[0] == "-" else " " + w)
                first = False
        d += s + "z"
    top = max(
        0, max(-int(round(-(H - 1 - y) * K * hx)) for y in np.nonzero(im.any(1))[0][:1])
    )
    return r, d, top


if __name__ == "__main__":
    with ProcessPoolExecutor(4) as ex:
        R = list(ex.map(cut, S.items()))
    json.dump(
        {r: d for r, d, _ in R},
        open(sys.argv[1], "w"),
        separators=(",", ":"),
        ensure_ascii=False,
    )
