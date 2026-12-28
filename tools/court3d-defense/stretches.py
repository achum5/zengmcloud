# stretches.py OUT.npz GAME.npz.. | OUT.npz PLAYED.json.. : every half-court stretch of tracked games, or of our
# possessions as played, as frames one after another
# frame: D 5x2, O 5x2 (rim at 5.25,25), of (whom each defender has), u (with it, or it is in the air to), air, held, gone (since it left the last man's hand), frm (that man), nx, nxt (who gets it next, in how long), sh (who shoots it, or -1), rel (s to that), far shots or near
import sys, os, json, warnings, itertools

warnings.filterwarnings("ignore")
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "../court3d-tape/nba"))
import numpy as np, frames
from multiprocessing import Pool

RIM = np.array([5.25, 25.0])
PERMS = np.array(list(itertools.permutations(range(5))))


def match(O, D, ball):
    g = 0.62 * O + 0.11 * ball[:, None] + 0.27 * RIM
    C = np.hypot(*np.moveaxis(D[:, :, None] - g[:, None], 3, 0))
    cs = C[:, np.arange(5)[None], PERMS].sum(2)
    bi = cs.argmin(1)
    cur = None
    bt = 0
    out = np.zeros((len(O), 5), np.int8)
    for t in range(len(O)):
        if cur is None:
            cur = bi[t]
        elif bi[t] != cur and cs[t, cur] - cs[t, bi[t]] > 3:
            bt += 1
            if bt >= 5:
                cur = bi[t]
                bt = 0
        else:
            bt = 0
        out[t] = PERMS[cur]
    return out


def words(h, O, shot):
    # h: slot of the offense with it, -1 in the air ; shot: (frame it left, slot, far) or None
    n = len(h)
    u = np.full(n, -1, np.int8)
    air = np.zeros(n, np.float32)
    held = np.zeros(n, np.float32)
    gone = np.full(n, 9, np.float32)
    frm = np.full(n, -1, np.int8)
    nx = np.full(n, -1, np.int8)
    nxt = np.full(n, 9, np.float32)
    lv = np.full(n, 9, np.float32)
    was = np.zeros(n, np.float32)
    t = 0
    end = n if shot is None else min(n, shot[0] + 1)
    ps = []
    while t < end:
        if h[t] >= 0:
            u[t] = h[t]
            held[t] = held[t - 1] + 0.1 if t and h[t - 1] == h[t] else 0
            t += 1
            continue
        e = t
        while e < end and h[e] < 0:
            e += 1
        if e < end and t > 0 and h[t - 1] != h[e] and e - t < 16:
            u[t:e] = h[e]
            air[t:e] = (e - np.arange(t, e)) / 10
            ps.append((t - 1, e, h[t - 1], h[e]))
        elif e < end and t > 0 and h[t - 1] == h[e] and e - t < 16:
            u[t:e] = h[e]
            held[t:e] = held[t - 1]  # lost sight of, still his
        t = e
    for a, e, f, g in ps:
        k = np.arange(max(0, a - 20), e)
        nx[k] = g
        nxt[k] = (e - k) / 10
        lv[k] = np.maximum(0, (a - k) / 10)
        k = np.arange(a, min(n, a + 25))
        gone[k] = (k - a) / 10
        frm[k] = f
        was[k] = held[a] + gone[k]
    # (whoever gets it next: only from the last one before it on)
    return u, air, held, gone, frm, nx, nxt, lv, np.minimum(was, 3)


def pack(D, O, of, h, shot, out):
    n = len(h)
    u, air, held, gone, frm, nx, nxt, lv, was = words(h, O, shot)
    sh = np.full(n, -1, np.int8)
    rel = np.full(n, 9, np.float32)
    sq = np.zeros((n, 2), np.float32)
    far = np.zeros(n, np.float32)
    if shot is not None:
        k = np.arange(max(0, shot[0] - 40), min(n, shot[0] + 1))
        sh[k] = shot[1]
        rel[k] = (shot[0] - k) / 10
        sq[k] = O[min(shot[0], n - 1), shot[1]]
        far[k] = np.hypot(*(sq[k[0]] - RIM))
    ok = u >= 0
    r = np.hypot(*np.moveaxis(O[np.arange(n), np.maximum(u, 0)] - RIM, -1, 0))
    ok &= (r >= 4) & (r <= 34)
    if shot is not None:
        ok[shot[0] :] = False
    out.append(
        dict(
            D=D.astype(np.float32),
            O=O.astype(np.float32),
            of=of,
            u=u,
            air=air,
            held=np.minimum(held, 3),
            gone=gone,
            frm=frm,
            nx=nx,
            nxt=nxt,
            lv=lv,
            was=was,
            sh=sh,
            rel=rel,
            sq=sq,
            far=far,
            ok=ok,
        )
    )


def nba(f):
    Z = np.load(f, allow_pickle=True)
    F = {k: Z[k] for k in ("t", "seg", "ball", "xy", "team", "pid")}
    gc = Z["gc"]
    F["hold"] = frames._holder(F)
    n = len(F["hold"])
    off = np.zeros(n, np.int64)
    last = 0
    for i, h in enumerate(F["hold"]):
        if h >= 0:
            last = F["team"][i, h]
        off[i] = last
    F["off"] = F["team"] == off[:, None]
    F["hoop"] = frames._attacked(F, off, np.nanmean(np.where(F["off"], F["xy"][..., 0], np.nan), 1))
    X = F["xy"]
    B = F["ball"]
    seg = F["seg"]
    hold = F["hold"]
    F["team"]
    H = np.where(F["hoop"][:, 0] < 47, 5.25, 88.75)
    half = (np.abs(X[..., 0] - H[:, None]) < 44).all(1)
    run = np.r_[False, np.diff(gc) < -0.01]
    run = np.convolve(run, np.ones(5), "same") > 0
    # a shot: it goes from his hand to the rim
    sh = []
    for i in range(1, n - 12):
        if hold[i] >= 0 or hold[i - 1] < 0:
            continue
        for k in range(1, 26):
            if i + k >= n or seg[i + k] != seg[i] or hold[i + k] >= 0:
                break
            if (
                abs(B[i + k, 2] - 10) < 1.6
                and np.hypot(B[i + k, 0] - H[i - 1], B[i + k, 1] - 25) < 2.2
            ):
                sh.append(i - 1)
                break
    sh = set(sh)
    ok = half & run & (F["off"].sum(1) == 5) & np.isfinite(X).all((1, 2))
    cut = np.zeros(n, bool)
    cut[1:] = (
        (seg[1:] != seg[:-1]) | (off[1:] != off[:-1]) | (ok[1:] != ok[:-1]) | (H[1:] != H[:-1])
    )
    for s in sh:
        cut[s + 1] = True
    E = np.r_[np.nonzero(cut)[0], n]
    a = 0
    out = []
    for b in E:
        if ok[a] and b - a >= 16:
            s = 1 if H[a] < 47 else -1
            Y = X[a:b] if s > 0 else np.array([94, 50.0]) - X[a:b]
            o = np.nonzero(F["off"][a])[0]
            d = np.nonzero(~F["off"][a])[0]
            O = Y[:, o]
            D = Y[:, d]
            bl = B[a:b, :2] if s > 0 else np.array([94, 50.0]) - B[a:b, :2]
            of = match(O, D, bl)
            ix = np.full(11, -1)
            ix[o] = range(5)
            h = ix[hold[a:b]]
            h = np.where(hold[a:b] < 0, -1, h)
            shot = (
                (b - 1 - a, int(h[b - 1 - a]), 0) if (b - 1) in sh and h[b - 1 - a] >= 0 else None
            )
            pack(D, O, of, h, shot, out)
        a = b
    return out


def ours(f):
    out = []
    for w in json.load(open(f)):
        X = np.array(w["xy"], np.float32).reshape(-1, 10, 2)
        m = np.array(w["off"])
        o = np.nonzero(m)[0]
        d = np.nonzero(~m)[0]
        ix = np.full(11, -1)
        ix[o] = range(5)
        h = np.array(w["h"])
        h = np.where(h < 0, -1, ix[h])
        h[-1] = ix[w["sh"]]
        mu = np.array(w["mu"])[:, o]
        of = np.zeros((len(h), 5), np.int8)
        di = np.full(11, -1)
        di[d] = range(5)
        for q in range(5):
            y = di[mu[:, q]]
            k = y >= 0
            of[np.nonzero(k)[0], y[k]] = q
        if len(h) >= 16:
            pack(X[:, d], X[:, o], of, h, (len(h) - 1, int(ix[w["sh"]]), 0), out)
    return out


if __name__ == "__main__":
    out, fs = sys.argv[1], sys.argv[2:]
    real = fs[0].endswith(".npz")
    with Pool(4) as p:
        R = [(k, x) for k, l in enumerate(p.imap(nba if real else ours, fs)) for x in l]
    A = {k: np.concatenate([x[k] for _, x in R]) for k in R[0][1]}
    L = np.array([len(x["u"]) for _, x in R])
    A["game"] = np.concatenate([np.full(l, g, np.int16) for l, (g, _) in zip(L, R)])
    A["end"] = np.repeat(np.cumsum(L) - 1, L)
    A["start"] = np.repeat(np.cumsum(L) - L, L)
    np.savez(out, **A)
    print(
        out,
        len(R),
        "stretches",
        len(A["u"]),
        "moments",
        round(A["ok"].mean(), 2),
        "shots",
        int(((A["rel"] == 0) & (A["sh"] >= 0)).sum()),
    )
