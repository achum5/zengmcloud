# The five of a defense by their own steps, as the game runs them (learned/guardStep.ts,
# helpStep.ts, takesIn.ts): what each sees, in the same order, and how he goes over from
# the man who throws it to the man it goes to. Change it here and there together.
import json, os, re
import numpy as np, torch

ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "../..")
LEARNED = os.path.join(ROOT, "src/ui/views/LiveGame/court3d/learned/")


def ingame(f=None):
    # the networks as they are in the game's files
    if f:
        return np.load(f)
    o = {}
    for p, file, name in (("g_", "guardStep.ts", "GUARD"), ("h_", "helpStep.ts", "HELP")):
        s = open(LEARNED + file).read()
        s = s[s.index(f"const {name}: StepNet = {{") :]
        s = s[s.index("{") : s.index("\n};") + 2]
        s = re.sub(r",(\s*[\]}])", r"\1", re.sub(r"(\w+):", r'"\1":', s))
        o.update({p + k: np.array(v, np.float32) for k, v in json.loads(s).items()})
    return o


RIM = torch.tensor([5.25, 25.0])
I5 = torch.eye(5)


class Data:
    def __init__(s, f):
        Z = np.load(f)
        s.Z = {k: torch.tensor(Z[k]) for k in Z.files}
        for k in ("u", "of", "frm", "nx", "sh", "start", "end", "game"):
            s.Z[k] = s.Z[k].long()
        s.n = len(s.Z["u"])
        # how long the frames go on all right from each on
        ok = Z["ok"]
        n = len(ok)
        np.zeros(n, int)
        Z["start"]
        np.r_[ok[1:], False]
        bad = np.nonzero(~ok | (np.arange(n) == Z["end"]))[0]
        j = np.searchsorted(bad, np.arange(n))
        s.long = torch.tensor(
            np.where(
                ok,
                bad[np.minimum(j, len(bad) - 1)]
                - np.arange(n)
                + (ok[bad[np.minimum(j, len(bad) - 1)]]).astype(int),
                0,
            )
        )

    def win(s, at, K):
        # windows from frame `at` (its own now), 6 before and 2K after, the last one held
        w = at[:, None] + torch.arange(-6, 2 * K + 1)[None]
        w = torch.minimum(w, (at + s.long[at] - 1)[:, None]).clamp(min=0)
        w = torch.maximum(w, s.Z["start"][at][:, None])
        r = {k: v[w] for k, v in s.Z.items() if k not in ("start", "end", "game", "ok")}
        r["n"] = ((s.long[at] - 1) // 2).clamp(max=K)
        return r


class Net(torch.nn.Module):
    def __init__(s, on, sees, does, extra=0, bends=0):
        super().__init__()
        f = on.shape[1] - 1
        s.f = f
        P = lambda x: torch.nn.Parameter(torch.tensor(x))
        z = lambda a, k: np.concatenate(
            [a[:, :-1], np.zeros((len(a), k), np.float32), a[:, -1:]], 1
        )
        on = z(on, extra)
        sees = z(sees, extra)
        if bends:
            g = np.random.default_rng(0)
            sees = np.concatenate(
                [sees, (g.normal(size=(bends, sees.shape[1])) * 0.05).astype(np.float32)]
            )
            does = np.concatenate([does, np.zeros((2, bends), np.float32)], 1)
        s.on, s.sees, s.does = P(on), P(sees), P(does)

    def forward(s, F):
        return (
            F @ s.on[:, :-1].T
            + s.on[:, -1]
            + torch.relu(F @ s.sees[:, :-1].T + s.sees[:, -1]) @ s.does.T
        )


def nets(f=None):
    Z = ingame(f)
    return Net(Z["g_on"], Z["g_sees"], Z["g_does"]), Net(Z["h_on"], Z["h_sees"], Z["h_does"])


def pick(X, i):
    return torch.gather(X, 1, i[..., None].expand(*i.shape, 2))


A_FROM, B_TILL = 1.0, 1.4


class Takes(torch.nn.Module):
    # middle of it, s from it leaving his hand: his, his who shoots it off the catch, the passer's, the rest ; over how long
    def __init__(s):
        super().__init__()
        t = open(LEARNED + "takesIn.ts").read()
        of = lambda nm: [
            float(x)
            for x in re.findall(
                r": (-?[\d.]+)", re.search(r"export const %s = \{[^}]*\}" % nm, t).group(0)
            )
        ]
        s.mid = torch.nn.Parameter(torch.tensor(of("TAKES")))
        s.over = torch.nn.Parameter(torch.tensor(of("TAKES_OVER")))

    def forward(s, since, who, draw, spread):
        k = (
            (since[:, None] - s.mid[who] - spread * draw) / s.over[who].clamp(min=0.3) + 0.5
        ).clamp(0, 1)
        return k * k * (3 - 2 * k)


def off(b, m):
    v = RIM - b
    r = v.norm(dim=1).clamp(min=0.5)
    q = m - b
    return ((q * v).sum(1) <= 0) | ((v[:, 0] * q[:, 1] - v[:, 1] * q[:, 0]).abs() / r >= 3)


def view(z, P, t, ut, air, held, ext, G, H, noise, keep):
    # everyone's next step with the ball ut's
    O, of = z["O"], z["of"]
    n = len(ut)
    I = torch.arange(n)
    J = torch.arange(5)
    sh, rel, far = z["sh"][:, t], z["rel"][:, t], z["far"][:, t]
    b = O[I, t, ut]
    b1 = O[I, t - 2, ut]
    b2 = O[I, t - 4, ut]
    v = RIM - b
    r = v.norm(dim=1).clamp(min=0.5)
    E = v / r[:, None]
    d = P[t]
    q = d - b[:, None]
    g = (of[:, t] == ut[:, None]).long().argmax(1)
    sc = torch.zeros(n)
    go = torch.ones(n)
    for j in range(8):
        if t - 2 * j < 0:
            break
        with torch.no_grad():
            go = go * off(O[I, t - 2 * j, ut], P[t - 2 * j][I, g]).float()
            sc = sc + 0.2 * go
    cr = E[:, None, 0] * q[..., 1] - E[:, None, 1] * q[..., 0]
    sd = torch.where(cr >= 0, 1.0, -1.0)
    fr = lambda y: [
        (y * E[:, None]).sum(2),
        (E[:, None, 0] * y[..., 1] - E[:, None, 1] * y[..., 0]) * sd,
    ]
    ex = lambda y: y[:, None].expand(n, 5, 2)
    e5 = lambda y: y[:, None].expand(n, 5)
    mineu = (sh == ut) & (sh >= 0)
    so = torch.where(mineu, (2 - rel).clamp(min=0), 0 * rel)
    fz = far >= 10
    jump = so * fz
    ins = so * ~fz
    sm = torch.where((sh >= 0) & ~mineu, (3 - rel).clamp(min=0), 0 * rel)
    ms = (of[:, t] == sh[:, None]).float() * sm[:, None]
    mj = ms * fz[:, None]
    mi = ms * ~fz[:, None]
    com = (
        [e5(r)]
        + fr(q)
        + fr(ex((b - b1) * 5))
        + fr(ex((b1 - b2) * 5))
        + fr((d - P[t - 2]) * 5)
        + fr((P[t - 2] - P[t - 4]) * 5)
    )
    h5 = e5(held)
    a5 = e5(air)
    FG = (
        com
        + fr((P[t - 4] - P[t - 6]) * 5)
        + [
            h5,
            (b[:, None, 1] - 25) * sd * torch.where(E[:, None, 0] > 0, 1.0, -1.0),
            a5,
            e5(jump),
            e5(ins),
            (q**2).sum(2).add(1e-6).sqrt(),
        ]
    )
    m = pick(O[:, t], of[:, t])
    m1 = pick(O[:, t - 2], of[:, t])
    gd = d[I, g]
    gd1 = P[t - 2][I, g]
    gi = (q * E[:, None]).sum(2)
    ga = cr.abs() + torch.relu(-gi) + torch.relu(gi - r[:, None])
    A = ga[:, None].expand(n, 5, 5) + I5[None] * 999
    A = A + (J[None, None] == g[:, None, None]) * 999.0
    jm = A.argmin(2)
    ds = torch.gather(ga, 1, jm)
    dl = torch.gather(gi, 1, jm)
    sa = torch.where((sh >= 0) & fz, (3 - rel).clamp(min=0), 0 * rel)
    on = (sa > 0).float()[:, None]
    vv = z["sq"][:, t][:, None] - d
    l = vv.norm(dim=2).clamp(min=0.1)
    vv = vv * (l.clamp(max=12) / l)[..., None] * on[..., None]
    w = d[:, None] - d[:, :, None]
    ve = (d - P[t - 2]) * 5
    wa = w + 0.3 * (ve[:, None] - ve[:, :, None])
    rm = []
    for z_, f_ in ((wa, 8.0), (w, 4.0)):
        l_ = (z_**2).sum(3).add(1e-3).sqrt() + I5[None] * 99
        rm += fr((z_ / l_[..., None] * torch.relu(1 - l_ / f_)[..., None]).sum(2))
    FH = (
        com
        + fr(m - d)
        + fr((m - m1) * 5)
        + fr(ex(gd - b))
        + fr(ex((gd - gd1) * 5))
        + [
            ds.clamp(max=12),
            dl.clamp(-5, 25),
            e5(sc).clamp(max=1.6),
            a5,
            h5,
            e5(jump),
            e5(ins),
            mj,
            mi,
            e5(sa),
            l.clamp(max=12) * on + 12 * (1 - on),
        ]
        + fr(vv)
        + rm
        + [((w**2).sum(3).add(1e-3).sqrt() + I5[None] * 99).min(2).values.clamp(max=12)]
    )
    a, bb, old, mine = ext
    FG = FG + [a, bb, bb * old]
    FH = FH + [a, bb, bb * old, a * mine]
    FG = torch.stack(FG, 2)
    FH = torch.stack(FH, 2)
    ig = (J[None] == g[:, None]).float()[..., None]
    loose = (0.2 + 0.8 * (b - b1).norm(dim=1) * 5 / 9).clamp(max=1.4)[:, None, None]
    yg, yh = G(FG), H(FH)
    if keep is not None:
        keep.append((FG, FH, yg, yh, ig, ext))
    y = ig * (yg + noise[0] * loose) + (1 - ig) * (yh + noise[1] * loose)
    return (
        y[..., :1] * E[:, None]
        + (y[..., 1] * sd)[..., None] * torch.stack([-E[:, 1], E[:, 0]], 1)[:, None]
    )


def roll2(z, G, H, T, K, noise=1.0, spread=0.35, legs=0.2, keep=None):
    D, O, u, of = [z[k] for k in ("D", "O", "u", "of")]
    n = len(D)
    P = [D[:, i] for i in range(7)]
    w1 = torch.zeros(n, 5, 2)
    ow = torch.randn(n, 5, 2) * torch.tensor([1.0, 1.6])
    oh = torch.randn(n, 5, 2) * 0.6
    dr = torch.randn(n, 5)
    dr2 = torch.randn(n, 5)
    for k in range(K):
        t = 6 + 2 * k
        w1 = 0.3 * w1 + 0.3 * torch.randn(n, 5, 2)
        ow = 0.95 * ow + 0.31 * torch.randn(n, 5, 2) * torch.tensor([1.0, 1.6])
        oh = 0.95 * oh + 0.31 * 0.6 * torch.randn(n, 5, 2)
        ns = (noise * (w1 + ow), noise * (w1 + oh))
        nx, frm, lv, gone, air, held = [
            z[q][:, t] for q in ("nx", "frm", "lv", "gone", "air", "held")
        ]
        fly = air > 0
        ut = u[:, t].clamp(min=0)
        aft = (frm >= 0) & (gone < 1.5) & (frm != ut) & (u[:, t] >= 0)
        pre = (
            ~fly & (nx >= 0) & (lv < 1.3) & (nx != ut) & (u[:, t] >= 0)
        )  # it has just gone | it is about to go (the next one, maybe)
        far20 = (z["far"][:, t] >= 20) & (z["sh"][:, t] >= 0)
        al = torch.arange(n)
        cat = z["nxt"][:, t]

        def whose(to, fr_, c):
            sh_ = (z["sh"][:, t] == to) & far20 & (z["rel"][:, t] - c < 1.0)
            return torch.where(
                of[:, t] == to[:, None],
                sh_[:, None].long().expand(n, 5),
                torch.where(of[:, t] == fr_[:, None], 2, 3),
            )

        a = (pre.float() * (1 - lv / A_FROM).clamp(0, 1))[:, None].expand(n, 5)
        bb = (aft.float() * (1 - gone / B_TILL).clamp(0, 1))[:, None].expand(n, 5)
        mn = (of[:, t] == nx[:, None]).float()
        one = torch.ones(n, 5)
        e = lambda old, i: (a[i], bb[i], old * one[i], mn[i])

        def part(i, to, air_, held_, old):
            return view(
                {q: z[q][i] for q in ("O", "of", "sh", "rel", "far", "sq")},
                [p[i] for p in P],
                t,
                to[i],
                air_[i],
                held_[i],
                e(old, i),
                G,
                H,
                (ns[0][i], ns[1][i]),
                keep,
            )

        y = view(z, P, t, ut, air, held, e(0, al), G, H, ns, keep)
        i = torch.nonzero(aft)[:, 0]
        if len(i):
            s = T(gone, whose(ut, frm, air), dr, spread)
            y_ = part(i, frm, 0 * air, z["was"][:, t], 1)
            y = y.clone()
            y[i] = y_ + (y[i] - y_) * s[i][..., None]
        i = torch.nonzero(pre)[:, 0]
        if len(i):
            s = T(-lv, whose(nx.clamp(min=0), ut, cat), dr2, spread)
            y_ = part(i, nx, cat, 0 * held, 0)
            y = y.clone()
            y[i] = y[i] + (y_ - y[i]) * s[i][..., None]
        d = P[t]
        ve = (d - P[t - 2]) * 5
        y = y + (ve - y) * legs
        nd = d + 0.2 * y
        P.append((d + nd) / 2)
        P.append(nd)
    return P
