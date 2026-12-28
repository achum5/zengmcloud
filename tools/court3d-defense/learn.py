# learn.py NBA.npz OURS.npz SECONDS OUT.pt [FROM.pt]: the five's steps taught on from what the
# game has (README.md). Whole stretches of 2.8 s run on from their own steps, put right by
# where NBA men were, and - on theirs and on ours - by how NBA men stand, close out, push off
# and keep apart all in all, the same moments of each.
import os, sys, time
import numpy as np, torch
from steps import *


def fresh(f=None):
    G, H = nets()
    T = Takes()
    if f:
        s = torch.load(f)
        G.load_state_dict(s["G"])
        H.load_state_dict(s["H"])
        T.load_state_dict(s["T"])
    return G, H, T


def cells(z, P, ts):
    o = []
    for k in ts:
        t = 6 + 2 * k
        n = len(P[0])
        I = torch.arange(n)
        u = z["u"][:, t].clamp(min=0)
        b = z["O"][I, t, u]
        m = pick(z["O"][:, t], z["of"][:, t])
        ok = (k <= z["n"])[:, None] & (z["of"][:, t] != u[:, None]) & (z["u"][:, t] >= 0)[:, None]
        br = (b - RIM).norm(dim=1)[:, None].expand(n, 5)
        mr = (m - RIM).norm(dim=2)
        mb = (m - b[:, None]).norm(dim=2)
        c = (
            ((br >= 18).long() + (br >= 24).long()) * 9
            + ((mr >= 12).long() + (mr >= 22).long()) * 3
            + (mb >= 14).long()
            + (mb >= 24).long()
        )
        v = (P[t] - P[t - 2]) * 5
        v0 = (P[t - 2] - P[t - 4]) * 5
        o.append(
            torch.cat(
                [
                    c[..., None].float(),
                    torch.stack(
                        [
                            (P[t] - m + 1e-4).norm(dim=2),
                            (P[t] - RIM + 1e-4).norm(dim=2),
                            (v + 1e-3).norm(dim=2),
                            ((v - v0) * 5 + 1e-2).norm(dim=2).clamp(max=40),
                        ],
                        2,
                    ),
                ],
                2,
            )[ok]
        )
    return torch.cat(o)


def closes(z, P, K):
    # each man whose own gets a pass: how far off where he is, and nearer by, each .2 s from .6 before it leaves to 1.4 on
    o = []
    for k in range(1, K):
        t = 6 + 2 * k
        n = len(P[0])
        I = torch.arange(n)
        pre = (
            (z["nx"][:, t] >= 0)
            & (z["air"][:, t] <= 0)
            & (z["lv"][:, t] <= 0.65)
            & (z["lv"][:, t] >= 0)
        )
        z["air"][:, t] > 0
        po = (z["gone"][:, t] < 1.45) & (z["frm"][:, t] >= 0)
        u = z["u"][:, t].clamp(min=0)
        who = torch.where(pre, z["nx"][:, t], u)
        ok = (k + 1 <= z["n"]) & (pre | po)
        tau = torch.where(pre, -z["lv"][:, t], z["gone"][:, t])
        c = z["O"][I, t, who]
        z["O"][I, t + 2, who]
        far = (c - RIM).norm(dim=1)
        ok &= far >= 14
        m = (z["of"][:, t] == who[:, None]).long().argmax(1)
        D0 = (P[t][I, m] - c + 1e-4).norm(dim=1)
        D1 = (P[t + 2][I, m] - c + 1e-4).norm(dim=1)
        shot = (z["sh"][:, t] == who) & (
            z["rel"][:, t] - torch.where(pre, z["nxt"][:, t], z["air"][:, t]) < 0.95
        )
        ph = ((tau + 0.6) / 0.4).floor().clamp(0, 4)
        ds = (D0 >= 8).float() + (D0 >= 11) + (D0 >= 14) + (D0 >= 18)
        key = ph * 10 + ds * 2 + shot.float()
        o.append(torch.stack([key.detach(), (D0 - D1) / 0.2, D0], 1)[ok])
    return torch.cat(o)


def w1(a, b):
    return (a.sort(0).values - b.sort(0).values).abs().mean(0)


def pools(X, nk):
    k = X[:, 0].long()
    return {int(c): X[k == c][:, 1:] for c in k.unique()}


def against(A, B, W, least=12):
    L = 0
    k = A[:, 0].long()
    tot = 0
    for c in k.unique():
        a = A[k == c][:, 1:]
        b = B.get(int(c))
        if b is None or len(a) < least or len(b) < 40:
            continue
        b = b.sort(0).values[((torch.arange(len(a)) + 0.5) / len(a) * len(b)).long()]
        L = L + (w1(a, b) * W).sum() * len(a)
        tot += len(a)
    return L / max(1, tot)


def pair(A, B, W, least=12):
    L = 0
    tot = 0
    ka, kb = A[:, 0].long(), B[:, 0].long()
    for c in ka.unique():
        a = A[ka == c][:, 1:]
        b = B[kb == c][:, 1:]
        n = min(len(a), len(b))
        if n < least:
            continue
        L = L + (w1(a[torch.randperm(len(a))[:n]], b[torch.randperm(len(b))[:n]]) * W).sum() * n
        tot += n
    return L / max(1, tot)


def starts(d, test, cut):
    Z = d.Z
    g = Z["game"]
    ok = d.long >= 9
    ok &= (g >= cut) if test else (g < cut)
    al = torch.nonzero(ok)[:, 0]
    ps = al[(Z["nx"][al] >= 0) & (Z["lv"][al] > 0.05) & (Z["lv"][al] < 1.05) & (Z["air"][al] <= 0)]
    sh = al[(Z["sh"][al] >= 0) & (Z["rel"][al] < 3)]
    return al, ps, sh


def mix(d, s, n):
    al, ps, sh = s
    q = lambda x, k: x[torch.randint(0, len(x), (k,))]
    return torch.cat([q(al, n // 3), q(ps, n - n // 3 - n // 6), q(sh, n // 6)])


def pushes(z, P, K):
    # from .6 s before it leaves to 1.4 after: how hard each pushes off, how fast he goes: his man, the passer's, the rest
    o = []
    for k in range(1, K):
        t = 6 + 2 * k
        n = len(P[0])
        pre = (z["nx"][:, t] >= 0) & (z["air"][:, t] <= 0) & (z["lv"][:, t] <= 0.65)
        po = (z["gone"][:, t] < 1.45) & (z["frm"][:, t] >= 0)
        ok = (k + 1 <= z["n"]) & (pre | po)
        tau = torch.where(pre, -z["lv"][:, t], z["gone"][:, t])
        ph = ((tau + 0.6) / 0.4).floor().clamp(0, 4)[:, None].expand(n, 5)
        to = torch.where(pre, z["nx"][:, t], z["u"][:, t])
        fr = torch.where(pre, z["u"][:, t], z["frm"][:, t])
        of = z["of"][:, t]
        who = torch.where(of == to[:, None], 0, torch.where(of == fr[:, None], 1, 2))
        v = (P[t] - P[t - 2]) * 5
        w = (P[t + 2] - P[t]) * 5
        o.append(
            torch.stack(
                [
                    (ph * 3 + who),
                    ((w - v) * 5 + 1e-2).norm(dim=2).clamp(max=40),
                    (w + 1e-3).norm(dim=2),
                ],
                2,
            )[ok].reshape(-1, 3)
        )
    return torch.cat(o)


def team(z, P, ts):
    # the five as one, by how far out the ball is and if it is on the move: how near his man and the next are to it, how near each other the nearest pairs, how deep and how far out; and if the way in is open (soft)
    o = []
    for k in ts:
        t = 6 + 2 * k
        n = len(P[0])
        I = torch.arange(n)
        u = z["u"][:, t].clamp(min=0)
        b = z["O"][I, t, u]
        b1 = z["O"][I, t - 4, u]
        v = RIM - b
        r = v.norm(dim=1).clamp(min=0.5)
        E = v / r[:, None]
        q = P[t] - b[:, None]
        d = (q**2).sum(2).add(1e-3).sqrt()
        m = (z["of"][:, t] == u[:, None]).float()
        own = (d * m).sum(1)
        sec = (d + m * 99).min(1).values
        gi = (q * E[:, None]).sum(2)
        ga = ((E[:, None, 0] * q[..., 1] - E[:, None, 1] * q[..., 0]) ** 2 + 1e-3).sqrt()
        S = torch.sigmoid
        bl = (
            S((gi - 0.5) / 0.25) * S((r[:, None] + 2 - gi) / 0.25) * S((2.2 + 0.08 * gi - ga) / 0.3)
        )
        nr, j = d.min(1)
        op = (1 - bl).prod(1) * (1 - S((5 - nr) / 0.3) * S((gi[I, j] + 0.5) / 0.25))
        pp = ((P[t][:, TU[0]] - P[t][:, TU[1]]) ** 2).sum(2).add(1e-3).sqrt().sort(1).values[:, :3]
        dr = ((P[t] - RIM) ** 2).sum(2).add(1e-3).sqrt().sort(1).values
        fly = z["air"][:, t] > 0
        ok = (k <= z["n"]) & (z["u"][:, t] >= 0) & ~fly
        key = ((r >= 10).long() + (r >= 15) + (r >= 22)) * 2 + (
            (b - b1).norm(dim=1) * 2.5 > 6
        ).long()
        o.append(
            torch.cat(
                [
                    key[:, None].float(),
                    torch.stack([own.clamp(max=15), sec.clamp(max=20)], 1),
                    pp,
                    dr[:, :2],
                    dr[:, 4:],
                    op[:, None],
                ],
                1,
            )[ok]
        )
    return torch.cat(o)


TU = torch.triu_indices(5, 5, 1)


def opened(A, B):
    # as often open as theirs, all in all in each place
    L = 0
    n = 0
    k = A[:, 0].long()
    for c in k.unique():
        a = A[k == c][:, -1]
        if len(a) < 25 or int(c) not in B:
            continue
        L = L + (a.mean() - B[int(c)][:, -1].mean()).abs() * len(a)
        n += len(a)
    return L / max(1, n)


def dists(z, P, K):
    # his man, whoever is about to get it or has just got it out there: how far off him he is, by when, and if he shoots it at once
    o = []
    for k in range(1, K + 1):
        t = 6 + 2 * k
        n = len(P[0])
        I = torch.arange(n)
        pre = (z["nx"][:, t] >= 0) & (z["air"][:, t] <= 0) & (z["lv"][:, t] <= 1.05)
        po = (z["gone"][:, t] < 1.45) & (z["frm"][:, t] >= 0) & ~pre
        u = z["u"][:, t].clamp(min=0)
        who = torch.where(pre, z["nx"][:, t], u)
        ok = (k <= z["n"]) & (pre | po)
        tau = torch.where(pre, -z["lv"][:, t], z["gone"][:, t])
        c = z["O"][I, t, who]
        ok &= (c - RIM).norm(dim=1) >= 20
        m = (z["of"][:, t] == who[:, None]).long().argmax(1)
        D0 = (P[t][I, m] - c + 1e-4).norm(dim=1)
        shot = (z["sh"][:, t] == who) & (
            z["rel"][:, t] - torch.where(pre, z["nxt"][:, t], z["air"][:, t]) < 0.95
        )
        o.append(torch.stack([((tau + 1) / 0.4).floor().clamp(0, 5) * 2 + shot.float(), D0], 1)[ok])
    return torch.cat(o)


if __name__ == "__main__":
    torch.set_num_threads(int(os.environ.get("TH", "3")))
    torch.manual_seed(int(os.environ.get("SEED", "1")))
    SEC = float(sys.argv[3])
    out = sys.argv[4]
    IN = sys.argv[5] if len(sys.argv) > 5 else None
    K = 14
    E_ = lambda k, v: float(os.environ.get(k, v))
    d = Data(sys.argv[1])
    o = Data(sys.argv[2])
    g0, h0 = nets()
    G, H, T = fresh(IN)
    sN = starts(d, 0, 90)
    sO = starts(o, 0, 99)
    with torch.no_grad():
        CP = []
        CL = []
        CU = []
        CD = []
        CT = []
        for _ in range(12):
            z = d.win(mix(d, sN, 4000), K)
            R = [z["D"][:, q] for q in range(35)]
            CP.append(cells(z, R, (4, 9, 13)))
            CL.append(closes(z, R, K))
            CU.append(pushes(z, R, K))
            CD.append(dists(z, R, K))
            CT.append(team(z, R, (4, 9, 13)))
        CP = pools(torch.cat(CP), 27)
        CL = pools(torch.cat(CL), 50)
        CU = pools(torch.cat(CU), 15)
        CD = pools(torch.cat(CD), 12)
        CT = pools(torch.cat(CT), 8)
    W1 = torch.tensor([0.25, 0.12, 0.12, 0.012]) * E_("WC", 1)
    W2 = torch.tensor([0.12, 0.04]) * E_("WL", 1)
    W3 = torch.tensor([0.03, 0.06]) * E_("WU", 1)
    W4 = torch.tensor([0.25]) * E_("WD", 1)
    W5 = torch.tensor([0.25, 0.1, 0.25, 0.12, 0.08, 0.08, 0.05, 0.05, 0]) * E_("WT", 1)
    WOP = E_("WOP", 12)
    LA = E_("ANCH", 0.02)
    WO = E_("WO", 1)
    LR = E_("LR", 1e-3)
    ps = list(G.parameters()) + list(H.parameters())
    opt = torch.optim.Adam([dict(params=ps), dict(params=list(T.parameters()), k=3)], LR)
    t0 = time.time()
    it = 0
    acc = []
    while time.time() - t0 < SEC:
        for p in opt.param_groups:
            p["lr"] = (LR * (1 - (time.time() - t0) / SEC) + 3e-5) * p.get("k", 1)
        B1, B2 = 288, 288
        a = d.win(mix(d, sN, B1), K)
        b = o.win(mix(o, sO, B2), K)
        z = {k: torch.cat([a[k], b[k]]) for k in a}
        if it % 2:
            for k in ("D", "O", "sq"):
                z[k] = z[k].clone()
                z[k][..., 1] = 50 - z[k][..., 1]
        n = B1 + B2
        keep = []
        X = dict(z)
        X["D"] = z["D"].clone()
        X["D"][:, :7] += torch.randn(n, 1, 5, 2) * (
            0.3 + 0.7 * (torch.rand(n, 1, 1, 1) < 0.3).float()
        )
        P = roll2(X, G, H, T, K, keep=keep)
        isn = torch.arange(n) < B1
        R = [z["D"][:, q] for q in range(35)]
        loss = 0
        for k in range(1, K + 1):
            e = 6 + 2 * k
            al = (k <= z["n"]) & isn
            loss = loss + (al[:, None] * ((P[e] - R[e]) ** 2).sum(2).add(0.05).sqrt()).sum() / (
                5 * al.sum() + 1
            )
        loss = loss / K
        h = lambda y, s: [v[s] for v in y]
        zs = lambda s: {k: v[s] for k, v in z.items()}
        za, zb = zs(slice(0, B1)), zs(slice(B1, n))
        Pa, Pb, Ra = h(P, slice(0, B1)), h(P, slice(B1, n)), h(R, slice(0, B1))
        C = range(3, K + 1, 2)
        ca = pair(cells(za, Pa, C), cells(za, Ra, C), W1)
        cb = against(cells(zb, Pb, C), CP, W1)
        la = pair(closes(za, Pa, K), closes(za, Ra, K), W2)
        lb = against(closes(zb, Pb, K), CL, W2, 8)
        ua = pair(pushes(za, Pa, K), pushes(za, Ra, K), W3)
        ub = against(pushes(zb, Pb, K), CU, W3)
        da = pair(dists(za, Pa, K), dists(za, Ra, K), W4)
        db = against(dists(zb, Pb, K), CD, W4, 8)
        ta_ = team(za, Pa, C)
        tb_ = team(zb, Pb, C)
        ta = against(ta_, CT, W5) + WOP * opened(ta_, CT)
        tb = against(tb_, CT, W5) + WOP * opened(tb_, CT)
        an = 0
        for FG, FH, yg, yh, ig, ext in keep:
            with torch.no_grad():
                y0g, y0h = g0(FG), h0(FH)
                ph = torch.maximum(ext[0], ext[1])
                w = (1 - ph).clamp(0, 1)
            an = (
                an
                + (
                    (ig[..., 0] * w * torch.where(FG[..., 0] < 17, 1.0, 0.6))[..., None]
                    * (yg - y0g) ** 2
                ).mean()
                + (
                    ((1 - ig[..., 0]) * w * torch.where(FG[..., 0] < 17, 1.0, 0.25))[..., None]
                    * (yh - y0h) ** 2
                ).mean()
            )
        an = an / K
        L = (
            loss
            + ca
            + WO * cb
            + la
            + WO * lb
            + ua
            + WO * ub
            + da
            + WO * db
            + ta
            + WO * tb
            + LA * an
        )
        opt.zero_grad()
        L.backward()
        torch.nn.utils.clip_grad_norm_(ps, 1.0)
        opt.step()
        it += 1
        acc.append([float(x.detach()) for x in (loss, ca, cb, la, lb, ua, ub, da, db, ta, tb, an)])
        if it % 100 == 0:
            print(
                it,
                int(time.time() - t0),
                " ".join("%.2f" % x for x in np.mean(acc, 0)),
                "T",
                [round(float(x), 2) for x in T.mid],
                [round(float(x), 2) for x in T.over],
                flush=True,
            )
            acc = []
    torch.save(dict(G=G.state_dict(), H=H.state_dict(), T=T.state_dict()), out)
    print("saved", it)
