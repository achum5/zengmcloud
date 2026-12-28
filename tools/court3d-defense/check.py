# check.py NBA.npz PLAYED.npz.. : our possessions as played beside NBA ones, the same moments of
# each: how far off their men they stand, the way in, how they come out at a man who gets the
# ball, how hard they push off, how near they are at the shot
import sys
import numpy as np, torch
from learn import *

K = 14


def wayin(z, P, ts):
    o_ = []
    for k in ts:
        t = 6 + 2 * k
        n = len(P[0])
        I = torch.arange(n)
        u = z["u"][:, t].clamp(min=0)
        b = z["O"][I, t, u]
        v = RIM - b
        r = v.norm(dim=1).clamp(min=0.5)
        E = v / r[:, None]
        q = P[t] - b[:, None]
        gi = (q * E[:, None]).sum(2)
        ga = (E[:, None, 0] * q[..., 1] - E[:, None, 1] * q[..., 0]).abs()
        bl = ((gi > 0.5) & (gi < r[:, None] + 2) & (ga < 2.2 + 0.08 * gi)).any(1)
        dd = q.norm(dim=2)
        nr, j = dd.min(1)
        op = ~bl & ((nr > 5) | (gi[I, j] < -0.5))
        s2 = dd.sort(1).values
        ok = (k <= z["n"]) & (z["u"][:, t] >= 0)
        D = (P[t] - RIM).norm(dim=2)
        pp = (P[t][:, :, None] - P[t][:, None]).norm(dim=3) + torch.eye(5)[None] * 99
        o_.append(
            torch.stack(
                [
                    r,
                    op.float(),
                    s2[:, 0],
                    s2[:, 1],
                    D.min(1).values,
                    D.max(1).values,
                    (pp.amin((1, 2)) < 3).float(),
                    (D < 8).float().sum(1),
                ],
                1,
            )[ok]
        )
    return torch.cat(o_).numpy()


def say(nm, z, P):
    C = cells(z, P, range(5, K + 1, 2)).numpy()
    L = closes(z, P, K).numpy()
    w = (C[:, 0] % 3 == 2) & ((C[:, 0] // 3) % 3 == 2)
    m = (C[:, 0] % 3 == 2) & ((C[:, 0] // 3) % 3 == 1)
    W = wayin(z, P, range(5, K + 1, 2))
    print(
        "%-6s sag: wide, ball far off %.1f/%.1f/%.1f rim %.1f pace %.1f | mid %.1f rim %.1f | all %.1f"
        % (
            nm,
            *np.percentile(C[w, 1], (25, 50, 75)),
            np.median(C[w, 2]),
            C[w, 3].mean(),
            np.median(C[m, 1]),
            np.median(C[m, 2]),
            np.median(C[:, 1]),
        )
        + " | open way in "
        + " ".join(
            "%.1f" % (100 * W[(W[:, 0] >= a) & (W[:, 0] < b), 1].mean())
            for a, b in ((6, 15), (15, 22), (22, 30))
        )
        + " | on the ball %.1f second %.1f in close %.1f | deepest %.1f farthest %.1f | two within 3 ft %.1f%% | within 8 ft of the rim %.2f"
        % (
            np.median(W[:, 2]),
            np.median(W[:, 3]),
            np.median(W[W[:, 0] < 14, 3]),
            np.median(W[:, 4]),
            np.median(W[:, 5]),
            100 * W[:, 6].mean(),
            W[:, 7].mean(),
        )
    )
    for sh in (1, 0):
        print(
            "         %s" % ("shot" if sh else "not "),
            " | ".join(
                "%s: " % q
                + " ".join(
                    (
                        "%4.1f" % np.median(L[L[:, 0] == ph * 10 + b * 2 + sh, 1])
                        if (L[:, 0] == ph * 10 + b * 2 + sh).sum() > 15
                        else "  - "
                    )
                    for ph in range(5)
                )
                for b, q in enumerate(("<8", "8-11", "11-14", "14-18", "18+"))
            ),
        )


def pu(z, P):
    U = pushes(z, P, K).numpy()
    return (
        " | ".join(
            "%s: " % q
            + " ".join(
                "%2.0f" % (100 * (U[U[:, 0] == ph * 3 + w, 1] > 12).mean()) for ph in range(5)
            )
            for w, q in enumerate(("his man", "passer", "rest"))
        )
        + "  pace "
        + " | ".join(
            " ".join("%.1f" % U[U[:, 0] == ph * 3 + w, 2].mean() for ph in range(5))
            for w in range(3)
        )
    )


def di(z, P):
    U = dists(z, P, K).numpy()
    return " | ".join(
        "%s: " % q
        + " ".join(
            "%.0f/%.1f/%.0f" % tuple(np.percentile(U[U[:, 0] == ph * 2 + w, 1], (25, 50, 75)))
            for ph in range(6)
            if (U[:, 0] == ph * 2 + w).sum() > 10
        )
        for w, q in ((1, "shot"), (0, "not"))
    )


def shots(d):
    # at the last tenth he has it: nearest, second nearest; by how far out
    Z = d.Z
    i = torch.nonzero((Z["sh"] >= 0) & (Z["rel"] == 0))[:, 0]
    q = Z["O"][i, Z["sh"][i]]
    D = (Z["D"][i] - q[:, None]).norm(dim=2).sort(1).values.numpy()
    r = (q - RIM).norm(dim=1).numpy()
    dr = (Z["D"][i] - RIM).norm(dim=2).sort(1).values.numpy()
    on = (Z["O"][i] - RIM).norm(dim=2)
    on = (
        torch.where(torch.arange(5)[None] == Z["sh"][i][:, None], torch.nan, on)
        .nanquantile(1, dim=1)
        .numpy()
    )
    return " | ".join(
        "%s n %d %.1f/%.1f/%.1f second %.1f in8 %.2f farthest %.1f mate %.1f"
        % (
            nm,
            j.sum(),
            *np.percentile(D[j, 0], (25, 50, 75)),
            np.median(D[j, 1]),
            (dr[j] < 8).sum(1).mean(),
            np.median(dr[j, 4]),
            np.median(on[j]),
        )
        for nm, j in (
            ("<4 ft", r < 4),
            ("4-10", (r >= 4) & (r < 10)),
            ("10-22", (r >= 10) & (r < 22)),
            ("threes", r >= 22),
        )
    )


def pace(d):
    Z = d.Z
    i = torch.nonzero(d.long > 4)[:, 0]
    i = i[i % 7 == 0]
    same = Z["start"][i + 4] == Z["start"][i]
    i = i[same]
    v = (Z["D"][i + 2] - Z["D"][i]) * 5
    w = (Z["D"][i + 4] - Z["D"][i + 2]) * 5
    a = ((w - v) * 5).norm(dim=2)
    s = v.norm(dim=2)
    vo = ((Z["O"][i + 2] - Z["O"][i]) * 5).norm(dim=2)
    return "defenders pace %.2f, pushes over 8 %.1f%%, hard stops %.2f%% | offense pace %.2f" % (
        s.mean(),
        100 * (a > 8).float().mean(),
        100 * ((s > 9) & (w.norm(dim=2) < 4)).float().mean(),
        vo.mean(),
    )


for f in sys.argv[1:]:
    d = Data(f)
    torch.manual_seed(1)
    i = torch.nonzero(d.long >= 9)[:, 0]
    i = i[torch.randperm(len(i))[:16000]]
    z = d.win(i, K)
    R = [z["D"][:, q] for q in range(35)]
    say(os.path.basename(f)[:6], z, R)
    print("   pushes over 12 ft/s2, each .4 s from .6 before it leaves:", pu(z, R))
    print("   off him, each .4 s from 1 s before:", di(z, R))
    print("   at the shot:", shots(d))
    print("   ", pace(d), flush=True)
