"""WHICH WAY A MAN FACES AS HE GOES, taught on the NFL's own player tracking, and
written out as field3d/nflFacing.data.ts for the new 3D (see nflFacing.ts).

    python facing/teach.py NFL_DIR [OUT.ts]

NFL_DIR as for nflCompare.py. Needs pandas, pyarrow and torch; about a
minute. The last 300 plays are kept back: how far off the way real men faced it
is there is printed, beside facing the way he goes.

What it is told of him ten times a second (FEATURES numbers, in this order, all
in the field's frame, the offense going up it - nflFacing.ts makes the same):
where he was and will be at SEEN, how he goes, the ball, where he is, how the
play stands, the nearest man of the other side, his position.
"""

import base64
import os
import sys

import numpy as np
import torch
from torch import nn

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
from nflCompare import GROUPS, nfl_plays  # noqa: E402

SEEN = (-10, -6, -3, 3, 6, 10, 15)
HIDDEN = 32
KEPT_BACK = 300
STEPS = 6000
BATCH = 4096
FEATURES = 2 * len(SEEN) + 2 + 1 + 2 + 2 + 1 + 2 + 2 + 6 + 2 + 2 + len(GROUPS)
MOVING = 4  # ft/s


def features(p):
    """men x frames x FEATURES; how each of them goes, and how fast"""
    xy = p.xy
    men, n, _ = xy.shape
    t = np.arange(n)
    out = [(xy[:, np.clip(t + k, 0, n - 1)] - xy) / 10 for k in SEEN]
    v = np.gradient(xy, axis=1) * 10
    fast = np.linalg.norm(v, axis=2, keepdims=True)
    out += [v / 15, fast / 15, v / np.maximum(fast, 2)]
    to_ball = p.ball[None] - xy
    far = np.linalg.norm(to_ball, axis=2, keepdims=True)
    out += [to_ball / np.maximum(far, 2), np.minimum(far, 60) / 30]
    ball_v = np.gradient(p.ball, axis=0) * 10
    out.append(np.repeat(ball_v[None] / 30, men, 0))
    out.append(np.stack([np.clip(xy[..., 0] / 30, -2, 2), xy[..., 1] / 60], 2))
    throw = 10**6 if p.throw is None else p.throw
    comes = 10**6 if p.arrive is None else p.arrive
    is_pass = p.kind == "pass"
    stands = [
        (t < throw) & is_pass,
        (t >= throw) & (t < comes),
        (t >= comes) & is_pass,
        np.full(n, p.kind == "run"),
        np.minimum(t, 40) / 20,
        np.minimum(np.maximum(throw - t, 0), 20) / 10 * is_pass,
    ]
    out.append(np.repeat(np.stack(stands, 1).astype(float)[None], men, 0))
    apart = np.linalg.norm(xy[:, None] - xy[None], axis=3)
    apart[p.off[:, None] == p.off[None]] = 1e9
    near = apart.argmin(1)
    out += [np.clip((xy[near, t[None]] - xy) / 10, -3, 3), v[near, t[None]] / 15]
    who = np.zeros((men, n, len(GROUPS)))
    who[np.arange(men), :, [GROUPS.index(g) for g in p.group]] = 1
    out.append(who)
    return np.concatenate(out, 2).astype(np.float32), v, fast[..., 0]


def across():
    """1, or -1 for a number that turns over with the field's two sides"""
    m = []
    for wide, pairs in (
        (0, len(SEEN) + 1), (1, 2), (1, 2), (6, 2), (len(GROUPS), 0),
    ):
        m += [1] * wide + [1, -1] * pairs
    return np.array(m, np.float32)


def off(a, b):
    return np.degrees(np.abs((a - b + np.pi) % (2 * np.pi) - np.pi))


def loss(out, faced):
    """how unlikely the way he faced is, `out` a way and how sure of it"""
    size = out.norm(dim=-1).clamp(min=1e-3)
    sure = size.clamp(max=60)
    along = (out * (sure / size)[:, None] * faced).sum(-1)
    return -(along - torch.special.i0e(sure).log() - sure).mean()


def main():
    folder = sys.argv[1]
    here = os.path.dirname(os.path.abspath(__file__))
    file = sys.argv[2] if len(sys.argv) > 2 else os.path.join(
        here, "../../../src/ui/views/LiveGame/field3d/nflFacing.data.ts"
    )
    plays = list(nfl_plays(folder))
    X, Y, S, back = [], [], [], []
    for n, p in enumerate(plays):
        x, v, fast = features(p)
        X.append(x.reshape(-1, FEATURES))
        Y.append(np.stack([np.cos(p.face), np.sin(p.face)], 2).reshape(-1, 2))
        S.append(np.stack([fast, np.arctan2(v[..., 1], v[..., 0])], 2).reshape(-1, 2))
        back.append(np.full(len(X[-1]), n >= len(plays) - KEPT_BACK))
    X, Y, S, back = (np.concatenate(a) for a in (X, Y, S, back))
    Y = Y.astype(np.float32)
    print(len(plays), "plays", len(X), "moments of a man")

    torch.manual_seed(0)
    net = nn.Sequential(
        nn.Linear(FEATURES, HIDDEN), nn.Hardswish(),
        nn.Linear(HIDDEN, HIDDEN), nn.Hardswish(), nn.Linear(HIDDEN, 2),
    )
    opt = torch.optim.AdamW(net.parameters(), 3e-3, weight_decay=1e-3)
    x_all, y_all = torch.from_numpy(X[~back]), torch.from_numpy(Y[~back])
    flip, flip_y = torch.from_numpy(across()), torch.tensor([1.0, -1.0])
    for it in range(STEPS):
        for g in opt.param_groups:
            g["lr"] = 3e-3 * (0.5 * (1 + np.cos(np.pi * it / STEPS)) + 0.01)
        i = torch.randint(0, len(x_all), (BATCH,))
        x, y = x_all[i], y_all[i]
        if it % 2:
            x, y = x * flip, y * flip_y
        wrong = loss(net(x), y)
        opt.zero_grad()
        wrong.backward()
        opt.step()

    # Written out a byte a number, and tried as written.
    out = bytearray()
    a = X[back]
    layers = [net[0], net[2], net[4]]
    for k, layer in enumerate(layers):
        W, B = layer.weight.detach().numpy(), layer.bias.detach().numpy()
        scale = np.abs(W).max(1) / 127
        q = np.round(W / scale[:, None]).astype(np.int8)
        out += scale.astype("<f4").tobytes() + B.astype("<f4").tobytes() + q.tobytes()
        a = a @ (q * scale[:, None]).T + B
        if k < len(layers) - 1:
            a = a * np.clip(a / 6 + 0.5, 0, 1)
    faced = np.arctan2(Y[back][:, 1], Y[back][:, 0])
    moves = S[back][:, 0] > MOVING
    for name, way in (
        ("taught", np.arctan2(a[:, 1], a[:, 0])), ("the way he goes", S[back][:, 1]),
    ):
        print(name, "off by, median and p90:", np.percentile(off(way, faced)[moves], [50, 90]).round(1))
    text = base64.b64encode(bytes(out)).decode()
    lines = [text[i : i + 76] for i in range(0, len(text), 76)]
    with open(file, "w") as f:
        f.write(
            "// Made by tools/field3d-tape/facing/teach.py: see nflFacing.ts. Each layer in\n"
            "// turn: a scale a row and what is added to it (four bytes a number), then the\n"
            "// row, a byte a number.\nexport const FACING_NET =\n"
            + " +\n".join(f'\t"{x}"' for x in lines) + ";\n"
        )


if __name__ == "__main__":
    main()
