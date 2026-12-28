# Usage: learn.py ROWS.npy SECS HIDDEN NET.pt
# Learns which way an NBA man without the ball faces, for facing.ts (README.md).
import sys
import time

import numpy as np
import torch
from torch.nn.functional import logsigmoid

torch.set_num_threads(2)
RIM = 41.75
FAST = 30  # ft/s: quicker than that he was read wrong
MIRRORED = [2, 5, 9, 12]  # what turns round in a mirror
SPOILT = 0.03  # of the readings: a man taken back to front, say


def wrap(a):
    return (a + np.pi) % (2 * np.pi) - np.pi


def sees(a):
    """What he sees, as facing.ts (seesInto) has it, and which way his hips are."""
    at = a[:, 2:4]
    to_rim = np.c_[a[:, 13], 0 * a[:, 13]] - at
    far = np.hypot(*to_rim.T)
    ahead = np.arctan2(to_rim[:, 1], to_rim[:, 0])
    c, s = np.cos(ahead), np.sin(ahead)

    def turned(v):
        return np.c_[v[:, 0] * c + v[:, 1] * s, v[:, 1] * c - v[:, 0] * s]

    def way(to, most, per):
        q = turned(to)
        d = np.hypot(*q.T)
        return np.c_[q / np.maximum(d, 3)[:, None], np.minimum(d, most) / per]

    his = a[:, 8:10] - at
    has = np.isfinite(his[:, 0])
    man = way(np.where(has[:, None], his, 0), 25, 10) * has[:, None]
    going = turned(a[:, 4:6]) / 10
    goes = np.where(np.isfinite(a[:, 14:16]), a[:, 14:16], a[:, 4:6])
    whose = a[:, 10].astype(int)
    since = np.clip(a[:, 11], 0, 3) / 2 * (whose >= 2)
    x = np.c_[
        np.minimum(far, 40) / 20,
        way(a[:, 6:8] - at, 40, 20),
        man,
        has,
        going,
        np.hypot(*going.T),
        turned(goes) / 10,
        a[:, 0],
        np.eye(4)[whose],
        since,
    ]
    return x.astype(np.float32), wrap(a[:, 12] - ahead).astype(np.float32)


def bend(x):
    """As good as tanh, and the same few sums on a phone."""
    x = x.clamp(-3, 3)
    return x * (27 + x * x) / (27 + 9 * x * x)


class Faces(torch.nn.Module):
    def __init__(self, inputs, hidden):
        super().__init__()
        self.a = torch.nn.Linear(inputs, hidden)
        self.b = torch.nn.Linear(hidden, hidden)
        self.c = torch.nn.Linear(hidden, 5)
        torch.nn.init.zeros_(self.c.weight)
        torch.nn.init.zeros_(self.c.bias)

    def raw(self, x):
        return self.c(bend(self.b(bend(self.a(x)))))

    def forward(self, x):
        other = x.clone()
        other[:, MIRRORED] *= -1
        p = (self.raw(x) + self.raw(other) * torch.tensor([1.0, -1, 1, -1, 1])) / 2
        going = x[:, 8:10]
        going = going / (going.norm(dim=1, keepdim=True) + 0.15)
        return p[:, 0:2] + 3 * x[:, 1:3], p[:, 2:4] + 3 * going, p[:, 4]


def von_mises(p, y):
    r = torch.sqrt((p**2).sum(1) + 1e-3)
    k = r.clamp(max=40)
    toward = (p[:, 0] * y.cos() + p[:, 1] * y.sin()) / r
    return k * toward - k - torch.log(torch.special.i0e(k)) - np.log(2 * np.pi)


def unlikely(told, y):
    ball, way, watch = told
    two = torch.stack(
        [
            logsigmoid(watch) + von_mises(ball, y),
            logsigmoid(-watch) + von_mises(way, y),
        ],
        1,
    )
    return -torch.log(
        SPOILT / (2 * np.pi) + (1 - SPOILT) * torch.exp(torch.logsumexp(two, 1))
    )


rows, secs, hidden, out = np.load(sys.argv[1]), *map(int, sys.argv[2:4]), sys.argv[4]
rows = rows[(rows[:, 1] == 0) & (np.hypot(rows[:, 4], rows[:, 5]) < FAST)]
x, y = map(torch.tensor, sees(rows))
# Every fifth stretch of play kept out of it.
plays = np.unique(rows[:, 16])
np.random.RandomState(1).shuffle(plays)
kept = np.isin(rows[:, 16], plays[::5])
taught = torch.tensor(np.flatnonzero(~kept))

torch.manual_seed(0)
net = Faces(x.shape[1], hidden)
opt = torch.optim.AdamW(net.parameters(), 4e-3, weight_decay=0.5)
start = time.time()
while (done := (time.time() - start) / secs) < 1:
    for group in opt.param_groups:
        group["lr"] = 4e-3 * (0.5 + 0.5 * np.cos(np.pi * done)) + 3e-5
    j = taught[torch.randint(len(taught), (1024,))]
    loss = unlikely(net(x[j] + torch.randn(len(j), x.shape[1]) * 0.02), y[j]).mean()
    opt.zero_grad()
    loss.backward()
    opt.step()
with torch.no_grad():
    off = unlikely(net(x), y).numpy()
print(
    f"{len(rows)} rows, how unlikely each: taught {off[~kept].mean():.3f},",
    f"kept out {off[kept].mean():.3f}",
)
torch.save(net.state_dict(), out)
