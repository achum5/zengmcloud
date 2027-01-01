"""A taught network written out for the game: python export.py NET.pt OUT.bin [FLAG...]

Needs the project's teaching files (small.py, f2.py) in the folder it is run
from. What comes out is what mover/net.ts reads: see README.md. The flags say
what it has learned besides: guards, reaches, handles, passes, asMen, leaps,
finishes, meets, feet. arms=FILE: told whose arms a man has, and those (what
threads/body-physics/arms/armbook.py writes: see mover/arms.ts).
"""

import json
import os
import struct
import sys

import numpy as np
import torch

sys.path.insert(0, os.getcwd())
from f2 import NX  # noqa: E402
from small import SNet  # noqa: E402

ACROSS = 16


def load(path):
    k = torch.load(path, weights_only=True)
    # (How many numbers a moment it is told: taught of other men, more of them.)
    told = k["net"]["inp.weight"].shape[1] // 2 - NX
    net = SNet(NX, told, k["D"], k["N"], h=k["D"] // 32, ff=k["FF"])
    net.load_state_dict(k["net"])
    return net.eval(), k


def numbers(t):
    return t.detach().numpy().astype(np.float32)


def panels(w):
    """(out, in) -> sixteen outs of every in, then the next sixteen."""
    outs, ins = w.shape
    z = np.zeros((-(-outs // ACROSS) * ACROSS, ins), np.float32)
    z[:outs] = w
    return np.concatenate(
        [z[a : a + ACROSS].T.reshape(-1) for a in range(0, len(z), ACROSS)]
    )


def pad(b):
    return np.concatenate([b, np.zeros(-len(b) % ACROSS, np.float32)])


def parts(net):
    """Every part in the order it is read, and if it goes a byte a number."""
    out = [(panels(numbers(net.inp.weight)), True)]
    out += [(pad(numbers(net.inp.bias) + numbers(net.look[k])), False) for k in (0, 1)]
    for b in net.blocks:
        ad = numbers(b.ad)
        rest = []
        for k in (0, 1):
            rest += [numbers(b.n1.w) * (1 + ad[k, 1]), ad[k, 0]]
            rest += [numbers(b.n2.w) * (1 + ad[k, 3]), ad[k, 2]]
        rest += [numbers(b.a.bias), numbers(b.b.bias)]
        out.append((np.concatenate(rest), False))
        out += [(panels(numbers(w.weight)), True) for w in (b.qkv, b.o, b.a, b.b)]
    out.append((np.concatenate([numbers(net.nf.w), pad(numbers(net.out.bias))]), False))
    out.append((panels(numbers(net.out.weight)), True))
    return out


def write(path, to, flags):
    net, k = load(path)
    head, body = [], b""
    for x, small in parts(net):
        if small:
            one = max(float(np.abs(x).max() / 127), 1e-9)
            head.append([len(x), one])
            body += np.round(x / one).astype(np.int8).tobytes()
        else:
            head.append([len(x), 0])
            body += x.astype("<f4").tobytes()
    told = {}
    for q in flags:
        if q.startswith("arms="):
            with open(q[5:], "rb") as f:
                n = struct.unpack("<I", f.read(4))[0]
                told["arms"] = json.loads(f.read(n))
                arms = f.read()
        else:
            told[q] = True
    h = json.dumps(
        dict(
            v=1,
            **told,
            D=k["D"],
            N=k["N"],
            FF=k["FF"],
            H=k["D"] // 32,
            TM=k["TM"],
            mu=[round(float(q), 6) for q in k["mu"]],
            sd=[round(float(q), 6) for q in k["sd"]],
            parts=head,
        )
    ).encode()
    h += b" " * (-len(h) % 4)
    if "arms" in told:
        body += arms
    with open(to, "wb") as f:
        f.write(struct.pack("<I", len(h)) + h + body)
    print("bytes", 4 + len(h) + len(body))


if __name__ == "__main__":
    write(sys.argv[1], sys.argv[2], sys.argv[3:])
