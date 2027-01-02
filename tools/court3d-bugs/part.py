# A recorded part (record.ts) as arrays, and what every detector asks of it.
import json
import os

import numpy as np

HZ = 60.0
DT = 1 / HZ
HOOPS = np.array([[5.25, 25.0], [88.75, 25.0]])
RIM_Z = 10.0
BALL_R = 0.39
GRAVITY = 32.17


def runs(mask):
    """[start, end) of each stretch where mask holds."""
    m = np.concatenate([[False], np.asarray(mask, bool), [False]]).astype(np.int8)
    d = np.diff(m)
    return list(zip(np.nonzero(d == 1)[0].tolist(), np.nonzero(d == -1)[0].tolist()))


def joined(rr, gap):
    """Stretches nearer each other than `gap` frames as one."""
    out = []
    for a, b in rr:
        if out and a - out[-1][1] < gap:
            out[-1] = (out[-1][0], b)
        else:
            out.append((a, b))
    return out


def seg_seg(p1, q1, p2, q2):
    """How near two line pieces come, along the last axis."""
    d1, d2, r = q1 - p1, q2 - p2, p1 - p2
    a = (d1 * d1).sum(-1) + 1e-12
    e = (d2 * d2).sum(-1) + 1e-12
    f = (d2 * r).sum(-1)
    c = (d1 * r).sum(-1)
    b = (d1 * d2).sum(-1)
    den = a * e - b * b
    s = np.where(den > 1e-9, np.clip((b * f - c * e) / np.where(den > 1e-9, den, 1), 0, 1), 0)
    t = np.clip((b * s + f) / e, 0, 1)
    s = np.clip((t * b - c) / a, 0, 1)
    return np.linalg.norm(p1 + d1 * s[..., None] - p2 - d2 * t[..., None], axis=-1)


class Part:
    def __init__(self, prefix):
        M = self.M = json.load(open(prefix + ".json"))
        raw = np.fromfile(prefix + ".f32", np.float32)
        nh, nm, nj = len(M["head"]), len(M["man"]), len(M["joints"])
        n = self.n = M["n"]
        H = raw[: n * nh].reshape(n, nh)
        R = raw[n * nh :].reshape(-1, nm)
        h = {k: H[:, i].astype(float) for i, k in enumerate(M["head"])}
        self.name = f"{M['game']}".replace("real_", "")
        self.key = os.path.basename(prefix)
        self.part = M["part"]
        # (Seconds; the lines', the ball's and the acts' times are turned into
        # the same.)
        self.t = h["t"] / 1000
        self.t0 = M["from"]
        self.run = h["run"].astype(int)
        self.fast = h["fast"]
        self.clock = h["clock"]
        self.shot_clock = h["shotClock"]
        self.ball = np.stack([h["bx"], h["by"], h["bz"]], 1)
        self.piece = h["piece"].astype(int)
        self.rim0 = h["rim0"]
        # (Not in recordings from before they were kept.)
        self.uv = np.stack([h["u"], h["v"]], 1) if "u" in h else None
        self.phone_uv = np.stack([h["phoneU"], h["phoneV"]], 1) if "phoneU" in h else None
        self.wide = h.get("wide")
        self.refs = np.stack([np.stack([h[f"r{k}x"], h[f"r{k}y"]], 1) for k in range(3)], 1) if "r0x" in h else None
        # Every man of either team who is on at some point of it, a column each.
        self.pids = np.unique(R[:, 1].astype(int))
        col = {p: i for i, p in enumerate(self.pids.tolist())}
        P = len(self.pids)
        fi = R[:, 0].astype(int)
        ci = np.array([col[p] for p in R[:, 1].astype(int).tolist()], int)
        self.info = {p["pid"]: p for p in M["players"]}
        # Everybody off the floor, a row a man a sample (record.ts OFF).
        self.off = None
        if "off" in M and os.path.exists(prefix + ".off"):
            cols = len(M["off"]["cols"])
            o = np.fromfile(prefix + ".off", "<f4").reshape(-1, cols + 3 * len(M["off"]["joints"]))
            self.off = dict(
                every=M["off"]["every"],
                j={k: i for i, k in enumerate(M["off"]["joints"])},
                J=o[:, cols:].reshape(len(o), -1, 3),
                kind=np.array(M["off"]["kinds"])[o[:, 2].astype(int)],
                **{k: o[:, i] if k in ("x", "y", "z", "yaw") else o[:, i].astype(int) for i, k in enumerate(M["off"]["cols"]) if k != "kind"},
            )
        self.team = np.array([self.info[p]["team"] for p in self.pids.tolist()])
        self.head_r = np.array([self.info[p]["headR"] for p in self.pids.tolist()])
        # (How high his ankle's joint and his toes' are with his foot flat on the
        # floor: on the body before 2027-01-02, whose recordings do not say, .215 and
        # .152 ft.)
        up = lambda k, old: np.array([self.info[p].get(k, old) for p in self.pids.tolist()])
        self.ankle_up, self.toe_up = up("ankleH", 0.215), up("ankleR", 0.152)
        self.on = np.zeros((n, P), bool)
        self.on[fi, ci] = True

        def grid(c, fill=np.nan, dtype=np.float32):
            g = np.full((n, P), fill, dtype)
            g[fi, ci] = R[:, c]
            return g

        mc = {k: i for i, k in enumerate(M["man"])}
        self.anim = grid(mc["anim"], -1, np.int32)
        self.learned = grid(mc["learned"])
        self.root = np.stack([grid(mc[k]) for k in "xyz"], -1)
        self.yaw = grid(mc["yaw"])
        self.holding = grid(mc["holding"], 0) > 0.5
        self.down = np.stack([grid(mc["downL"], -1), grid(mc["downR"], -1)], -1)
        self.man_uv = np.stack([grid(mc["u"]), grid(mc["v"])], -1) if "u" in mc else None
        self.phone_man_uv = np.stack([grid(mc["phoneU"]), grid(mc["phoneV"])], -1) if "phoneU" in mc else None
        # (Where the game sends him: what learned movement adds taken off.)
        self.sent = self.root[:, :, :2] - np.stack([grid(mc["offX"]), grid(mc["offY"])], -1) if "offX" in mc else None
        J = np.full((n, P, nj, 3), np.nan, np.float32)
        J[fi, ci] = R[:, nm - nj * 3 :].reshape(-1, nj, 3)
        self.J = J
        self.j = {k: i for i, k in enumerate(M["joints"])}
        self.anims = M["anims"] + [""]
        holder = h["holder"].astype(int)
        self.holder = np.array([col.get(p, -1) for p in holder.tolist()])
        # (Frames gone on from the one before: no cut, nothing left out.)
        self.cont = np.zeros(n, bool)
        self.cont[1:] = self.run[1:] == self.run[:-1]
        self.xy = J[:, :, self.j["pelvis"], :2]
        self.ms = lambda t: -1e6 if t is None else (t - self.t0) / 1000
        self.col = col
        # How far each is from the ball, across the floor.
        self.to_ball = np.linalg.norm(self.xy - self.ball[:, None, :2], axis=-1)
        # Is the ball in play: the clock runs.
        c = self.clock
        d = np.zeros(n)
        k = 6
        if n > 2 * k:
            d[k:-k] = c[: -2 * k] - c[2 * k :]
        # (Creeping counts: a clock that stands is stopped.)
        self.live = d > 0.012
        # Feet off the floor: how far up the lower of the two is.
        a, t = self.J[:, :, [self.j["ankleL"], self.j["ankleR"]], 2], self.J[:, :, [self.j["toeL"], self.j["toeR"]], 2]
        self.foot_z = np.minimum(a - self.ankle_up[None, :, None] - 0.055, t - self.toe_up[None, :, None] + 0.102)
        self.low = self.foot_z.min(-1)
        self.tip_hands = self.J[:, :, [self.j["handL"], self.j["handR"]]]
        self.hand_ball = np.linalg.norm(self.tip_hands - self.ball[:, None, None], axis=-1).min(-1)
        # The ball's pieces, in seconds of the part.
        self.pieces = [
            {**s, "t0": self.ms(s["t0"]), "t1": None if s.get("t1") is None else self.ms(s["t1"])} for s in M["ball"]
        ]
        ps = self.pieces
        for a_, b_ in zip(ps, ps[1:]):
            a_["next"] = b_["t0"]
        ps and ps[-1].setdefault("next", 1e9)
        self.beats = [{**b, "at": self.ms(b["at"]), "pre": self.ms(b["pre"]), "end": self.ms(b["end"])} for b in M["beats"]]
        self.fx = [{**x, "t": self.ms(x["t"])} for x in M["fx"]]
        self.acts = {p: [(a[0], a[1], self.ms(a[2]), self.ms(a[3]), a[4]) for a in aa] for p, aa in M["acts"]}
        self.shots = self._shots()
        # Game clock looked at, seconds - what a rate a game is over.
        dc = -np.diff(c)
        self.played = float(dc[(dc > 0) & (dc < 0.5) & self.cont[1:]].sum())

    def rim_of(self, team, f):
        """The rim a team goes at, at a frame."""
        x = self.rim0[f] if team == 0 else 94 - self.rim0[f]
        return np.array([x, 25.0])

    def f(self, t):
        """The frame at a time (the nearest recorded)."""
        i = int(np.searchsorted(self.t, t))
        if i > 0 and (i >= self.n or abs(self.t[i - 1] - t) < abs(self.t[i] - t)):
            i -= 1
        return i

    def here(self, t, slack=0.1):
        """That time was recorded."""
        return 0 <= t and abs(self.t[self.f(t)] - t) < slack

    def _shots(self):
        """Each shot: who, when it left his hand, when it got to the rim, when
        and whose it was next, and how it came out."""
        out = []
        ps = self.pieces
        for i, s in enumerate(ps):
            if s["k"] != "fly" or not isinstance(s.get("from"), int) or isinstance(s.get("to"), int) or s.get("dead"):
                continue
            to = s.get("to")
            if to is None or to[2] < 7 or np.abs(HOOPS - to[:2]).sum(1).min() > 12:
                continue
            at_rim = s["t1"]
            got, who = None, None
            for q in ps[i + 1 :]:
                if q["k"] == "hold":
                    got, who = q["t0"], q["pid"]
                    break
            kind = "?"
            line = None
            for b in self.beats:
                if b["at"] > s["t0"] - 0.3 and not b["type"].startswith("fga"):
                    kind, line = b["type"], b
                    break
            ft = kind in ("ft", "missFt")
            made = kind == "tp" or kind == "ft" or (kind.startswith("fg") and not kind.startswith("fga"))
            out.append(dict(pid=s["from"], t=s["t0"], rim=at_rim, got=got, who=who, made=made, ft=ft, line=kind, blocked=kind.startswith("blk")))
        return out

    def act(self, c, f):
        return self.anims[self.anim[f, c]]

    def runs_of(self, c, least=2):
        """Each stretch a man is there straight through, frames."""
        return [
            (a, b)
            for a, b in self._split(self.on[:, c])
            if b - a >= least
        ]

    def _split(self, mask):
        out = []
        for a, b in runs(mask):
            cuts = [a] + [int(i) for i in np.nonzero(~self.cont[a + 1 : b])[0] + a + 1] + [b]
            out += list(zip(cuts, cuts[1:]))
        return out
