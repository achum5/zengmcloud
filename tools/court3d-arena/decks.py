# A REAL BUILDING, DECK BY DECK, for bowl.py: what an arena is when one
# section all the way round can't say it - its sides' lower rows on the floor
# and its ends' on a wall over it, suites along the sides only, a lounge at
# one end, ways in and wheelchair rows cut into the decks where its plan has
# them. An arena's DECKS (arenas.py) lists its parts, each where it is on the
# plan; bowl.py builds them here in place of its own bowl, suites and upper
# deck, on the same path round the floor, with the same materials, and the
# rest (seats, roof, lights, bake, the game's file) is as every arena's.
#
# WHERE THINGS ARE. How far out: D, feet past the sideline (the path is
# bowl.py's: at the ends the same rows are END_BACK - SIDE_BACK further
# out). Round the building: a station, (kind, value) -
#     ("S", 35)   along a side, 35 ft from its middle
#     ("C", 60)   round a corner, 60 degrees from the end's way to the side's
#     ("E", 17)   along an end, 17 ft from its middle
# - each in every quarter of the building ("fl", "fr", "nl", "nr": far or
# near, left or right), as arenas are alike in all four; `only` names the
# quarters something is in when it isn't.
# A SPAN: ("side", st) both sides, from st at their left to st at their
# right; ("end", st) the ends alike; ("ring",) all round; a third entry the
# one it is ("far", "near", "left", "right"). ("corner", a, b) from one
# station to another in every quarter (or the quarters after them); ("at",
# st, ft) so many feet each side of a station; ("from", quarter, st,
# quarter, st) from the one on along the path to the other.
#
# THE PARTS
#   decks: rows of seats. span; front (D), rows, rd (depth), z0 (the first
#     row's tread), rise (first, more each); edge [(D, st), ...] where its
#     ends are at each distance out (its span's own st left out); aisles
#     [st, or [(D, st), ...] for one that isn't square to the rows]; kind
#     (the seats'; kinds [(span, first row, last, kind)] some of them
#     another), seatW (ft); gaps [(span)] no rows there;
#     short [(span, rows)] fewer rows there; wall (its front's and ends'
#     material, foot: their bottom, lip: how far over the first row; jut:
#     (material, lip) where a row further back runs on past the ones in front
#     of it; ends [(from D, material, how far over the row)]);
#     ways [ways in]; pens [wheelchair rows].
#   ways: a way in cut into a deck: at (st), w, rows (from, to), side: which
#     of its walls is in the deck's accent (+1 the far one along the path, -1
#     the near one, 0 both), stairs: (-1, 1) which sides have steps up beside
#     it.
#   pens: a row for wheelchairs between two ways: from, to (st), rows, wall.
#   strips: a section laid along a span: mat, pts [(D, z), ...]; period: a
#     ribbon board.
#   rooms: a run of open boxes: span, D (front, back), z (floor, ceiling),
#     every (ft), rows (of seats in front), mats.
#   posts: upright pieces at stations: at, D, z, half (along, out), mat.
#   blocks: seats on the floor: at (x, y) the middle of the front row's
#     front, face (degrees: 0 toward +x, 90 toward +y), w, rows, pitch, z0,
#     rise, aisles (from the middle), aisleW, panel (a low front before each
#     row, or the first panelRows), kind (None: no seats, only the steps).
#   walls: a wall across the rows at a station: at, pts [(D, z), ...], mat.
#   slants: an upright from one (st, D) to another: from, to, z, mat.
#   boxes: x, y, z (from, to), mat.
import math

QUARTERS = ("fl", "fr", "nl", "nr")


def build(k, spec):
    """Build spec's parts with bowl.py's own tools (k: its names). What it
    gives back is for the rest of bowl.py: the seats, the lamps."""
    P, L, band, acc, side_poly = k["P"], k["L"], k["band"], k["acc"], k["side_poly"]
    face, box, pipe, feet_to_u = k["face"], k["box"], k["pipe"], k["feet_to_u"]
    corner_us, SEG_U, cut = k["corner_us"], k["SEG_U"], k["cut"]
    CORNERS = k["CORNERS"]
    SB = k["Y0"] * -1.0
    AW = spec.get("aisleW", 3.6)
    seats, exits, lamps, portal_lamps = [], [], [], []
    d_ = lambda D: D - SB

    # ---- Stations ----
    # The way the path goes: the far side left to right, the right end far to
    # near, the near side right to left, the left end near to far.
    CI = {"fr": 0, "nr": 1, "nl": 2, "fl": 3}

    def at(q, st):
        kind, v = st[0], float(st[1])
        left = q[1] == "l"
        far = q[0] == "f"
        if kind == "S":
            x = k["COURT_W"] / 2 + (-v if left else v)
            return k["u_of_x_far"](x) if far else k["u_of_x_near"](x)
        if kind == "E":
            y = 25.0 + (-v if far else v)
            return k["u_of_y_left"](y) if left else k["u_of_y_right"](y)
        c0, cl = CORNERS[CI[q]]
        # (Going into the corner off a side at fr and nl, off an end at the
        # others.)
        f = (90.0 - v) / 90.0 if q in ("fr", "nl") else v / 90.0
        return c0 + cl * f

    def between(ua, ub):
        # From ua on along the path to ub.
        while ub < ua:
            ub += L
        while ub - ua > L:
            ub -= L
        return ua, ub

    SIDES = {"far": ("fl", "fr"), "right": ("fr", "nr"), "near": ("nr", "nl"), "left": ("nl", "fl")}

    def corner_spans(span):
        out = []
        for q in span[3:] or QUARTERS:
            a, b = at(q, span[1]), at(q, span[2])
            if ((b - a) % L) > L / 2:
                a, b = b, a
            out.append(between(a, b))
        return out

    def regions(span):
        if span[0] == "ring":
            return ["ring"]
        if span[0] == "corner":
            return list(span[3:] or QUARTERS)
        if len(span) > 2:
            return [span[2]]
        return ["far", "near"] if span[0] == "side" else ["left", "right"]

    def spans(span, st=None):
        if span[0] == "corner":
            return corner_spans(span)
        if span[0] == "from":
            return [between(at(span[1], span[2]), at(span[3], span[4]))]
        if span[0] == "at":
            us = sorted({round(at(q, span[1]) % L, 3) for q in span[3:] or QUARTERS})
            return [(u - feet_to_u(u, d_(60.0), span[2]), u + feet_to_u(u, d_(60.0), span[2])) for u in us]
        out = []
        for r in regions(span):
            if r == "ring":
                out.append((0.0, L))
            else:
                a, b = SIDES[r]
                out.append(between(at(a, st or span[1]), at(b, st or span[1])))
        return out

    BENDS = sorted({c + j * L for c in list(corner_us()) + list(SEG_U) for j in (-1, 0, 1, 2)})

    def us_of(ua, ub, step=9.0):
        pts = {ua, ub} | {c for c in BENDS if ua + 1e-6 < c < ub - 1e-6}
        pts = sorted(pts)
        out = []
        for a, b in zip(pts, pts[1:]):
            n = max(1, int(math.ceil((b - a) / step)))
            out += [a + (b - a) * j / n for j in range(n)]
        return out + [pts[-1]]

    def wrap(holes):
        return [(c + j * L, hw) for c, hw in holes for j in (-2, -1, 0, 1, 2)]

    def runs(ua, ub, holes, step=9.0):
        return cut(us_of(ua, ub, step), wrap(holes)) if ub - ua > 1e-6 else []

    def near(u, c):
        return abs(((u - c + L / 2) % L) - L / 2)

    def line(D, pts):
        # A value (in u) at D along [(D, u), ...]; kept past its ends.
        if D <= pts[0][0]:
            return pts[0][1]
        for (a, ua), (b, ub) in zip(pts, pts[1:]):
            if D <= b:
                return ua + (ub - ua) * (D - a) / max(1e-9, b - a)
        return pts[-1][1]

    def quads(part, region):
        # The quarters a part of a deck is in, there.
        qs = QUARTERS if region == "ring" else SIDES.get(region, (region,))
        return [q for q in qs if q in part.get("only", QUARTERS)]

    # ---- Rows of seats ----
    SW = k["SEAT_W"]

    def seat_run(ua, ub, d, z, holes, kind, width=SW):
        # Seats along [ua, ub] as far out as d, but for the holes: each run
        # between them filled evenly from its own two ends.
        for run in runs(ua, ub, holes, 2.0):
            pts = [P(u, d, 0) for u in run]
            s = [0.0]
            for p, q in zip(pts, pts[1:]):
                s.append(s[-1] + math.hypot(q[0] - p[0], q[1] - p[1]))
            n = int((s[-1] - 0.3) / width)
            j = 0
            for i in range(n):
                t = s[-1] / 2 + (i - (n - 1) / 2) * width
                while j < len(s) - 2 and s[j + 1] < t:
                    j += 1
                f = (t - s[j]) / max(1e-9, s[j + 1] - s[j])
                u = run[j] + (run[j + 1] - run[j]) * f
                (_, _), (nx, ny), _ = k["base"](u)
                x, y, _ = P(u, d, 0)
                seats.append((x, y, z + 1.45, -nx, -ny, kind))

    def deck(dk):
        front, rows, rd = dk["front"], dk["rows"], dk["rd"]
        D = [front + r * rd for r in range(rows + 1)]
        Z = [dk["z0"]]
        for r in range(1, rows):
            Z.append(Z[-1] + dk["rise"][0] + dk["rise"][1] * (r - 1))
        Z.append(Z[-1] + dk["rise"][0])
        dk["D"], dk["Z"] = D, Z
        kind = dk.get("kind", "lower")
        tread, riser, step = dk.get("mats", ("tread", "riser", "concreteL"))
        wall = dk.get("wall", "riser")
        foot, lip = dk.get("foot", 0.0), dk.get("lip", 0.0)
        accent = dk.get("accent", "gold")
        edge = (dk.get("edge") or [(front, dk["span"][1])]) if dk["span"][0] in ("side", "end") else None
        for region, (s0, s1) in zip(regions(dk["span"]), spans(dk["span"])):
            if edge:
                qa, qb = SIDES[region]
                ea, eb = [], []
                for De, st in edge:
                    a, b = between(at(qa, st), at(qb, st))
                    # (Each on the same turn of the path as the span.)
                    j = round((s0 - a) / L)
                    ea.append((De, a + j * L))
                    eb.append((De, b + j * L))
            ends = lambda Dm: (line(Dm, ea), line(Dm, eb)) if edge else (s0, s1)
            always = []  # gaps through every row
            for g in dk.get("gaps", ()):
                always += [((a + b) / 2, (b - a) / 2) for a, b in spans(g)]
            shorts = []  # (u, half, rows)
            for g, n in dk.get("short", ()):
                shorts += [((a + b) / 2, (b - a) / 2, n) for a, b in spans(g)]
            # The ways in: (u of its middle, half its width in u, the way).
            ways = []
            for w in dk.get("ways", ()):
                for st in w["at"]:
                    for q in dict.fromkeys(quads(w, region)):
                        u = at(q, st)
                        r0, r1 = w["rows"]
                        ways.append((u, feet_to_u(u, d_((D[r0] + D[r1]) / 2), w["w"] / 2), w, q))
            # (One at a side's or an end's middle is in two quarters.)
            uniq = []
            for w in ways:
                if not any(near(w[0], v[0]) < 0.5 for v in uniq) and not any(near(w[0], c) < h for c, h in always):
                    if not edge or any(s0 - 1 <= w[0] + j * L <= s1 + 1 for j in (-1, 0, 1)):
                        uniq.append(w)
            ways = uniq
            pens = []
            for p in dk.get("pens", ()):
                for q in quads(p, region):
                    a, b = at(q, p["from"]), at(q, p["to"])
                    if near(b, a + 1e-3) and ((b - a) % L) > L / 2:
                        a, b = b, a
                    a, b = between(a, b)
                    if any(near((a + b) / 2, c) < h for c, h in always):
                        continue
                    pens.append(((a + b) / 2, (b - a) / 2, p))

            def holes(r, solid=True):
                h = list(always)
                h += [(c, hw) for c, hw, n in shorts if r >= n]
                h += [(u, hu) for u, hu, w, _ in ways if w["rows"][0] <= r < w["rows"][1]]
                h += [(u, hu) for u, hu, p in pens if p["rows"][0] <= r < p["rows"][1]]
                return h

            def slant(r):
                # Row r's two ends, each (u at its front, u at its back) -
                # square where the edge steps in or out by more than a row's
                # worth there.
                out = []
                for i in (0, 1):
                    u0, u1 = ends(D[r] + 1e-3)[i], ends(D[r + 1] - 1e-3)[i]
                    if edge is None or abs(u1 - u0) > feet_to_u(u0, d_(D[r]), 2.2 * rd):
                        u0 = u1 = ends((D[r] + D[r + 1]) / 2)[i]
                    out.append((u0, u1))
                return out

            def row_runs(r):
                a, b = slant(r)
                return runs(max(a), min(b), holes(r))

            # The aisles: (u at each distance out).
            aisles = []
            for st in dk.get("aisles", ()):
                for q in quads({}, region):
                    if isinstance(st, list):
                        ln = []
                        for De, se in st:
                            u = at(q, se)
                            if ln:
                                u = ln[-1][1] + (((u - ln[-1][1]) + L / 2) % L - L / 2)
                            ln.append((De, u))
                        aisles.append(ln)
                    else:
                        aisles.append([(front, at(q, st))])
            kept = []
            for a in aisles:
                if not any(near(a[0][1], b[0][1]) < 0.3 for b in kept):
                    kept.append(a)
            aisles = kept

            prev = []
            for r in range(rows):
                rr = row_runs(r)
                z = Z[r]
                Dm = (D[r] + D[r + 1]) / 2
                for run in rr:
                    band(tread, run, d_(D[r]), z, d_(D[r + 1]), z)
                    # Its front: up from the row in front, or - where none is
                    # - a wall down to the foot.
                    cov = [((a + b) / 2, (b - a) / 2) for a, b in prev]
                    lo, hi = run[0], run[-1]
                    inside = []
                    for a, b in prev:
                        a2, b2 = max(a, lo), min(b, hi)
                        if b2 - a2 > 1e-4:
                            band(riser, us_of(a2, b2), d_(D[r]), Z[r - 1], d_(D[r]), z)
                            inside.append((a2, b2))
                    bare = cut(run, cov) if cov else [run]
                    for part in bare:
                        m = (part[0] + part[-1]) / 2
                        if part[-1] - part[0] < 1e-3:
                            continue
                        # (Over a way in or a pen: theirs.)
                        if any(near(m, u) < hu and w["rows"][1] == r for u, hu, w, _ in ways) or any(near(m, u) < hu and p["rows"][1] == r for u, hu, p in pens):
                            continue
                        if wall:
                            wm, lp = dk["jut"] if r and dk.get("jut") else (wall, lip)
                            z1 = z + lp
                            band(wm, part, d_(D[r]), foot, d_(D[r]), z1)
                            if lp:
                                band(dk.get("cap", "black"), part, d_(D[r]), z1, d_(D[r] + 0.5), z1)
                        if dk.get("rail") and not r:
                            rail(part, D[r] + 0.25, z + lip, dk["rail"])
                prev = [(run[0], run[-1]) for run in rr]
                if edge and rr:
                    # (The corner of its tread left out at a slanted end.)
                    for (u0, u1), s_ in zip(slant(r), (max, min)):
                        if abs(u1 - u0) > 1e-4:
                            m = s_(u0, u1)
                            acc(tread).poly([P(u0, d_(D[r]), z), P(u1, d_(D[r + 1]), z), P(m, d_(D[r + 1] if m == u0 else D[r]), z)])
                            if r and m != u0:
                                band(riser, sorted((u0, m)), d_(D[r]), Z[r - 1], d_(D[r]), z)
                            elif not r and m != u0:
                                band(wall, sorted((u0, m)), d_(D[r]), foot, d_(D[r]), z + lip)
                # Its two ends: a wall down each, over the row by `lip2`.
                if edge and dk.get("ends"):
                    ew, eh = [(m, h) for De, m, h in dk["ends"] if De <= Dm][-1]
                    for u0, u1 in slant(r):
                        acc(ew).poly([P(u0, d_(D[r]), foot), P(u1, d_(D[r + 1]), foot), P(u1, d_(D[r + 1]), z + eh + dk["rise"][0]), P(u0, d_(D[r]), z + eh)])
                # The steps up beside each way in.
                sh = []
                for u, hu, w, q in ways:
                    r0, r1 = w["rows"]
                    sw = w.get("stairW", 4.4)
                    if r0 - 1 <= r < r1:
                        for sd in w.get("stairs", (-1, 1)):
                            sd = sd * sense(q)
                            um = u + sd * (hu + feet_to_u(u, d_(Dm), sw / 2))
                            hsw = feet_to_u(u, d_(Dm), sw / 2)
                            if r >= r0:
                                sh.append((um, hsw + feet_to_u(u, d_(Dm), 0.3)))
                            if r + 1 <= r1:
                                stairs(um, sw + 0.5, D[r], D[r + 1], z, Z[r + 1], step, riser)
                        if r == r0 - 1:
                            # (The way on along the front of it.)
                            sh.append((u, hu + feet_to_u(u, d_(Dm), 0.8)))
                # The aisles' steps, a light on each.
                ah = []
                for a in aisles:
                    u = line(Dm, a)
                    w2 = AW / 2 + 0.4
                    ah.append((u, feet_to_u(u, d_(Dm), w2)))
                    if r + 1 < rows and in_runs(u, rr) and in_runs(line(D[r + 1] + rd / 2, a), row_runs(r + 1)):
                        stairs(line(D[r + 1], a), AW + 0.7, D[r], D[r + 1], z, Z[r + 1], step, riser)
                hs = holes(r) + ah + sh
                # (Seats kept a little off a way in's walls.)
                hs += [(u, hu + feet_to_u(u, d_(Dm), 0.5)) for u, hu, w, _ in ways if w["rows"][0] <= r < w["rows"][1]]
                a, b = ends(Dm)
                pad = feet_to_u(a, d_(Dm), dk.get("pad", 0.6)) if edge else 0.0
                for k0, k1, kd in styles(dk, r, region, a + pad, b - pad):
                    seat_run(k0, k1, d_(D[r + 1] - 1.1), z, hs, kd or kind, dk.get("seatW", SW))
            # The aisles' handrails, up the middle.
            if dk.get("handrails", True):
                for a in aisles:
                    for r0 in range(1, rows - 2, 6):
                        rows_ = [r for r in range(r0, min(r0 + 5, rows - 1)) if in_runs(line(D[r], a), row_runs(r))]
                        if len(rows_) < 3:
                            continue
                        pts = [P(line(D[r] + rd / 2, a), d_(D[r] + rd / 2), Z[r] + 2.9) for r in (rows_[0], rows_[-1])]
                        pipe("steel", pts[0], pts[1], 0.07, 4)
                        for r, p in zip((rows_[0], rows_[-1]), pts):
                            pipe("steel", (p[0], p[1], Z[r]), p, 0.06, 4)
            for u, hu, w, q in ways:
                way(dk, u, hu, w, q, D, Z)
            for u, hu, p in pens:
                pen(u, hu, p, D, Z)

    def sense(q):
        # +1 where a station's value (S up, C down, E down: away from the
        # side's middle) goes on along the path, -1 where back along it.
        return 1 if q in ("fr", "nl") else -1

    def in_runs(u, rr):
        return any(run[0] - 1e-6 <= u + j * L <= run[-1] + 1e-6 for run in rr for j in (-1, 0, 1))

    def styles(dk, r, region, a, b):
        # (kinds: [(span, first row, last row, kind)] - some of a deck's seats
        # another kind.)
        out = [(a, b, None)]
        for span, r0, r1, kd in dk.get("kinds", ()):
            if not r0 <= r <= r1:
                continue
            for ka, kb in spans(span):
                j = round(((a + b) / 2 - (ka + kb) / 2) / L)
                ka, kb = ka + j * L, kb + j * L
                nxt = []
                for x0, x1, o in out:
                    m0, m1 = max(x0, ka), min(x1, kb)
                    if m1 <= m0:
                        nxt.append((x0, x1, o))
                        continue
                    nxt += [(p, q_, kk) for p, q_, kk in ((x0, m0, o), (m0, m1, kd), (m1, x1, o)) if q_ - p > 0.1]
                out = nxt
        return out

    def stairs(u, w, D0, D1, z0, z1, step, riser):
        # One row's rise in two steps, a light on the first.
        dm = D0 + (D1 - D0) * 0.5 + 0.2
        h = feet_to_u(u, d_((dm + D1) / 2), w / 2)
        us = [u - h, u + h]
        zm = (z0 + z1) / 2
        band(step, us, d_(D0), z0 + 0.03, d_(dm), z0 + 0.03)
        band(step, us, d_(dm), zm, d_(D1), zm)
        band(step, us, d_(dm), z0, d_(dm), zm)
        band(step, us, d_(D1) - 0.06, zm, d_(D1) - 0.06, z1)
        hl = feet_to_u(u, d_(dm), 0.2)
        band("stepLight", [u - hl, u + hl], d_(dm) - 0.02, z0 + 0.05, d_(dm) - 0.02, z0 + 0.25)

    def rail(us, D, z, h, mat="steel", post=7.0):
        pts = [P(u, d_(D), 0) for u in us]
        for zz in (z + h, z + h * 0.5):
            for a, b in zip(pts, pts[1:]):
                pipe(mat, (a[0], a[1], zz), (b[0], b[1], zz), 0.07, 4)
        gone = post
        for i, p in enumerate(pts):
            if i:
                gone += math.hypot(p[0] - pts[i - 1][0], p[1] - pts[i - 1][1])
            if gone >= post or i == len(pts) - 1:
                pipe(mat, (p[0], p[1], z), (p[0], p[1], z + h), 0.06, 4)
                gone = 0.0

    def way(dk, u, hu, w, q, D, Z):
        # A way in: a trench through these rows from the tread in front of
        # them, a wall each side standing over the rows beside it - the
        # accent's color inside - on in under the row behind to the lit
        # concourse; over its mouth a band of the accent, a dark sign panel.
        r0, r1 = w["rows"]
        zf = Z[r0 - 1] if r0 else dk["z0"]
        deep = w.get("deep", 9.0)
        d0, d1, d2 = d_(D[r0]), d_(D[r1]), d_(D[r1] + deep)
        us = [u - hu, u + hu]
        zc = zf + w.get("door", 8.0)
        ztop = Z[r1] + w.get("lip", 0.4)
        accent = dk.get("accent", "gold")
        band("tunnelFloor", us, d0, zf, d1, zf)
        band("tunnelFloor", us, d1, zf, d2, zf)
        band("suiteCeil", us, d1, zc, d2, zc)
        band("concourse", us, d2, zf, d2, zc)
        s = w.get("side", 0) * sense(q)
        h0, h1 = Z[r0] + 2.6, Z[r1] + 2.8
        for sd, e in ((-1, us[0]), (1, us[1])):
            inner = accent if s in (0, sd) else "slab"
            side_poly(inner, e, [(d0, zf), (d1, zf), (d1, h1), (d0, h0)])
            t = feet_to_u(u, (d0 + d1) / 2, 0.5) * sd
            # (Its top, its end, its back over the rows beside it.)
            a, b = P(e, d0, h0), P(e, d1, h1)
            c, d = P(e + t, d1, h1), P(e + t, d0, h0)
            face("slab", [a, b, c, d], (0, 0, 1))
            band("slab", sorted([e, e + t]), d0, zf, d0, h0)
            side_poly("slab", e + t, [(d0, zf), (d1, Z[r1 - 1]), (d1, h1), (d0, h0)])
            side_poly("tunnelWall", e, [(d1, zf), (d2, zf), (d2, zc), (d1, zc)])
        sign = w.get("sign", 2.2)
        band(accent, us, d1, zc, d1, ztop - sign)
        band("fascia", us, d1, ztop - sign, d1, ztop)
        band("black", us, d1, ztop, d1 + 0.4, ztop)
        rail(us, D[r1] + 0.3, Z[r1], 3.0)
        (_, _), (nx, ny), _ = k["base"](u)
        x, y, _ = P(u, d1 - 0.12, 0)
        exits.append((x, y, zc + 0.75, -nx, -ny))
        mid = (d0 + d1) / 2
        portal_lamps.append((P(u, (d1 + d2) / 2, zc - 0.3), P(u, (d1 + d2) / 2, zf), (4.0, 6.0), "down"))
        portal_lamps.append((P(u, d2 - 1.5, zc - 0.8), P(u, d2, zf + 2.0), (4.0, 1.0), "wall"))
        portal_lamps.append((P(u, d1 - 0.5, zc + 0.6), P(u, mid, zf), (5.0, 1.0), "out"))

    def pen(u, hu, p, D, Z):
        # A row for wheelchairs: flat, a wall round its back in the
        # building's color, a row of chairs along it (doors: light panels in
        # the wall).
        r0, r1 = p["rows"]
        mat = p.get("wall", "accentWall")
        zf = Z[r0 - 1] if r0 else Z[0]
        d0, d1 = d_(D[r0]), d_(D[r1])
        ztop = Z[r1] + p.get("lip", 2.6)
        us = us_of(u - hu, u + hu)
        band("tread", us, d0, zf, d1, zf)
        band(mat, us, d1, zf, d1, ztop)
        band(mat, us, d1, ztop, d1 + 0.6, ztop)
        band(mat, us, d1 + 0.6, Z[r1], d1 + 0.6, ztop)
        for e in (us[0], us[-1]):
            for r in range(r0, r1):
                side_poly(mat, e, [(d_(D[r]), zf), (d_(D[r + 1]), zf), (d_(D[r + 1]), Z[r + 1] + 1.4), (d_(D[r]), Z[r] + 1.4)])
        n = p.get("doors", 0)
        for j in range(n):
            c = u - hu + 2 * hu * (j + 0.5) / n
            h = 2 * hu / n * 0.34
            band("concourse", [c - h, c + h], d1 - 0.06, zf + 0.2, d1 - 0.06, ztop - 3.2)
        seat_run(u - hu * 0.72, u + hu * 0.72, d1 - 2.4, zf, [], "dark")

    # ---- Rooms ----
    def room_run(rm):
        D0, D1 = rm["D"]
        z0, zc = rm["z"]
        wall, back, post = rm.get("mats", ("suiteWall", "suiteWall", "column"))
        rows = rm.get("rows", 1)
        for a, b in spans(rm["span"]):
            gaps = []
            for g in rm.get("gaps", ()):
                gaps += [((x + y) / 2, (y - x) / 2) for x, y in spans(g)]
            for run in runs(a, b, gaps, 7.0):
                # (The rows in front, each a step lower; the room behind.)
                Dr = D0 + rows * 2.9
                for r in range(rows):
                    zr = z0 - (rows - r) * rm.get("step", 0.0)
                    band("tread", run, d_(D0 + r * 2.9), zr, d_(D0 + (r + 1) * 2.9), zr)
                    if rm.get("step"):
                        band("riser", run, d_(D0 + (r + 1) * 2.9), zr, d_(D0 + (r + 1) * 2.9), zr + rm["step"])
                k["bands"](rm.get("floor", "suiteFloor"), run, d_(Dr), z0, d_(D1), z0, 2)
                k["bands"](rm.get("ceil", "suiteCeil"), run, d_(D0), zc, d_(D1), zc, 3)
                band(back, run, d_(D1), z0, d_(D1), zc)
                # The walls between, a post at each one's front, the
                # counter along the back, its lights.
                pts = [P(u, d_(D0), 0) for u in run]
                s = [0.0]
                for p, q in zip(pts, pts[1:]):
                    s.append(s[-1] + math.hypot(q[0] - p[0], q[1] - p[1]))
                n = max(1, int(round(s[-1] / rm["every"])))
                uat = lambda t: _interp(t, s, run)
                walls = []
                for j in range(n + 1):
                    e = uat(s[-1] * j / n)
                    walls.append(e)
                    side_poly(rm.get("ends", wall) if j in (0, n) else wall, e, [(d_(D0 + 0.6), z0 - 1.5), (d_(D1), z0 - 1.5), (d_(D1), zc), (d_(D0 + 0.6), zc)])
                    if post:
                        h = feet_to_u(e, d_(D0), rm.get("postW", 0.7))
                        band(post, [e - h, e + h], d_(D0 + 0.5), z0 - 1.5, d_(D0 + 0.5), zc)
                for j in range(n):
                    u0, u1 = walls[j], walls[j + 1]
                    m = (u0 + u1) / 2
                    if rm.get("counter", True):
                        h = (u1 - u0) * 0.4
                        band("counter", [m - h, m + h], d_(D1 - 2.0), z0, d_(D1 - 2.0), z0 + 3.2)
                        band("counterTop", [m - h, m + h], d_(D1 - 2.0), z0 + 3.2, d_(D1), z0 + 3.2)
                        h = feet_to_u(m, d_(D1), 1.7)
                        band("tv", [m - h, m + h], d_(D1 - 0.06), z0 + 4.6, d_(D1 - 0.06), z0 + 6.5)
                    nl = rm.get("lights", 3)
                    for i in range(nl):
                        c = u0 + (u1 - u0) * (i + 0.5) / nl
                        h = feet_to_u(c, d_(Dr + 1.5), 0.3)
                        band("suiteLight", [c - h, c + h], d_(Dr + 1.2), zc - 0.05, d_(Dr + 1.8), zc - 0.05)
                    x, y, _ = P(m, d_((Dr + D1) / 2), 0)
                    lamps.append((x, y, zc - 0.3, rm.get("lit", 0.8), None))
                hs = [(e, feet_to_u(e, d_(D0), 1.0)) for e in walls]
                for r in range(rows):
                    zr = z0 - (rows - r) * rm.get("step", 0.0)
                    seat_run(run[0], run[-1], d_(D0 + (r + 1) * 2.9 - 1.1), zr, hs, rm.get("kind", "dark"))

    def _interp(t, xs, ys):
        for i in range(len(xs) - 1):
            if t <= xs[i + 1]:
                return ys[i] + (ys[i + 1] - ys[i]) * (t - xs[i]) / max(1e-9, xs[i + 1] - xs[i])
        return ys[-1]

    # ---- Strips, posts, floors ----
    def strip(st):
        gaps = []
        for g in st.get("gaps", ()):
            gaps += [((a + b) / 2, (b - a) / 2) for a, b in spans(g)]
        n = st.get("n", 1)
        for a, b in spans(st["span"]):
            for run in runs(a, b, gaps, st.get("step", 9.0)):
                for (D0, z0), (D1, z1) in zip(st["pts"], st["pts"][1:]):
                    if st["mat"] == "ribbon":
                        # (Cut at the seam of the boards' picture - see
                        # bowl.py RIB_ALL.)
                        run = sorted(set(run) | {c + j * L for c in k["BOARD_CUTS"] for j in (-1, 0, 1) if run[0] < c + j * L < run[-1]})
                        band("ribbon", run, d_(D0), z0, d_(D1), z1, period=k["BOARD_P"])
                    else:
                        k["bands"](st["mat"], run, d_(D0), z0, d_(D1), z1, n)
                if st.get("ends"):
                    for e in (run[0], run[-1]):
                        side_poly(st["ends"], e, [(d_(D), z) for D, z in st["pts"]])
                if st.get("rail"):
                    rail(run, st["pts"][-1][0], st["pts"][-1][1], st["rail"])

    def slant_wall(sl):
        # An upright from one station and distance out to another.
        (sa, Da), (sb, Db) = sl["from"], sl["to"]
        for q in sl.get("only", QUARTERS):
            a, b = P(at(q, sa), d_(Da), 0), P(at(q, sb), d_(Db), 0)
            z0, z1 = sl["z"]
            acc(sl["mat"]).poly([(a[0], a[1], z0), (b[0], b[1], z0), (b[0], b[1], z1), (a[0], a[1], z1)])

    def uprights(po):
        for st in po["at"]:
            done = []
            for q in po.get("only", QUARTERS):
                u = at(q, st)
                if any(near(u, v) < 0.3 for v in done):
                    continue
                done.append(u)
                (_, _), (nx, ny), _ = k["base"](u)
                z0, z1 = po["z"]
                hw, hd = po.get("half", (0.7, 0.7))
                box(po["mat"], P(u, d_(po["D"]), (z0 + z1) / 2), ((nx, ny, 0), (-ny, nx, 0), (0, 0, 1)), (hd, hw, (z1 - z0) / 2))

    def side_wall(sw):
        # A wall across the rows at a station (a profile of (D, z)).
        for q in sw.get("only", QUARTERS):
            side_poly(sw["mat"], at(q, sw["at"]), [(d_(D), z) for D, z in sw["pts"]])

    # ---- Seats on the floor ----
    def block(bl):
        cx, cy = bl["at"]
        t = math.radians(bl["face"])
        fx, fy = math.cos(t), math.sin(t)  # the way they look
        ax, ay = -fy, fx  # along the row
        q3 = lambda a, b, z: (cx + ax * a - fx * b, cy + ay * a - fy * b, z)
        w, rows, pitch = bl["w"], bl["rows"], bl["pitch"]
        z0, rise = bl.get("z0", 0.0), bl.get("rise", 0.0)
        cuts = [(c, bl.get("aisleW", 3.6) / 2) for c in bl.get("aisles", ())]
        pn = bl.get("panel")
        for r in range(rows):
            b0, b1 = r * pitch, (r + 1) * pitch
            z = z0 + r * rise
            pieces = k["runs_x"](-w / 2, w / 2, cuts, 12.0)
            if z > 0.02:
                for a0, a1, _ in pieces:
                    face("tread", [q3(a0, b0, z), q3(a1, b0, z), q3(a1, b1, z), q3(a0, b1, z)], (0, 0, 1))
                    face("riser", [q3(a0, b0, z - rise if r else 0.0), q3(a1, b0, z - rise if r else 0.0), q3(a1, b0, z), q3(a0, b0, z)], (fx, fy, 0))
                for a0, s in ((-w / 2, -1), (w / 2, 1)):
                    face("riser", [q3(a0, b0, 0), q3(a0, b1, 0), q3(a0, b1, z), q3(a0, b0, z)], (ax * s, ay * s, 0))
            for a0, a1, gap in _merge(pieces):
                if gap:
                    continue
                if pn and r < bl.get("panelRows", rows):
                    # (A low front of pale panels before the row, and up
                    # its two ends.)
                    zt = z + pn
                    face("panel", [q3(a0, b0 + 0.1, z), q3(a1, b0 + 0.1, z), q3(a1, b0 + 0.1, zt), q3(a0, b0 + 0.1, zt)], (fx, fy, 0))
                    face("alum", [q3(a0, b0 + 0.1, zt), q3(a1, b0 + 0.1, zt), q3(a1, b0 + 0.35, zt), q3(a0, b0 + 0.35, zt)], (0, 0, 1))
                    face("panel", [q3(a0, b0 + 0.35, z), q3(a1, b0 + 0.35, z), q3(a1, b0 + 0.35, zt), q3(a0, b0 + 0.35, zt)], (-fx, -fy, 0))
                    for a, s in ((a0, -1), (a1, 1)):
                        for ss in (s, -s):
                            face("panel", [q3(a + 0.02 * ss, b0 + 0.1, z), q3(a + 0.02 * ss, b0 + 2.2, z), q3(a + 0.02 * ss, b0 + 2.2, zt), q3(a + 0.02 * ss, b0 + 0.1, zt)], (ax * ss, ay * ss, 0))
                n = int((a1 - a0 - 0.2) / SW) if bl.get("kind", "dark") else 0
                for j in range(n):
                    a = (a0 + a1) / 2 + (j - (n - 1) / 2) * SW
                    x, y, _ = q3(a, b1 - 1.0, 0)
                    seats.append((x, y, z + 1.45, fx, fy, bl.get("kind", "dark")))
        ztop = z0 + (rows - 1) * rise
        if ztop > 0.02:
            face("riser", [q3(-w / 2, rows * pitch, 0), q3(w / 2, rows * pitch, 0), q3(w / 2, rows * pitch, ztop), q3(-w / 2, rows * pitch, ztop)], (-fx, -fy, 0))

    def _merge(pieces):
        out = []
        for a, b, g in pieces:
            if out and out[-1][2] == g and abs(out[-1][1] - a) < 1e-6:
                out[-1] = (out[-1][0], b, g)
            else:
                out.append((a, b, g))
        return out

    for dk in spec.get("decks", ()):
        deck(dk)
    for rm in spec.get("rooms", ()):
        room_run(rm)
    for st in spec.get("strips", ()):
        strip(st)
    for po in spec.get("posts", ()):
        uprights(po)
    for sw in spec.get("walls", ()):
        side_wall(sw)
    for sl in spec.get("slants", ()):
        slant_wall(sl)
    for bl in spec.get("blocks", ()):
        block(bl)
    for pb in spec.get("boxes", ()):
        (x0, x1), (y0, y1), (z0, z1) = pb["x"], pb["y"], pb["z"]
        box(pb["mat"], ((x0 + x1) / 2, (y0 + y1) / 2, (z0 + z1) / 2), ((1, 0, 0), (0, 1, 0), (0, 0, 1)), ((x1 - x0) / 2, (y1 - y0) / 2, (z1 - z0) / 2))
    print("decks: seats", len(seats))
    return {"seats": seats, "exits": exits, "lamps": lamps, "portal_lamps": portal_lamps}
