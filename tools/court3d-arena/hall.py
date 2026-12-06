# A HALL, not a bowl (arenas.py SHAPE "hall" - Assembly Hall's, Alex's seat
# views and chart, 2026-12-06, arenas/college/2-big-assembly-hall): run by
# bowl.py in its own namespace (exec), in place of the bowl round the floor
# - everything it builds (its acc, face, pipe, the lists of seats and
# lamps) is bowl.py's; the roof's catwalk, the court lights and the rest of
# the export are bowl.py's as well.
#
# Two great stands along the sides and nothing over the ends but a wall:
#   - on the floor along each side, low bleachers (FLOOR) in front of a
#     cream wall, a door through it past each baseline;
#   - over the wall the lower stand (LOWER): its rows lower in the middle
#     than at the ends (the first row's 7 ft lower at center court than at
#     the doors, less each row up, the top row level), straight in the
#     middle and coming round toward the floor at the ends, the sections
#     fanning out; a tunnel up into each inner aisle two thirds of the way
#     up; a walkway across its top;
#   - over that the balcony (BALCONY): a white band its front, steep, its
#     rows coming round further, its top under the ceiling; a tunnel at each
#     inner aisle halfway up;
#   - behind each basket bleachers up from the floor (ENDS) to a walkway
#     along the end, the end's wall over it; at one end a little deck of
#     seats out over the walkway, glass under it;
#   - between each stand's end and the end's wall, a sloped wall (FINS)
#     from the stand's last seats down to the bleachers' side;
#   - a dark slatted ceiling over all, light ribs across it, coffered over
#     the balconies' tops, a row of downlights along each.
# The game's frame (x along the court, y across from the far sideline, z
# up). A stand is built in its own: x, v (how far back from its sideline),
# z; an end in w (how far back from its baseline), y, z.

HS = SPEC["HALL"]
HALL_SEATS = []  # (as SEATS)
# (What the bowl's own building left in these, gone: none of it is built.)
for _l in (EXITS, COLUMNS, SUITE_LAMPS, PORTAL_LAMPS, VOM_RAILS, END_RAIL_LOOPS):
    _l.clear()
ZCOVE = None
UPPER_AISLES = []
CZ_HALL = 98.0  # (bowl.py's catwalk)
MATS["bleacher"] = mat_diffuse("bleacher", hexrgb(HS.get("BLEACHER", "#c49a55")))
CREAM = "suiteCeil"  # the precast walls' cream
WHITE = "panel"
GREY = "column"  # the bleachers' risers and steps, the aisles, the tunnels' parapets
WOOD = "pilaster"  # the floor past the court


def SG(side, x, v, z):
    # A stand's point in the game's frame: the far side's (y out from 0) or
    # the near side's (out from 50).
    return (x, -v, z) if side == "far" else (x, COURT_H + v, z)


def SF(side, fx, fv):
    # A stand's way (along x, out in v) in the game's frame.
    return (fx, -fv) if side == "far" else (fx, fv)


def EG(end, w, y, z):
    # An end's point: w behind the left baseline or the right one.
    return (-w, y, z) if end == "L" else (COURT_W + w, y, z)


COURT_H = 50.0
_lerp = lambda a, b, t: a + (b - a) * t


def quad(name, pts):
    acc(name).poly(list(pts))


def bench_plank(pt0, pt1, fdir, z):
    # A bleacher's seat: a plank along the row (pt0 to pt1, its middle),
    # 1 ft deep, its front edge.
    fx, fy = fdir
    a = [(p[0] + fx * dd, p[1] + fy * dd, z) for p in (pt0, pt1) for dd in (0.5, -0.5)]
    quad("bleacher", [a[0], a[2], a[3], a[1]])
    quad("bleacher", [a[0], a[2], (a[2][0], a[2][1], z - 0.25), (a[0][0], a[0][1], z - 0.25)])


# ---------------- THE STANDS ----------------
LO = HS["LOWER"]
HLR, LRD, LV0 = LO["rows"], LO["rd"], LO["front"]  # rows, each so deep; the wall's face (v)
LCAP = 0.9
LD = [LV0 + LCAP + r * LRD for r in range(HLR + 1)]
LZ = [LO["z0"]]
for r in range(1, HLR):
    LZ.append(LZ[-1] + LO["rise"][0] + LO["rise"][1] * r)
LZW = LZ[-1] + 1.4  # the walkway over the top row
LWALK = LO["walk"]
BS = HS["BALCONY"]
UR_, URD_ = BS["rows"], BS["rd"]
UV0 = LD[HLR] + LWALK  # the balcony's front (the band's face)
UD_ = [UV0 + BS["front"] + r * URD_ for r in range(UR_ + 1)]
UZ0 = BS["z0"]
UZ_ = [UZ0]
for r in range(1, UR_):
    UZ_.append(UZ_[-1] + BS["rise"][0] + BS["rise"][1] * r)
UTOP = UZ_[-1]


def hw_of(v):
    # Half the stand's length at v back (its sides fan out): the lower's
    # sides, then the balcony's.
    if v <= LD[HLR] + 0.01:
        return LO["hw"][0] + LO["hw"][1] * (v - LD[0])
    return BS["hw"][0] + BS["hw"][1] * (v - UV0)


def ceil_v(v):
    # The ceiling's height over a stand's point v back (a shallow vault,
    # highest over the court, CEIL_LOW over the walls behind the balconies).
    return HS["CEIL_HIGH"] - (HS["CEIL_HIGH"] - HS["CEIL_LOW"]) * ((v + COURT_H / 2) / (COURT_H / 2 + UD_[UR_] + 5.0)) ** 2


def ceil_y(y):
    return ceil_v(abs(y - COURT_H / 2) - COURT_H / 2)


EDGE = {}  # (side, sg): the line along the top of the stand's end wall

ARC = HS["ARC"]  # (v, how far its ends come round toward the floor (ft))
STRAIGHT = HS.get("STRAIGHT", 30.0)  # each side of center court, straight


def arc_of(v):
    return float(np.interp(v, [a for a, _ in ARC], [b for _, b in ARC]))


def pt(s, v):
    # Along the row at v back, s from -1 (the left end) to 1: x, and how far
    # back it is there (its ends round toward the floor).
    hw = hw_of(v)
    x = COURT_W / 2 + s * hw
    q = max(0.0, abs(s) * hw - STRAIGHT) / max(1.0, hw - STRAIGHT)
    return x, v - arc_of(v) * q * q


BUMP, BUMP_W = LO["bump"]


def bump(r, x):
    # The lower stand's rows lower in the middle than at the ends.
    return BUMP * (1 - r / HLR) * min(1.0, ((x - COURT_W / 2) / BUMP_W) ** 2)


NS = 120  # points along a row
SS = [-1 + 2 * k / NS for k in range(NS + 1)]


def s_cuts(holes, v):
    # The row's s split round holes (x of its middle, half width ft) at v:
    # the runs between them, each a list of s.
    hw = hw_of(v)
    hs = [((x - COURT_W / 2) / hw, w / hw) for x, w in holes]
    pts = set(SS)
    for c, w in hs:
        pts |= {c - w, c + w}
    pts = sorted(p for p in pts if -1 <= p <= 1)
    runs, run = [], []
    for a, b in zip(pts, pts[1:]):
        if any(c - w < (a + b) / 2 < c + w for c, w in hs):
            if len(run) > 1:
                runs.append(run)
            run = []
        else:
            if not run:
                run = [a]
            run.append(b)
    if len(run) > 1:
        runs.append(run)
    return runs


def strip_s(name, side, ss, v0, z0f, v1, z1f):
    # A strip across the stand from v0 to v1, at each s of ss; z0f, z1f:
    # its height at each edge, by x.
    for a, b in zip(ss, ss[1:]):
        pa0, pb0 = pt(a, v0), pt(b, v0)
        pa1, pb1 = pt(a, v1), pt(b, v1)
        quad(name, [SG(side, *pa0, z0f(pa0[0])), SG(side, *pb0, z0f(pb0[0])), SG(side, *pb1, z1f(pb1[0])), SG(side, *pa1, z1f(pa1[0]))])


def aisle_x(s_front, v, deck):
    # An aisle's x at v back: at the same share of the row all the way up
    # (the sections fan out).
    return COURT_W / 2 + s_front * hw_of(v)


def row_dir(s, v):
    # Along the row (x, v) at s, and its way to the floor.
    a, b = pt(s - 0.002, v), pt(s + 0.002, v)
    tx, tv = b[0] - a[0], b[1] - a[1]
    ln = math.hypot(tx, tv)
    tx, tv = tx / ln, tv / ln
    return (tx, tv), (tv, -tx) if -tx < 0 else (-tv, tx)


def seat_row(side, v, z, holes, kind, s0=-1.0, s1=1.0):
    # Seats every SEAT_W along the row at v back, none in the holes (x, half
    # width ft); the pan z + 1.45.
    ks = np.linspace(s0, s1, 1600)
    P_ = np.array([pt(s, v) for s in ks])
    ln = np.concatenate([[0.0], np.cumsum(np.hypot(*(P_[1:] - P_[:-1]).T))])
    n = int(ln[-1] / 1.75)
    for k in range(n):
        t = (k + 0.5) * ln[-1] / n
        s = float(np.interp(t, ln, ks))
        x, vv = pt(s, v)
        if any(abs(x - hx) < hw_ for hx, hw_ in holes):
            continue
        (_, _), (fx, fv) = row_dir(s, v)
        gx, gy, gz = SG(side, x, vv, z(x) if callable(z) else z)
        f = SF(side, fx, fv)
        HALL_SEATS.append((gx, gy, gz + 1.45, f[0], f[1], kind))


LA = LO["aisles"]  # s at the front of each aisle
LVOM = LO["voms"]  # (first row, last row, the aisles with one (their index))
BA = BS["aisles"]
BVOM = BS["voms"]
AWH = 1.7  # half an aisle


def lz(r):
    return lambda x, r=r: LZ[r] + bump(r, x)


# (HALL_SIDES=far: the far side only - a picture from a seat in the near
# one, to set beside a seat view.)
SIDES_BUILT = os.environ.get("HALL_SIDES", "far,near").split(",")
for side in SIDES_BUILT:
    # -- On the floor: the bleachers in front of the wall, each block's
    # rows up from its front; between the two blocks a cream pier.
    FS = HS["FLOOR"]
    fv0, fv1, fn = FS["front"], LV0, FS["rows"]
    fpitch = (fv1 - fv0) / fn
    for xa, xb in FS["blocks"]:
        for r in range(fn):
            va, vb = fv0 + r * fpitch, fv0 + (r + 1) * fpitch
            z = FS["z0"] + r * FS["rise"]
            zp = FS["z0"] + (r - 1) * FS["rise"] if r else 0.0
            quad("bleacher", [SG(side, xa, va, z), SG(side, xb, va, z), SG(side, xb, vb, z), SG(side, xa, vb, z)])
            quad(GREY, [SG(side, xa, va, zp), SG(side, xb, va, zp), SG(side, xb, va, z), SG(side, xa, va, z)])
            for xe in (xa, xb):
                quad(GREY, [SG(side, xe, va, 0), SG(side, xe, vb, 0), SG(side, xe, vb, z), SG(side, xe, va, z)])
            ys = SF(side, 0, -1)
            bench_plank(SG(side, xa, vb - 0.8, 0)[:2], SG(side, xb, vb - 0.8, 0)[:2], ys, z + 1.45)
            n = int((xb - xa) / 1.6)
            for k in range(n):
                x = xa + (xb - xa) * (k + 0.5) / n
                gx, gy, _ = SG(side, x, vb - 0.8, 0)
                HALL_SEATS.append((gx, gy, z + 1.45, *ys, "bench"))
    px0, px1 = FS["pier"]
    wt = LZ[0] + bump(0, (px0 + px1) / 2)
    for a, b in ((px0, px1),):
        quad(CREAM, [SG(side, a, fv0, 0), SG(side, b, fv0, 0), SG(side, b, fv0, wt), SG(side, a, fv0, wt)])
        quad(CREAM, [SG(side, a, fv0, wt), SG(side, b, fv0, wt), SG(side, b, LV0, wt), SG(side, a, LV0, wt)])
        for e in (a, b):
            quad(CREAM, [SG(side, e, fv0, 0), SG(side, e, LV0, 0), SG(side, e, LV0, wt), SG(side, e, fv0, wt)])

    # -- The lower stand's front wall: cream, its top with the first row's
    # rise, a band of the school's color along it; a door through it past
    # each baseline, a sign in the color over it.
    doors = [(x, 2.6) for x in LO["doors"]]
    wall_top = lambda x: LZ[0] + bump(0, x) - 0.3
    for run in s_cuts(doors, LV0):
        strip_s(CREAM, side, run, LV0, lambda x: 0.0, LV0, wall_top)
        strip_s("trim", side, run, LV0 - 0.02, lambda x: wall_top(x) - 0.55, LV0 - 0.02, lambda x: wall_top(x) - 0.05)
    strip_s(CREAM, side, SS, LV0, wall_top, LD[0], wall_top)
    strip_s("riser", side, SS, LD[0], wall_top, LD[0], lz(0))
    for dx, dw in doors:
        dh = 8.7
        quad(CREAM, [SG(side, dx - dw, LV0, dh), SG(side, dx + dw, LV0, dh), SG(side, dx + dw, LV0, wall_top(dx)), SG(side, dx - dw, LV0, wall_top(dx))])
        quad("black", [SG(side, dx - dw, LV0 + 3, 0), SG(side, dx + dw, LV0 + 3, 0), SG(side, dx + dw, LV0 + 3, dh), SG(side, dx - dw, LV0 + 3, dh)])
        for e in (dx - dw, dx + dw):
            quad(CREAM, [SG(side, e, LV0, 0), SG(side, e, LV0 + 3, 0), SG(side, e, LV0 + 3, dh), SG(side, e, LV0, dh)])
        quad(CREAM, [SG(side, dx - dw, LV0, dh), SG(side, dx + dw, LV0, dh), SG(side, dx + dw, LV0 + 3, dh), SG(side, dx - dw, LV0 + 3, dh)])
        # (Its sign: the school's color, no words.)
        quad("trim", [SG(side, dx - 3.2, LV0 - 0.1, dh + 0.8), SG(side, dx + 3.2, LV0 - 0.1, dh + 0.8), SG(side, dx + 3.2, LV0 - 0.1, dh + 2.3), SG(side, dx - 3.2, LV0 - 0.1, dh + 2.3)])
        EXITS.append((*SG(side, dx, LV0 + 0.6, 0)[:2], dh - 0.6, *SF(side, 0, -1)))
    # (The near side's press row: a white table along the wall's top at
    # center court, no seats in its first two rows there.)
    PRESS = HS.get("PRESS") if side == "near" else None
    if PRESS:
        pa, pb = PRESS
        zt = LZ[1] + bump(1, (pa + pb) / 2)
        for a_, b_ in ((pa, pb),):
            quad(WHITE, [SG(side, a_, LD[0], zt + 2.6), SG(side, b_, LD[0], zt + 2.6), SG(side, b_, LD[2], zt + 2.6), SG(side, a_, LD[2], zt + 2.6)])
            quad(WHITE, [SG(side, a_, LD[0], LZ[0]), SG(side, b_, LD[0], LZ[0]), SG(side, b_, LD[0], zt + 2.6), SG(side, a_, LD[0], zt + 2.6)])

    # -- The lower stand's rows: treads, risers; aisles; the tunnels.
    def holes_at(r, v):
        hs = []
        if LVOM[0] <= r <= LVOM[1]:
            hs += [(aisle_x(LA[i], v, "lower"), 4.0) for i in LVOM[2]]
        if PRESS and r < 2:
            hs.append(((PRESS[0] + PRESS[1]) / 2, (PRESS[1] - PRESS[0]) / 2))
        return hs

    for r in range(HLR):
        hs = holes_at(r, (LD[r] + LD[r + 1]) / 2)
        for run in s_cuts(hs, (LD[r] + LD[r + 1]) / 2):
            strip_s("tread", side, run, LD[r], lz(r), LD[r + 1], lz(r))
        if r + 1 < HLR:
            hs2 = holes_at(r, LD[r + 1]) + holes_at(r + 1, LD[r + 1])
            for run in s_cuts(hs2, LD[r + 1]):
                strip_s("riser", side, run, LD[r + 1], lz(r), LD[r + 1], lz(r + 1))
    # (Up to the walkway; the walkway.)
    strip_s("riser", side, SS, LD[HLR], lz(HLR - 1), LD[HLR], lambda x: LZW)
    strip_s("concrete", side, SS, LD[HLR], lambda x: LZW, UV0, lambda x: LZW)
    # Aisles: a step halfway up each row.
    for a in LA:
        for r in range(HLR - 1):
            if LVOM[0] - 1 <= r <= LVOM[1] and LA.index(a) in LVOM[2]:
                continue
            vm = LD[r] + LRD * 0.5 + 0.2
            for vv in (vm,):
                x = aisle_x(a, vv, "lower")
                s0, s1 = (x - AWH - COURT_W / 2) / hw_of(vv), (x + AWH - COURT_W / 2) / hw_of(vv)
                zr, zn = lz(r)(x), lz(r + 1)(x)
                zm = (zr + zn) / 2
                strip_s(GREY, side, [s0, s1], vm, lambda _x: zm, LD[r + 1], lambda _x: zm)
                strip_s(GREY, side, [s0, s1], vm, lambda _x: zr, vm, lambda _x: zm)
    # The tunnels: a trench up through their rows from the one under, under
    # the rows over it to the lit concourse; a grey parapet round its mouth.
    for i in LVOM[2]:
        r0, r1 = LVOM[0], LVOM[1] + 1
        v0, v1 = LD[r0], LD[r1]
        vb = v1 + 12.0
        x = aisle_x(LA[i], (v0 + v1) / 2, "lower")
        zf = lz(r0 - 1)(x)
        zc = lz(r1)(x) - 0.5
        xa, xb = x - 4.0, x + 4.0
        _, vv = pt((x - COURT_W / 2) / hw_of(v0), v0)
        dv = v0 - vv  # (where the row comes round: none in the middle)
        quad("tunnelFloor", [SG(side, xa, v0 - dv, zf), SG(side, xb, v0 - dv, zf), SG(side, xb, vb - dv, zf), SG(side, xa, vb - dv, zf)])
        quad("tunnelWall", [SG(side, xa, v1 - dv, zc), SG(side, xb, v1 - dv, zc), SG(side, xb, vb - dv, zc), SG(side, xa, vb - dv, zc)])
        quad("concourse", [SG(side, xa, vb - dv, zf), SG(side, xb, vb - dv, zf), SG(side, xb, vb - dv, zc), SG(side, xa, vb - dv, zc)])
        quad("riser", [SG(side, xa, v1 - dv, zc), SG(side, xb, v1 - dv, zc), SG(side, xb, v1 - dv, lz(r1)(x)), SG(side, xa, v1 - dv, lz(r1)(x))])
        for e in (xa, xb):
            prof = [(v0, zf)]
            for r in range(r0, r1):
                prof += [(LD[r], lz(r)(e) + 3.0), (LD[r + 1], lz(r)(e) + 3.0)]
            prof += [(v1, zc), (vb, zc), (vb, zf)]
            for (pa_, za), (pb_, zb) in zip(prof, prof[1:]):
                quad(GREY, [SG(side, e, pa_ - dv, zf), SG(side, e, pb_ - dv, zf), SG(side, e, pb_ - dv, zb), SG(side, e, pa_ - dv, za)])
        EXITS.append((*SG(side, x, v1 - dv + 0.45, 0)[:2], zc - 0.55, *SF(side, 0, -1)))
        PORTAL_LAMPS.append((SG(side, x, (v0 + vb) / 2 - dv, zc - 0.3), SG(side, x, (v0 + vb) / 2 - dv, zf), (2.0, 6.0), "down"))
    # Its seats.
    for r in range(HLR):
        v = LD[r + 1] - 1.1
        hs = [(aisle_x(a, v, "lower"), AWH + 0.6) for a in LA] + [(x, w + 0.8) for x, w in holes_at(r, v)]
        seat_row(side, v, lz(r), hs, "lower")

    # -- The balcony: its front (a white band over a cream wall up from the
    # walkway), the rows, aisles, the tunnels halfway up; the wall behind
    # its top up to the ceiling.
    BAND = BS["band"]  # (bottom, top) of the white band
    strip_s(CREAM, side, SS, UV0, lambda x: LZW, UV0, lambda x: BAND[0])
    strip_s(WHITE, side, SS, UV0, lambda x: BAND[0], UV0, lambda x: BAND[1])
    strip_s("trim", side, SS, UV0 - 0.02, lambda x: BAND[0] + 0.2, UV0 - 0.02, lambda x: BAND[0] + 0.7)
    # (Its top a parapet: the walkway behind it 3 ft down.)
    BWALK = BAND[1] - 3.0
    strip_s(WHITE, side, SS, UV0, lambda x: BAND[1], UV0 + 0.8, lambda x: BAND[1])
    strip_s(WHITE, side, SS, UV0 + 0.8, lambda x: BAND[1], UV0 + 0.8, lambda x: BWALK)
    strip_s("concrete", side, SS, UV0 + 0.8, lambda x: BWALK, UD_[0], lambda x: BWALK)
    strip_s("riser", side, SS, UD_[0], lambda x: BWALK, UD_[0], lambda x: UZ0)

    NOTCH = BS.get("notch")
    NOTCH = NOTCH if NOTCH and NOTCH["side"] == side else None

    def notch_x(v):
        # (NOTCH: between two aisles, from a row up, no rows - its x from,
        # to at v back: the aisles' sides.)
        i, j = NOTCH["aisles"]
        return aisle_x(BA[i], v, "upper") + AWH, aisle_x(BA[j], v, "upper") - AWH

    def bholes(r, v):
        hs = []
        if BVOM[0] <= r <= BVOM[1]:
            hs += [(aisle_x(BA[i], v, "upper"), 4.0) for i in BVOM[2]]
        if NOTCH and r >= NOTCH["row"]:
            a, b = notch_x(v)
            hs.append(((a + b) / 2, (b - a) / 2))
        return hs

    for r in range(UR_):
        vm = (UD_[r] + UD_[r + 1]) / 2
        for run in s_cuts(bholes(r, vm), vm):
            strip_s("tread", side, run, UD_[r], lambda x, r=r: UZ_[r], UD_[r + 1], lambda x, r=r: UZ_[r])
        if r + 1 < UR_:
            hs2 = bholes(r, UD_[r + 1]) + bholes(r + 1, UD_[r + 1])
            for run in s_cuts(hs2, UD_[r + 1]):
                strip_s("riser", side, run, UD_[r + 1], lambda x, r=r: UZ_[r], UD_[r + 1], lambda x, r=r: UZ_[r + 1])
    for a in BA:
        for r in range(UR_ - 1):
            if BVOM[0] - 1 <= r <= BVOM[1] and BA.index(a) in BVOM[2]:
                continue
            vm = UD_[r] + URD_ * 0.5 + 0.2
            x = aisle_x(a, vm, "upper")
            s0, s1 = (x - AWH - COURT_W / 2) / hw_of(vm), (x + AWH - COURT_W / 2) / hw_of(vm)
            zm = (UZ_[r] + UZ_[r + 1]) / 2
            strip_s(GREY, side, [s0, s1], vm, lambda _x: zm, UD_[r + 1], lambda _x: zm)
            strip_s(GREY, side, [s0, s1], vm, lambda _x: UZ_[r], vm, lambda _x: zm)
            # (A handrail down the middle: it is steep.)
            if r % 6 < 5:
                p0 = SG(side, *pt((x - COURT_W / 2) / hw_of(UD_[r] + 1.4), UD_[r] + 1.4), UZ_[r] + RAIL_H)
                p1 = SG(side, *pt((x - COURT_W / 2) / hw_of(UD_[r + 1] + 1.4), UD_[r + 1] + 1.4), UZ_[r + 1] + RAIL_H)
                VOM_RAILS.append((p0, p1, 0.07))
                if r % 6 == 0:
                    VOM_RAILS.append(((p0[0], p0[1], UZ_[r]), p0, 0.06))
    for i in BVOM[2]:
        r0, r1 = BVOM[0], BVOM[1] + 1
        v0, v1 = UD_[r0], UD_[r1]
        vb = v1 + 10.0
        x = aisle_x(BA[i], (v0 + v1) / 2, "upper")
        _, vv = pt((x - COURT_W / 2) / hw_of(v0), v0)
        dv = v0 - vv
        zf, zc = UZ_[r0 - 1], UZ_[r1] - 0.5
        xa, xb = x - 4.0, x + 4.0
        quad("tunnelFloor", [SG(side, xa, v0 - dv, zf), SG(side, xb, v0 - dv, zf), SG(side, xb, vb - dv, zf), SG(side, xa, vb - dv, zf)])
        quad("tunnelWall", [SG(side, xa, v1 - dv, zc), SG(side, xb, v1 - dv, zc), SG(side, xb, vb - dv, zc), SG(side, xa, vb - dv, zc)])
        quad("concourse", [SG(side, xa, vb - dv, zf), SG(side, xb, vb - dv, zf), SG(side, xb, vb - dv, zc), SG(side, xa, vb - dv, zc)])
        quad("riser", [SG(side, xa, v1 - dv, zc), SG(side, xb, v1 - dv, zc), SG(side, xb, v1 - dv, UZ_[r1]), SG(side, xa, v1 - dv, UZ_[r1])])
        for e in (xa, xb):
            prof = [(v0, zf)]
            for r in range(r0, r1):
                prof += [(UD_[r], UZ_[r] + 3.0), (UD_[r + 1], UZ_[r] + 3.0)]
            prof += [(v1, zc), (vb, zc), (vb, zf)]
            for (pa_, za), (pb_, zb) in zip(prof, prof[1:]):
                quad(GREY, [SG(side, e, pa_ - dv, zf), SG(side, e, pb_ - dv, zf), SG(side, e, pb_ - dv, zb), SG(side, e, pa_ - dv, za)])
        EXITS.append((*SG(side, x, v1 - dv + 0.45, 0)[:2], zc - 0.55, *SF(side, 0, -1)))
        PORTAL_LAMPS.append((SG(side, x, (v0 + vb) / 2 - dv, zc - 0.3), SG(side, x, (v0 + vb) / 2 - dv, zf), (2.0, 6.0), "down"))
    for r in range(UR_):
        v = UD_[r + 1] - 1.1
        hs = [(aisle_x(a, v, "upper"), AWH + 0.6) for a in BA] + [(x, w + 0.8) for x, w in bholes(r, v)]
        seat_row(side, v, UZ_[r], hs, "upper")
    # The top: a step up behind the last row, the wall up to the ceiling.
    VTOP = UD_[UR_]
    if NOTCH:
        # The notch at the top of the stand's middle (seat view 24): its
        # floor level with the last row under it, cream walls up each side
        # to the rows, at its back a booth's dark glass.
        r0 = NOTCH["row"]
        zf = UZ_[r0 - 1]
        vs = np.linspace(UD_[r0], VTOP, 13)
        for va, vb_ in zip(vs, vs[1:]):
            (xa0, xa1), (xb0, xb1) = notch_x(va), notch_x(vb_)
            pa0, pa1, pb0, pb1 = pt((xa0 - COURT_W / 2) / hw_of(va), va), pt((xa1 - COURT_W / 2) / hw_of(va), va), pt((xb0 - COURT_W / 2) / hw_of(vb_), vb_), pt((xb1 - COURT_W / 2) / hw_of(vb_), vb_)
            quad("concrete", [SG(side, *pa0, zf), SG(side, *pa1, zf), SG(side, *pb1, zf), SG(side, *pb0, zf)])
        for k in (0, 1):
            prof = [(UD_[r0], zf)]
            for r in range(r0, UR_):
                prof += [(UD_[r], UZ_[r] + 0.6), (UD_[r + 1], UZ_[r] + 0.6)]
            prof.append((VTOP, UTOP + 1.2))
            for (va, za), (vb_, zb) in zip(prof, prof[1:]):
                pa = pt((notch_x(va)[k] - COURT_W / 2) / hw_of(va), va)
                pb = pt((notch_x(vb_)[k] - COURT_W / 2) / hw_of(vb_), vb_)
                quad(CREAM, [SG(side, *pa, zf), SG(side, *pb, zf), SG(side, *pb, zb), SG(side, *pa, za)])
        xa, xb = notch_x(VTOP)
        sa, sb = (xa - COURT_W / 2) / hw_of(VTOP), (xb - COURT_W / 2) / hw_of(VTOP)
        ss_ = list(np.linspace(sa, sb, 9))
        strip_s(CREAM, side, ss_, VTOP, lambda x: zf, VTOP, lambda x: UTOP + 1.2)
        gw = (sb - sa) * 0.2
        strip_s("glass", side, [sa + gw, sb - gw], VTOP - 0.05, lambda x: zf + 1.5, VTOP - 0.05, lambda x: UTOP - 1.0)

    strip_s("riser", side, SS, VTOP, lambda x: UZ_[-1], VTOP, lambda x: UTOP + 1.2)
    strip_s("concrete", side, SS, VTOP, lambda x: UTOP + 1.2, VTOP + 5.0, lambda x: UTOP + 1.2)
    for a, b in zip(SS, SS[1:]):
        pa, pb = pt(a, VTOP + 5.0), pt(b, VTOP + 5.0)
        quad(CREAM, [SG(side, *pa, UTOP + 1.2), SG(side, *pb, UTOP + 1.2), SG(side, *pb, ceil_v(pb[1]) + 1.0), SG(side, *pa, ceil_v(pa[1]) + 1.0)])

    # -- Each end of the stand closed: a cream wall down its side, up from
    # the floor (the lower) and the walkway (the balcony), a little over
    # its rows.
    for sg in (-1, 1):
        prof = [(LD[0], 0.0)]
        for r in range(HLR):
            prof.append((LD[r + 1], lz(r)(COURT_W / 2 + sg * hw_of(LD[r + 1])) + 3.2))
        prof.append((UV0, LZW + 3.2))
        EDGE[(side, sg)] = [SG(side, *pt(sg, v_), z_) for v_, z_ in prof[1:]]
        for (va, za), (vb_, zb) in zip(prof, prof[1:]):
            xa_, ya_ = pt(sg, va)
            xb_, yb_ = pt(sg, vb_)
            quad(CREAM, [SG(side, xa_, ya_, 0), SG(side, xb_, yb_, 0), SG(side, xb_, yb_, zb), SG(side, xa_, ya_, za)])
        prof = [(UV0, LZW + 3.2), (UD_[0], BAND[1] + 3.2)]
        for r in range(UR_):
            prof.append((UD_[r + 1], UZ_[r] + 3.2))
        prof.append((VTOP + 5.0, UTOP + 4.4))
        EDGE[(side, sg)] += [SG(side, *pt(sg, v_), z_) for v_, z_ in prof[1:]]
        for (va, za), (vb_, zb) in zip(prof, prof[1:]):
            xa_, ya_ = pt(sg, va)
            xb_, yb_ = pt(sg, vb_)
            quad(CREAM, [SG(side, xa_, ya_, LZW), SG(side, xb_, yb_, LZW), SG(side, xb_, yb_, zb), SG(side, xa_, ya_, za)])

# ---------------- THE ENDS ----------------
E_ = HS["ENDS"]
EW0, ERN, EPD, ERISE, EZ0 = E_["front"], E_["rows"], E_["pitch"], E_["rise"], E_["z0"]
EWB = EW0 + ERN * EPD  # the top row's back
EZ = [EZ0 + r * ERISE for r in range(ERN)]
EZC = EZ[-1] + 1.0  # the walkway along the end
EWALL = E_["wall"]  # the end's wall (w)
EYS = E_["sides"]  # ((y at the front, at the back) of the far side, of the near)


def e_y(w, k):
    # The bleachers' side at w: the far one (k 0), the near (1).
    a, b = EYS[k]
    return _lerp(a, b, (w - EW0) / (EWB - EW0))


for end in ("L", "R"):
    fdir = (1.0, 0.0) if end == "L" else (-1.0, 0.0)
    holes = [(y, AWH) for y in E_["aisles"]]
    for r in range(ERN):
        wa, wb = EW0 + r * EPD, EW0 + (r + 1) * EPD
        z = EZ[r]
        zp = EZ[r - 1] if r else 0.0
        ya, yb = e_y(wb, 0), e_y(wb, 1)
        cuts = sorted({ya, yb} | {c for h in holes for c in (h[0] - h[1], h[0] + h[1])})
        for a, b in zip(cuts, cuts[1:]):
            aisle = any(abs((a + b) / 2 - h[0]) < h[1] for h in holes)
            if aisle:
                zm = (zp + z) / 2 if r else z / 2
                wm = (wa + wb) / 2
                quad(GREY, [EG(end, wa, a, zm), EG(end, wa, b, zm), EG(end, wm, b, zm), EG(end, wm, a, zm)])
                quad(GREY, [EG(end, wm, a, zm), EG(end, wm, b, zm), EG(end, wm, b, z), EG(end, wm, a, z)])
                quad(GREY, [EG(end, wm, a, z), EG(end, wm, b, z), EG(end, wb, b, z), EG(end, wb, a, z)])
                quad(GREY, [EG(end, wa, a, zp), EG(end, wa, b, zp), EG(end, wa, b, zm), EG(end, wa, a, zm)])
            else:
                quad("bleacher", [EG(end, wa, a, z), EG(end, wa, b, z), EG(end, wb, b, z), EG(end, wb, a, z)])
                quad(GREY, [EG(end, wa, a, zp), EG(end, wa, b, zp), EG(end, wa, b, z), EG(end, wa, a, z)])
                bench_plank(EG(end, wb - 0.8, a + 0.1, 0)[:2], EG(end, wb - 0.8, b - 0.1, 0)[:2], fdir, z + 1.45)
                n = int((b - a) / 1.6)
                for k in range(n):
                    y = a + (b - a) * (k + 0.5) / n
                    gx, gy, _ = EG(end, wb - 0.8, y, 0)
                    HALL_SEATS.append((gx, gy, z + 1.45, *fdir, "bench"))
        # (Its ends: grey, down to the floor.)
        for k, y in ((0, ya), (1, yb)):
            quad(GREY, [EG(end, wa, e_y(wa, k), 0), EG(end, wb, y, 0), EG(end, wb, y, z), EG(end, wa, e_y(wa, k), z)])
    # (Handrails down the aisles, and along the top.)
    for y, _ in holes:
        for r0 in range(0, ERN - 1, 5):
            rows = list(range(r0, min(r0 + 4, ERN - 1)))
            if len(rows) < 2:
                continue
            ps = [EG(end, EW0 + (r + 0.5) * EPD, y, EZ[r] + RAIL_H) for r in rows]
            for p, q_ in zip(ps, ps[1:]):
                VOM_RAILS.append((p, q_, 0.07))
            for p, r in ((ps[0], rows[0]), (ps[-1], rows[-1])):
                VOM_RAILS.append(((p[0], p[1], EZ[r]), p, 0.06))
    VOM_RAILS.append((EG(end, EWB - 0.3, e_y(EWB, 0), EZC + 3.4), EG(end, EWB - 0.3, e_y(EWB, 1), EZC + 3.4), 0.08))
    # The walkway along the end, behind the top row, out to the fins.
    yw0, yw1 = E_["walkY"]
    quad("concrete", [EG(end, EWB, yw0, EZC), EG(end, EWB, yw1, EZC), EG(end, EWALL, yw1, EZC), EG(end, EWALL, yw0, EZC)])
    quad(CREAM, [EG(end, EWB, e_y(EWB, 1), EZ[-1]), EG(end, EWB, e_y(EWB, 0), EZ[-1]), EG(end, EWB, e_y(EWB, 0), EZC), EG(end, EWB, e_y(EWB, 1), EZC)])
    MEZZ = E_.get("mezz") if end == E_.get("mezzEnd") else None
    if MEZZ:
        # The deck out over the walkway: glass under it (the rooms behind
        # lit), its white front a band of the school's color, its rows up to
        # the wall.
        my0, my1 = MEZZ["y"]
        mf, mz = MEZZ["front"], MEZZ["z"]
        quad("glass", [EG(end, MEZZ["glass"], my0, EZC), EG(end, MEZZ["glass"], my1, EZC), EG(end, MEZZ["glass"], my1, mz - 1.5), EG(end, MEZZ["glass"], my0, mz - 1.5)])
        for y in np.arange(my0, my1 + 0.01, 8.0):
            quad("mullion", [EG(end, MEZZ["glass"] - 0.05, y - 0.2, EZC), EG(end, MEZZ["glass"] - 0.05, y + 0.2, EZC), EG(end, MEZZ["glass"] - 0.05, y + 0.2, mz - 1.5), EG(end, MEZZ["glass"] - 0.05, y - 0.2, mz - 1.5)])
        quad("concourse", [EG(end, MEZZ["glass"] + 8, my0, EZC), EG(end, MEZZ["glass"] + 8, my1, EZC), EG(end, MEZZ["glass"] + 8, my1, mz - 1.5), EG(end, MEZZ["glass"] + 8, my0, mz - 1.5)])
        quad("suiteFloor", [EG(end, MEZZ["glass"], my0, EZC + 0.01), EG(end, MEZZ["glass"], my1, EZC + 0.01), EG(end, MEZZ["glass"] + 8, my1, EZC + 0.01), EG(end, MEZZ["glass"] + 8, my0, EZC + 0.01)])
        quad(CREAM, [EG(end, mf, my0, mz - 1.5), EG(end, mf, my1, mz - 1.5), EG(end, MEZZ["glass"] + 8, my1, mz - 1.5), EG(end, MEZZ["glass"] + 8, my0, mz - 1.5)])
        quad(WHITE, [EG(end, mf, my0, mz - 1.5), EG(end, mf, my1, mz - 1.5), EG(end, mf, my1, mz + 3.2), EG(end, mf, my0, mz + 3.2)])
        sy0, sy1 = MEZZ["sign"]
        quad("trim", [EG(end, mf - 0.05, sy0, mz - 1.1), EG(end, mf - 0.05, sy1, mz - 1.1), EG(end, mf - 0.05, sy1, mz + 1.0), EG(end, mf - 0.05, sy0, mz + 1.0)])
        for k in range(MEZZ["rows"]):
            wa, wb = mf + 1.0 + k * MEZZ["pitch"], mf + 1.0 + (k + 1) * MEZZ["pitch"]
            z = mz + k * MEZZ["rise"]
            quad("tread", [EG(end, wa, my0, z), EG(end, wa, my1, z), EG(end, wb, my1, z), EG(end, wb, my0, z)])
            quad("riser", [EG(end, wb, my0, z), EG(end, wb, my1, z), EG(end, wb, my1, z + MEZZ["rise"]), EG(end, wb, my0, z + MEZZ["rise"])])
            n = int((my1 - my0 - 1) / 1.75)
            for j in range(n):
                y = my0 + 0.5 + (my1 - my0 - 1) * (j + 0.5) / n
                gx, gy, _ = EG(end, wb - 1.1, y, 0)
                HALL_SEATS.append((gx, gy, z + 1.45, *fdir, "bal"))
            for y in (my0, my1):
                quad(CREAM, [EG(end, wa, y, mz - 1.5), EG(end, wb, y, mz - 1.5), EG(end, wb, y, z + 3.0), EG(end, wa, y, z + 3.0)])
        quad("concrete", [EG(end, mf, my0, mz), EG(end, mf, my1, mz), EG(end, mf + 1.0, my1, mz), EG(end, mf + 1.0, my0, mz)])
        VOM_RAILS.append((EG(end, mf + 0.3, my0, mz + 3.4), EG(end, mf + 0.3, my1, mz + 3.4), 0.06))
    # The end's wall: cream, up from the walkway to the ceiling; (STRIPES)
    # tall bands of the school's color along its foot at the other end.
    wy0, wy1 = E_["wallY"]
    _ys = np.linspace(wy0, wy1, max(1, round((wy1 - wy0) / 10.0)) + 1)
    for y0_, y1_ in zip(_ys, _ys[1:]):
        quad(CREAM, [EG(end, EWALL, y0_, EZC), EG(end, EWALL, y1_, EZC), EG(end, EWALL, y1_, EZC + 30), EG(end, EWALL, y0_, EZC + 30)])
        quad(CREAM, [EG(end, EWALL, y0_, EZC + 30), EG(end, EWALL, y1_, EZC + 30), EG(end, EWALL, y1_, ceil_y(y1_) + 1.0), EG(end, EWALL, y0_, ceil_y(y0_) + 1.0)])
        # (Its panels' joints.)
        if y0_ > wy0: quad("riser", [EG(end, EWALL - 0.03, y0_ - 0.08, EZC + 9), EG(end, EWALL - 0.03, y0_ + 0.08, EZC + 9), EG(end, EWALL - 0.03, y0_ + 0.08, HS["CEIL_LOW"]), EG(end, EWALL - 0.03, y0_ - 0.08, HS["CEIL_LOW"])])
    if E_.get("stripes") and end != E_.get("mezzEnd"):
        sz0, sz1 = EZC + 1.0, EZC + E_["stripes"]
        for y in np.arange(wy0 + 7.0, wy1 - 3.0, 9.0):
            quad("trim", [EG(end, EWALL - 0.05, y, sz0), EG(end, EWALL - 0.05, y + 4.0, sz0), EG(end, EWALL - 0.05, y + 4.0, sz1), EG(end, EWALL - 0.05, y, sz1)])
        EXITS.append((*EG(end, EWALL - 0.4, 25.0, 0)[:2], EZC + 8.0, *fdir))

    # -- THE FINS: from each stand's end down to the end - a sloped cream
    # wall from the line along the stand's last seats (its side wall's top,
    # up to the balcony's top corner) to the bleachers' side and up the
    # end's wall's edge.
    for side, k in (("far", 0), ("near", 1)):
        if side not in SIDES_BUILT:
            continue
        sg = -1 if end == "L" else 1
        x_, v_ = pt(sg, LD[0])
        top = [SG(side, x_, v_, lz(0)(x_) + 3.2)] + EDGE[(side, sg)]
        x_, v_ = pt(sg, UD_[UR_] + 5.0)
        top.append(SG(side, x_, v_, ceil_v(v_) + 1.0))
        bot = [EG(end, EWB, e_y(EWB, k), EZC)]
        bot += [EG(end, EWALL, e_y(EWB, k), z) for z in np.linspace(EZC, ceil_y(e_y(EWB, k)) + 1.0, 12)]
        # (The two edges walked together, each its share of its length.)
        def at(line, t):
            ln = [0.0]
            for a, b in zip(line, line[1:]):
                ln.append(ln[-1] + math.dist(a, b))
            s = t * ln[-1]
            for i in range(len(line) - 1):
                if s <= ln[i + 1] or i == len(line) - 2:
                    f = (s - ln[i]) / max(1e-9, ln[i + 1] - ln[i])
                    return tuple(_lerp(line[i][j], line[i + 1][j], min(1.0, f)) for j in range(3))

        # (Each of the top line's own pieces: its seam with the stand's end
        # wall exact.)
        tl = [0.0]
        for a, b in zip(top, top[1:]):
            tl.append(tl[-1] + math.dist(a, b))
        for i in range(len(top) - 1):
            a0, a1 = top[i], top[i + 1]
            b0, b1 = at(bot, tl[i] / tl[-1]), at(bot, tl[i + 1] / tl[-1])
            for j in range(3):
                u0, u1 = j / 3, (j + 1) / 3
                quad(CREAM, [tuple(_lerp(a0[c], b0[c], u0) for c in range(3)), tuple(_lerp(a1[c], b1[c], u0) for c in range(3)), tuple(_lerp(a1[c], b1[c], u1) for c in range(3)), tuple(_lerp(a0[c], b0[c], u1) for c in range(3))])
        # (Over its top edge, up to the ceiling.)
        p, q_ = top[-1], bot[-1]
        for i in range(12):
            c0 = tuple(_lerp(p[c], q_[c], i / 12) for c in range(3))
            c1 = tuple(_lerp(p[c], q_[c], (i + 1) / 12) for c in range(3))
            quad(CREAM, [c0, c1, (c1[0], c1[1], ceil_y(c1[1]) + 1.5), (c0[0], c0[1], ceil_y(c0[1]) + 1.5)])

# ---------------- THE FLOOR ----------------
# Hardwood out to the stands and the bleachers (the game's own floor laid
# over it round the court).
fx0, fx1 = -EW0 - 10, COURT_W + EW0 + 10
quad(WOOD, [(fx0, -LV0 - 4, -0.25), (fx1, -LV0 - 4, -0.25), (fx1, COURT_H + LV0 + 4, -0.25), (fx0, COURT_H + LV0 + 4, -0.25)])

# ---------------- THE CEILING ----------------
# Dark slats across the building (a shallow vault, highest over the court),
# light ribs across it every RIB ft; over each balcony's top, coffered and
# lower; a row of downlights along each balcony's top.
CL, CH_ = HS["CEIL_LOW"], HS["CEIL_HIGH"]
cy0, cy1 = -(UD_[UR_] + 5.0), COURT_H + UD_[UR_] + 5.0
cmid, chalf = (cy0 + cy1) / 2, (cy1 - cy0) / 2


def ceil_z(y):
    return CH_ - (CH_ - CL) * ((y - cmid) / chalf) ** 2


cxs = np.arange(-EWALL - 60.0, COURT_W + EWALL + 60.01, 12.0)
cys = np.linspace(cy0, cy1, 25)
for xa, xb in zip(cxs, cxs[1:]):
    for ya, yb in zip(cys, cys[1:]):
        quad("ceiling", [(xa, ya, ceil_z(ya)), (xb, ya, ceil_z(ya)), (xb, yb, ceil_z(yb)), (xa, yb, ceil_z(yb))])
RIB = HS.get("RIB", 6.0)
for x in np.arange(-EWALL - 60.0, COURT_W + EWALL + 60.01, RIB):
    for ya, yb in zip(cys, cys[1:]):
        za, zb = ceil_z(ya), ceil_z(yb)
        quad(CREAM, [(x - 0.35, ya, za - 1.2), (x + 0.35, ya, za - 1.2), (x + 0.35, yb, zb - 1.2), (x - 0.35, yb, zb - 1.2)])
        for sx in (-0.35, 0.35):
            quad(CREAM, [(x + sx, ya, za), (x + sx, yb, zb), (x + sx, yb, zb - 1.2), (x + sx, ya, za - 1.2)])
for side in SIDES_BUILT:
    # Coffers: beams along the stand over the balcony's last rows.
    for v in np.arange(UD_[UR_] + 5.0, UD_[0] + 14.0, -12.0):
        y = SG(side, 0, v, 0)[1]
        z = ceil_z(y) - 1.0
        quad(CREAM, [(-EWALL - 30, y, z - 1.5), (COURT_W + EWALL + 30, y, z - 1.5), (COURT_W + EWALL + 30, y, z + 1.0), (-EWALL - 30, y, z + 1.0)])
    # The downlights along the top, and their light.
    v = UD_[UR_] - 3.0
    for s in np.linspace(-0.95, 0.95, 40):
        x, vv = pt(s, v)
        gx, gy, _ = SG(side, x, vv, 0)
        z = ceil_z(gy) - 1.3
        quad("fixture", [(gx - 0.5, gy - 0.5, z), (gx + 0.5, gy - 0.5, z), (gx + 0.5, gy + 0.5, z), (gx - 0.5, gy + 0.5, z)])
    for s in np.linspace(-0.9, 0.9, 12):
        x, vv = pt(s, v)
        gx, gy, _ = SG(side, x, vv, 0)
        SUITE_LAMPS.append((gx, gy, ceil_z(gy) - 2.0, 1.0, None))

# ---------------- THE RING ----------------
# Over the court, hung from the ceiling, in place of bowl.py's catwalk: a
# great black ring of lights (RING: half its length a, half its width b, a
# rounded oblong; its bottom z, its face h ft deep), the lamps in rows under
# it, the court lights among them (HALL_LIGHTS, bowl.py's LIGHTS).
RG = HS["RING"]
RA, RB_, RZ, RH = RG["a"], RG["b"], RG["z"], RG["h"]
RN = RG.get("n", 3.0)


def ring_pt(t, k=1.0):
    c, s_ = math.cos(t), math.sin(t)
    return (COURT_W / 2 + k * RA * math.copysign(abs(c) ** (2 / RN), c), COURT_H / 2 + k * RB_ * math.copysign(abs(s_) ** (2 / RN), s_))


RT = np.linspace(0, 2 * math.pi, 97)
for t0, t1 in zip(RT, RT[1:]):
    (xa, ya), (xb, yb) = ring_pt(t0), ring_pt(t1)
    quad("black", [(xa, ya, RZ), (xb, yb, RZ), (xb, yb, RZ + RH), (xa, ya, RZ + RH)])
    for k0, k1 in ((0.0, 0.55), (0.55, 0.8), (0.8, 1.0)):
        (pa, qa), (pb, qb) = ring_pt(t0, k0), ring_pt(t1, k0)
        (ra, sa), (rb, sb) = ring_pt(t0, k1), ring_pt(t1, k1)
        quad("black", [(pa, qa, RZ + 0.6), (pb, qb, RZ + 0.6), (rb, sb, RZ + 0.6), (ra, sa, RZ + 0.6)])
        quad("black", [(pa, qa, RZ + RH), (pb, qb, RZ + RH), (rb, sb, RZ + RH), (ra, sa, RZ + RH)])
HALL_LIGHTS = []
for k, gap, lit in ((0.93, 7.0, False), (0.8, 9.0, True), (0.62, 9.0, True), (0.42, 9.0, False)):
    pts_ = [ring_pt(t, k) for t in np.linspace(0, 2 * math.pi, 400)]
    ln = np.concatenate([[0.0], np.cumsum([math.dist(a, b) for a, b in zip(pts_, pts_[1:])])])
    n = int(ln[-1] / gap)
    for j in range(n):
        sft = (j + 0.5) * ln[-1] / n
        i = int(np.searchsorted(ln, sft)) - 1
        x, y = pts_[max(0, i)]
        quad("fixture", [(x - 0.6, y - 0.6, RZ + 0.55), (x + 0.6, y - 0.6, RZ + 0.55), (x + 0.6, y + 0.6, RZ + 0.55), (x - 0.6, y + 0.6, RZ + 0.55)])
        if lit:
            HALL_LIGHTS.append((x, y, RZ - 0.6))
# (Hung by cables from the ceiling.)
for t in np.linspace(0, 2 * math.pi, 9)[:-1] + math.pi / 8:
    x, y = ring_pt(t, 0.9)
    for dx_, dy_ in ((0.12, 0.0), (0.0, 0.12)):
        quad("steel", [(x - dx_, y - dy_, RZ + RH), (x + dx_, y + dy_, RZ + RH), (x + dx_, y + dy_, ceil_z(y)), (x - dx_, y - dy_, ceil_z(y))])

# ---------------- FOR bowl.py ----------------
# The anchors the game lays things by (see bowlData.ts ANCHORS): the floor's
# edge (the ends' bleachers past the game's own floor: x0 past it), the
# balcony's white band as the ribbon (the score on it), the balcony, the
# ceiling.
X0, X1 = -EW0 - 2.5, COURT_W + EW0 + 2.5
ZROOF = CH_
_band = (BS["band"][0] + 0.5, BS["band"][1] - 0.8)
HALL_ANCHORS = [X0, X1, Y0, Y1, RC, UV0 - 12.0, *_band, *_band, UZ0, UTOP, UD_[UR_] - 12.0, ZROOF, CZ_HALL, EWALL]
print("hall: lower top", round(LZ[-1], 1), "balcony", round(UZ0, 1), round(UTOP, 1), "at", round(UD_[UR_], 1), "ceiling", CL, CH_)
