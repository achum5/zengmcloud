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
#   Out on the flats of a building of flats (bowl.py's FACETS) a station is
# where it says it is at the distance out it's asked for, and what runs back
# from it - an aisle, a way in - runs square to its flat, not out along the
# corner's fan. A third entry in a station, the D it was measured at.
# A fourth, there: so many feet on from it toward the side, along the flat it
# is on.
#   ("P", 104.8, 53.0), on flats and round an oval: a point on the plan, so many feet along the
# court and across it from the middle of the floor, whichever quarter's.
# (("P", x, y, None) in late and short: that side of it goes out along the
# plan's bend, not square to the rows.)
#   A station that isn't in the same place in every quarter: {"fl": station,
# ..., "else": station}.
#   ("F", 12): along a corner's middle flat, 12 ft from its middle toward the
# side (less than 0: toward the end).
#   ("R", 140, 89): so many feet round the bowl from the side's middle toward
# the end's, measured along the ring that far out.
#   Round an oval (bowl.py's OVAL), one more: ("A", 50), the way out from the
# floor there, in degrees from the way a side's middle faces (0) to an end's
# (90) - the same however far out it is. ("S" and "E" at the D of their third
# entry, 60 without one.)
# A SPAN: ("side", st) both sides, from st at their left to st at their
# right; ("end", st) the ends alike; ("ring",) all round; a third entry the
# one it is ("far", "near", "left", "right"). ("corner", a, b) from one
# station to another in every quarter (or the quarters after them); ("at",
# st, ft) so many feet each side of a station; ("from", quarter, st,
# quarter, st) from the one on along the path to the other.
#
# A part (a deck, a strip, a room run, a slant, a wall, posts, columns,
# lamps) may have a "bow": [(st, ft), ...], how much further out it is at each
# station than its D says, alike in every quarter and in between them in turn:
# an upper deck whose rows go straighter past the corners than the ones under
# it (State Farm Arena's).
#   Or a "plan" in its place, for one whose flats are its own (Delta Center's
# upper deck, the terraces at its end): {"D": 101.0, "at": [(x, y), ...]}, the
# line it follows that far out - feet along the court and across it from the
# middle of the floor, from the side's middle to the end's - every other D of
# the part measured from that line, its stations out there with it.
#
# THE PARTS
#   decks: rows of seats. span; front (D), rows, rd (depth), z0 (the first
#     row's tread), rise (first, more each; rises [(from row, rise), ...] in
#     its place where it steps up in more than one pitch; rds [(from row,
#     depth), ...] likewise where its rows are not all as deep, rows counted from
#     0); edge [(D, st), ...] where its
#     ends are at each distance out (its span's own st left out) - a corner's
#     has two, its span's first and its second: [(D, st, st), ...]; or
#     {"lines": [its first end's, its second's]}, each a line on the plan,
#     [(x, y), ...] as "P" (or {quarter: line}), that its ends keep to row by
#     row; aisles
#     [st, or [(D, st), ...] for one that isn't square to the rows; {"at":
#     one of those, "only": quarters}; {"line": [(x, y), (x, y)]}: straight
#     from one point on the plan to another, as "P"; its own rows (from, to),
#     its own w, ft]; kind
#     (the seats'; kinds [(span, first row, last, kind)] some of them
#     another ("none": no seats there); paint [(kind, [(quarter, st, from row, to row), ...])] another
#     between two lines drawn over the rows, from point to point round it;
#     mix {kind: [(kind, share), ...]} seats of that kind each one of these by
#     chance: the Smoothie King Center's, of many colors; a share (first row's,
#     last row's) goes from the one to the other on the way up),
#     checks {kind: (kind, another, n)} seats of that kind n of the one and n of
#     the other in turn along each row, the next row the other way round,
#     aisleKind: the chair beside an aisle's, at each end of a row, where it
#     is another kind;
#     handrails: False, none up its aisles; "loops": short ones, a post and a
#     loop each;
#     seatW (ft); pad: how far its ends its seats keep (0.6; a pair: its first
#     end, its last; None: another deck's rows go right on there); sit: how far a seat's middle is in front of its row's back
#     (1.1; less than 0: behind it, on the edge of the row over it, as a bench
#     along that one's front is); z0 0: its first row is the floor itself, its
#     bench at the back of it; stepMats [(from row, step, riser), ...] its aisles'
#     steps, where they change on the way up; stepFace: their uprights, if
#     not the same; stepEdge: a painted strip along each one's edge;
#     smooth: its slanted ends' walls close all that a row reaches out past the
#     one before it: no front of its own there;
#     stepLow: False, no more than the one step on each row, its
#     own floor before it; gaps [(span)] no rows there;
#     (on flats a span whose stations have a third entry keeps square to the
#     rows, here and in short and late);
#     short [(span, rows)] fewer rows there; late [(span, rows)] none there
#     but from that row back; cuts [{q, rows (from, to), a, b:
#     [(D, st), ...]}] no rows between two lines, a the first along the path
#     (a corner's way out to the floor; open: how high the wall behind it
#     starts, the way on in under it; or {q: (first quarter, second), rows,
#     lines: (line, line)}: from one line on the plan in the one quarter on
#     along the path to another in the other); unrailed [span, ...]: none of its rail
#     there, another deck's rows right before it; wall (its front's and ends'
#     material, foot: their bottom, lip: how far over the first row; jut:
#     (material, lip) where a row further back runs on past the ones in front
#     of it; ends [(from D, material - a pair: its left
#     end's and its right one's; {"side": material}, only the one toward the
#     side's middle, "end" the other - or None, how far over the row)]); on: the floor
#     its rows and aisles go on up to, a deck's right behind it;
#     ways [ways in]; pens [wheelchair rows].
#   ways: a way in cut into a deck: at (st), w, rows (from, to), side: which
#     of its walls is in the deck's accent (+1 the far one along the path, -1
#     the near one, 0 both), stairs: (-1, 1) which sides have steps up beside
#     it; lit: its sign a lit board, of this material; h0, h1: how far its walls
#     stand over the rows beside it, at its mouth and at its back (hb: at its
#     back, on flats); rail: how high one
#     up along the top of each of them is (round a corner's or a side's, not on
#     flats); square: round a corner too its walls run straight back, as wide at
#     its mouth as at its back (McKale Center's), through: it goes on through
#     these rows into the way behind them, no head to it here; foot: its
#     floor, where that is lower than the deck's first row; exit: False, no
#     lit exit sign over it (its own board is there; signMat, endMat: its sign's
#     material, that of the wall at its far end; accent, wayMat: its walls',
#     inside and out, if not the deck's; outMat: round a corner's or a side's, not
#     on flats, the outside and the top of them; face (on flats): the way it runs back,
#     in degrees from a side's, where the flat it is on is a short one); low (on
#     flats): the side, +1 or -1 as side has it, whose wall goes no higher than
#     the rows beside it; cap (on flats): (material, ft) along the top of its
#     walls and so far down their insides; wash: (color, power)
#     of a light at its head, down over the walls of it.
#   pens: a row for wheelchairs between two ways: from, to (st), rows, wall;
#     z: up on a platform instead, its floor so high, its chairs along the
#     rail at its front (bare: only its floor and front, a landing).
#   strips: a section laid along a span: mat, pts [(D, z), ...]; period: a
#     ribbon board; spots (ft): small lamps let into it (a ceiling), so far
#     apart, a row down the middle of each of its pieces; ends: the material
#     that closes its two ends, in the shape of its section or of endPts.
#   rooms: a run of open boxes: span, D (front, back), z (floor, ceiling),
#     every (ft), gaps [span, ...] none there (a way through between two),
#     cheek [(D, z), ...] what each run's end walls are out in front of it,
#     rows (of seats in front), mats, glow (the materials, in
#     turn, of a bar of light down each wall's front), lit (how bright its
#     lamp), cove (how bright what lights its ceiling), lamps (how many
#     along it: a long one's).
#   posts: upright pieces at stations: at, D, z, half (along, out), mat.
#   blocks: seats on the floor: at (x, y) the middle of the front row's
#     front, face (degrees: 0 toward +x, 90 toward +y), w, rows, pitch, z0,
#     rise, ends [(back, from, to), ...] where its rows start and stop along
#     it, so far back (in place of w), aisles (from the middle), aisleW, within (none of it further out
#     than this D: its rows cut to the stands' curve behind it), open
#     [(rows, from, to), ...] none there, mid [(back, half), ...] (with
#     within) nothing of it so far each way from its middle at each distance
#     back: two stands with a floor between them; panel (a low front before each
#     row, or the first panelRows), kind (None: no seats, only the steps;
#     "stood": places to stand, no seats),
#     seatW (as a deck's), mix (as a deck's), stepMat (its aisles' floors),
#     stepEdge (bent: a painted strip along each of their fronts),
#     mats (its floors', its fronts'), rail (ft, material, so
#     far back if not all the way: down each side), foot (what its steps
#     stand on, if not the floor), deep (ft: its rows only so thick, open
#     underneath).
#     bent: one turned round at its sides (Scotiabank Arena's pulled-out rows
#     behind the baskets): front, back [(along, back), ...] how its first
#     row's front and its last row's back run from the middle out, alike both
#     ways, each row between them in turn; edge [(row, along), ...] how far
#     out each goes; rises [(from row, rise), ...]; aisles [[(row, along),
#     ...], ...] (or {"at": those, "way": +1 or -1}: on that side of its
#     middle alone, +1 to its left as it looks); kinds [(from row, kind),
#     ...]; side: its sides' material; smooth: its seats go on past the bends
#     of its rows, from aisle to aisle; mid: half as wide as the walk left
#     open through the middle of it; lean: its middle goes so many feet to the
#     side for each one back; tilt: its first row's floor that much higher for each foot
#     along it (+1's way), its last one's level, those between in turn (the Omni's
#     corners).
#   ports (on flats): a way in behind rows that stop short of it, a building
#     of its own between the stairs - pale blocks each side of an opening, a
#     beam over it (Target Center's): at, only; D (its floor's front, its
#     mouth, how far in), w, z (floor, head), half: how far out each side its
#     beam goes, top: the beam's; roof [(D, z), ...] from the beam on back;
#     blocks [(from, to, D, D, foot, top), ...] ft from its middle, both ways;
#     sign (from its middle: from, to, z, z): a lit board set in the beam;
#     cheeks [(D, z, z), ...] a wall down each side of all of it, foot and
#     top; rail (its material, ft): along the beam's front; chairs: loose
#     ones along its front at this D; mat; back: what its far end is of;
#     lit: the lamp in it (0: none).
#   columns: round ones at stations: at, D, z (foot, head), r (or its foot's
#     and head's), mat; seams (ft: a dark joint round it that far apart), n (how
#     many sides).
#   walls: a wall across the rows at a station: at, pts [(D, z), ...], mat;
#     thick: how many feet, where it is seen from both sides.
#   slants: an upright from one (st, D) to another: from, to, z (or a z at
#     each end), mat; thick (ft: two faces of it, its top and ends between
#     them); rail on it (ft; railMat: its material, here and on a
#     deck's or a strip's).
#   boxes: x, y, z (from, to), mat.
#   panels: a flat piece anywhere: mat, pts [(x, y, z), ...], out (the way it
#     is seen from).
#   cables: a line anywhere: mat, line [(x, y, z), ...], r (how thick).
#   hung: a run of seats hung from the roof (a bridge over the stands): line
#     [(x, y), ...] its front on the plan, side (+1 its back is to the left
#     of the way it goes seen with y toward the near side, -1 to the right);
#     sect [(mat, [(feet back, z), ...]), ...] what it's built of, rows
#     [(feet back, z), ...] of seats (gaps [ft along, ...] its aisles), rail
#     [(feet back, z, ft), ...], hangers {"at": [feet back], "every": ft,
#     "z": their foot, "top": their head, if not the roof's own}, fins {"every": ft, "mat", "pts": [(feet back, z),
#     ...]} walls across it.
#   rounds: a round one on the floor (a bar): at (x, y), r, z (from, to), mat,
#     top [(mat, r), ...] its top, one ring in another; foot: it hangs, its
#     underside seen.
#   lamps: a lamp at stations (a bar's, a wall lit from in front): at, D, z,
#     lit (its share of a suite's).
#   For all of it: railMat, railTop (its rails), stepLights: False, none on
#     its steps, aisleW, bends.
import math
import random

QUARTERS = ("fl", "fr", "nl", "nr")


class _Line(list):
    # An aisle: its u at each distance out, the rows it runs through, how wide.
    def __init__(self, pts, rows, w):
        super().__init__(pts)
        self.rows = rows
        self.w = w


def build(k, spec):
    """Build spec's parts with bowl.py's own tools (k: its names). What it
    gives back is for the rest of bowl.py: the seats, the lamps."""
    P, L, band, acc, side_poly = k["P"], k["L"], k["band"], k["acc"], k["side_poly"]
    face, box, pipe, feet_to_u = k["face"], k["box"], k["pipe"], k["feet_to_u"]
    corner_us, SEG_U, cut = k["corner_us"], k["SEG_U"], k["cut"]
    CORNERS = k["CORNERS"]
    SB = k["Y0"] * -1.0
    CY = k["CY"]
    AW = spec.get("aisleW", 3.6)
    # (Its rails: the roof's steel, unless another - railMat.)
    RAILS = spec.get("railMat", "steel")
    # (A hand rail's pipe, an inch or two through: three sides are round enough.)
    RAIL_N = 3
    # (Their top bar another's, a plank so wide and deep - railTop: (material,
    # w, h).)
    RAIL_TOP = spec.get("railTop")
    seats, exits, lamps, portal_lamps = [], [], [], []
    d_ = lambda D: D - SB

    # ---- Stations ----
    # The way the path goes: the far side left to right, the right end far to
    # near, the near side right to left, the left end near to far.
    CI = {"fr": 0, "nr": 1, "nl": 2, "fl": 3}

    FLATS = k["FACETS"]
    SEGS, RC = k["SEGS"], k["RC"]
    SEGS_A_CORNER = len(SEGS) // 4  # (a straight, then its corner's bends and flats)
    OVAL = k["OVAL"]

    # (The part being built's own line, if it has one - "plan": how much
    # further out than the path it is at u, for a D of its own - and that D of
    # a point on the plan.)
    PLAN = [None]
    PLAN_D = [None]
    PLAN_AT = [0.0]

    def lateral(u, D):
        # (Out on a flat: which straight u is on at D, or the bend's half next
        # to it, and how far along it from its start.)
        u = u % L
        if PLAN[0]:
            D += PLAN[0](u, d_(D))
        n = len(SEGS)
        for i, s in enumerate(SEGS):
            t = u - SEG_U[i]
            if t <= s[1] or i == n - 1:
                break
        if s[0] == "line":
            return i, t
        th, r = s[1] / RC, RC + d_(D)
        if t / RC < th / 2:
            return i - 1, SEGS[i - 1][1] + r * math.tan(t / RC)
        return (i + 1) % n, -r * math.tan(th - t / RC)

    def along(i, t, D, on=False):
        u = along_path(i, t, D, on)
        if PLAN[0]:
            for _ in range(5):
                u = along_path(i, t, D + PLAN[0](u, d_(D)), on)
        return u

    def along_path(i, t, D, on=False):
        # (And back: the u at D so far along straight i, on past its ends as
        # far as the flat goes; on: and then the rest of it along the next.)
        ln, r = SEGS[i][1], RC + d_(D)
        over = max(-t, t - ln, 0.0)
        if not over:
            return (SEG_U[i] + t) % L
        j = (i + (1 if t > 0 else -1)) % len(SEGS)
        half = r * math.tan(SEGS[j][1] / RC / 2)
        if on and over > half and SEGS[j][0] != "line":
            k_ = (j + (1 if t > 0 else -1)) % len(SEGS)
            v = over - 2 * half
            v = v if v < 0 else min(v, SEGS[k_][1])
            return along(k_, v if t > 0 else SEGS[k_][1] - v, D)
        a = min(math.atan(over / max(1.0, r)), SEGS[j][1] / RC / 2) * RC
        return (SEG_U[i] + ln + a if t > 0 else SEG_U[i] - a) % L

    def sq(u, Da, Db):
        # The u at Db square to the rows from u at Da.
        if Da == Db or not (FLATS or PLAN[0]):
            return u
        if PLAN[0]:
            return feet_on(u, Da, 0.0, Db - Da)
        v = along(*lateral(u, Da), Db)
        return u + ((v - u + L / 2) % L - L / 2)

    def ring_at(q, v, D):
        # The u so many feet on from the side's middle toward the end's, round
        # the ring of flats as far out as D.
        on = 1 if q in ("fr", "nl") else -1
        n = len(SEGS)
        i = SEG_U.index(k["SIDE_U"]["far" if q[0] == "f" else "near"])
        past = lambda j: (RC + d_(D)) * math.tan(SEGS[j % n][1] / RC / 2)
        t = SEGS[i][1] / 2
        room = t + past(i + on)
        while v > room:
            v -= room
            i = (i + 2 * on) % n
            t = -past(i - 1) if on > 0 else SEGS[i][1] + past(i + 1)
            room = SEGS[i][1] + past(i - 1) + past(i + 1)
        return along(i, t + on * v, D)

    def under(px, py):
        # The u through a point of the plan, how far out from the path it is.
        if OVAL:
            # (On the arc it lies out from.)
            for i, (_, ln, ((cx, cy), a0), r) in enumerate(SEGS):
                t = (math.atan2(py - cy, px - cx) - a0 + 1e-9) % (2 * math.pi) - 1e-9
                if t * r <= ln + 1e-6:
                    return (SEG_U[i] + t * r) % L, math.hypot(px - cx, py - cy) - r + SB
        out = None
        for i, s in enumerate(SEGS):
            if s[0] == "line":
                (ax, ay), (dx, dy) = s[2]
                d = (px - ax) * dy - (py - ay) * dx
                if out is None or d > out[0]:
                    out = (d, i, (px - ax) * dx + (py - ay) * dy)
        D = out[0] + SB
        return along_path(out[1], out[2], D), D

    def on_plan(q, x, y):
        # A point on the plan ("P"): the u through it, how far out it is.
        u, D = under(k["COURT_W"] / 2 + (x if q[1] == "r" else -x), CY + (y if q[0] == "n" else -y))
        return u, PLAN_D[0](abs(x), abs(y)) if PLAN[0] else D

    def outward(u, d):
        # The way out from the floor there: the path's, or square to the
        # part's own line.
        (_, _), (nx, ny), _ = k["base"](u)
        if not PLAN[0]:
            return nx, ny
        (ax, ay, _), (bx, by, _) = P(u - 0.02, d, 0), P(u + 0.02, d, 0)
        tx, ty = bx - ax, by - ay
        s = (1 if tx * ny - ty * nx > 0 else -1) / max(1e-9, math.hypot(tx, ty))
        return -ty * s, tx * s

    def feet_on(u, D, along_, out):
        # The u of a point so many feet from the one at u, D, for a part with
        # a line of its own: along its row (on the way the path goes), out.
        x, y, _ = P(u, d_(D), 0)
        nx, ny = outward(u, d_(D))
        (ax, ay), (cx, cy) = k["base"](u % L)[0], k["base"]((u + 0.05) % L)[0]
        s = 1 if (cx - ax) * -ny + (cy - ay) * nx > 0 else -1
        v = under(x - ny * s * along_ + nx * out, y + nx * s * along_ + ny * out)[0]
        return u + ((v - u + L / 2) % L - L / 2)

    def on_line(q, pts, D):
        # Where a straight line on the plan crosses the row so far out.
        (x0, y0), (x1, y1) = pts
        a, b = -1.0, 2.0
        for _ in range(40):
            m = (a + b) / 2
            if on_plan(q, x0 + (x1 - x0) * m, y0 + (y1 - y0) * m)[1] < D:
                a = m
            else:
                b = m
        return on_plan(q, x0 + (x1 - x0) * a, y0 + (y1 - y0) * a)[0]

    def on_path_of(q, pts, D):
        # The same for a line with bends in it (its points further and further
        # out), or one of its own in each quarter.
        pts = pts[q] if isinstance(pts, dict) else pts
        for pair in zip(pts, pts[1:]):
            if on_plan(q, *pair[1])[1] >= D:
                break
        return on_line(q, pair, D)

    def at(q, st, D=None):
        if isinstance(st, dict):
            st = st[q] if q in st else st["else"]
        if st[0] == "P":
            u, Dp = on_plan(q, st[1], st[2])
            return u if D is None else sq(u, Dp, D)
        if len(st) > 3:
            # (So many feet on from it along its flat, toward the side.)
            u = at(q, st[:3], st[2])
            s = -1 if q in ("fr", "nl") else 1
            i, t = lateral(u + 1e-3 * s * (1 if st[3] > 0 else -1), st[2])
            u = along(i, t + s * st[3], st[2])
            return u if D is None else sq(u, st[2], D)
        kind, v = st[0], float(st[1])
        if PLAN[0] and kind in "SE":
            # (On its own line, so far from the side's or the end's middle.)
            De = D if D is not None else st[2] if len(st) > 2 else PLAN_AT[0]
            a, b = 0.0, 400.0
            for _ in range(40):
                m = (a + b) / 2
                a, b = (m, b) if PLAN_D[0](*((v, m) if kind == "S" else (m, v))) < De else (a, m)
            return on_plan(q, v, a)[0] if kind == "S" else on_plan(q, a, v)[0]
        if kind == "R":
            u = ring_at(q, v, st[2])
            return u if D is None else sq(u, st[2], D)
        left = q[1] == "l"
        far = q[0] == "f"
        if OVAL:
            i = {"S": 0 if far else 2, "E": 3 if left else 1}.get(kind)
            if i is not None:
                # (Which way the path goes along it.)
                s = 1 if (left != far if kind == "S" else left == far) else -1
                return k["oval_u"](i, s * v, d_(st[2] if len(st) > 2 else 60.0))
            if kind == "C":
                raise SystemExit("an OVAL has no corners: stations A, S and E")
            # (The way it faces, round the way the path goes: 0 the right
            # end's middle, 90 the near side's.)
            a = math.radians({"nr": 90.0 - v, "fr": v - 90.0, "fl": -90.0 - v, "nl": 90.0 + v}[q])
            for i, sg in enumerate(SEGS):
                t = (a - sg[2][1] + 1e-9) % (2 * math.pi) - 1e-9
                if t * sg[3] <= sg[1] + 1e-6:
                    return SEG_U[i] + t * sg[3]
        if FLATS:
            D = D if D is not None else st[2] if len(st) > 2 else 60.0
            if kind == "C":
                c0, cl = CORNERS[CI[q]]
                u = c0 + cl * ((90.0 - v) / 90.0 if q in ("fr", "nl") else v / 90.0)
                return sq(u, st[2], D) if len(st) > 2 else u
            if kind == "F":
                a = SEG_U.index(k["SIDE_U"][{"fr": "far", "nr": "right", "nl": "near", "fl": "left"}[q]])
                i = a + SEGS_A_CORNER // 2
                return along(i, SEGS[i][1] / 2 + (v if q in ("fl", "nr") else -v), D)
            i = {"S": k["SIDE_U"]["far" if far else "near"], "E": k["SIDE_U"]["left" if left else "right"]}[kind]
            i = SEG_U.index(i)
            # (Which way the path goes along it.)
            s = {"S": 1 if (left != far) else -1, "E": 1 if (left != far) else -1}[kind]
            if kind == "E":
                s = 1 if far == left else -1
            return along(i, SEGS[i][1] / 2 + s * v, D)
        if kind == "S":
            x = k["COURT_W"] / 2 + (-v if left else v)
            return k["u_of_x_far"](x) if far else k["u_of_x_near"](x)
        if kind == "E":
            y = CY + (-v if far else v)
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
        if span[0] == "from":
            # (Any of the quarters may be in it: what is out past its ends
            # is left out by where it is.)
            return ["ring"]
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
            # (So wide where the station is told off, if it says how far out.)
            # (A point on the plan says it after the two that place it.)
            D = (span[1][3] or 60.0 if len(span[1]) > 3 else span[1][2]) if span[1][0] == "P" else span[1][2] if len(span[1]) > 2 else 60.0
            return [(c - h, c + h) for c, h in (about(u, d_(D), span[2]) for u in us)]
        out = []
        for r in regions(span):
            if r == "ring":
                out.append((0.0, L))
            else:
                a, b = SIDES[r]
                out.append(between(at(a, st or span[1]), at(b, st or span[1])))
        return out

    BENDS = sorted({c + j * L for c in list(corner_us()) + list(SEG_U) for j in (-1, 0, 1, 2)})

    # (Runs in pieces so long at most: round flats (FACETS) twice as long,
    # their bends the only turns in them.)
    # (Round an oval its bends are as many as it needs.)
    STEP = 18.0 if FLATS else 60.0 if OVAL else 9.0

    PLAN_BENDS, PLAN_BENDS_AT = [()], [None]

    def us_of(ua, ub, step=STEP):
        # (Round an oval a part with a line of its own bends where that does, nowhere else;
        # its seats are spaced along it piece by piece of the path's.)
        pts = {ua, ub} | {c for c in (*(() if OVAL and PLAN[0] and step > 2.0 else BENDS), *PLAN_BENDS[0]) if ua + 1e-6 < c < ub - 1e-6}
        pts = sorted(pts)
        out = []
        for a, b in zip(pts, pts[1:]):
            n = max(1, int(math.ceil((b - a) / step)))
            out += [a + (b - a) * j / n for j in range(n)]
        return out + [pts[-1]]

    def wrap(holes):
        return [(c + j * L, hw) for c, hw in holes for j in (-2, -1, 0, 1, 2)]

    def wider(u, hu, De, more):
        # A stretch, so many feet more at each end - each measured there (by a
        # bend, a foot at one end of it can be ten times as much of u as at
        # the other).
        if not spec.get("bends"):
            return u, hu + feet_to_u(u, d_(De), more)
        a, b = (c + s * h for s, (c, h) in ((s, about(u + s * hu, d_(De), more)) for s in (-1, 1)))
        return (a + b) / 2, (b - a) / 2

    def runs(ua, ub, holes, step=STEP):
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

    def about(u, d, half):
        # So many feet each side of u, that far out: its middle and half its
        # width in u - where a bend starts in it too (a foot along a straight
        # is one of u, round a tight corner far out a small part of one). For a
        # plan that asks for it (DECKS "bends"): the ones from before were set
        # by eye without.
        if PLAN[0]:
            a, b = (feet_on(u, d + SB, v, 0.0) for v in (-half, half))
            return (a + b) / 2, (b - a) / 2
        if FLATS and spec.get("bends"):
            # (Feet along its flat, on past a bend too.)
            i, t = lateral(u, d + SB)
            a, b = (along(i, t + v, d + SB, True) for v in (-half, half))
            a, b = (u + ((v - u + L / 2) % L - L / 2) for v in (a, b))
            return (a + b) / 2, (b - a) / 2
        if FLATS or OVAL or not spec.get("bends"):
            return u, feet_to_u(u, d, half)
        out = []
        for way_ in (-1, 1):
            v, left = u, half
            for _ in range(4):
                w = v % L
                i = max(j for j in range(len(SEGS)) if SEG_U[j] <= w + 1e-9 or not j)
                if way_ < 0 and i and w - SEG_U[i] < 1e-6:
                    i -= 1
                elif way_ < 0 and w < 1e-6:
                    i, w = len(SEGS) - 1, L
                room = (SEG_U[i] + SEGS[i][1] - w) if way_ > 0 else w - SEG_U[i]
                ft = 1.0 if SEGS[i][0] == "line" else max(0.05, (RC + d) / RC)
                step_ = min(room, left / ft)
                v += way_ * step_
                left -= step_ * ft
                if left < 1e-6:
                    break
            out.append(v)
        return (out[0] + out[1]) / 2, (out[1] - out[0]) / 2

    BOWS = {}

    PLANS = {}

    def planned(part, fn):
        # fn on a part that follows a line of its own ("plan"), each of its
        # rows alongside that line as far out as it is: where each way out
        # from the path crosses it.
        D0, pts = part["plan"]["D"], part["plan"]["at"]
        key = (D0, tuple(pts))
        if key not in PLANS:
            cx, seen, rays = k["COURT_W"] / 2, {}, {}
            # (Its pieces: the way each faces, how far out it is.)
            sides = []
            for (px, py), (qx, qy) in zip(pts, pts[1:]):
                ln = math.hypot(qx - px, qy - py)
                nx, ny = (py - qy) / ln, (qx - px) / ln
                sides.append((nx, ny, nx * px + ny * py))
            out = lambda x, y: max(nx * x + ny * y - c for nx, ny, c in sides)

            def more(u, d):
                u, d = round(u % L, 7), round(d, 4)
                if (u, d) not in seen:
                    if u not in rays:
                        # (The path itself, not this part's own line.)
                        on, k["BOW"][0] = k["BOW"][0], None
                        (ax, ay, _), (bx, by, _) = P(u, 0.0, 0), P(u, 1.0, 0)
                        k["BOW"][0] = on
                        sx, sy = 1 if ax >= cx else -1, 1 if ay >= CY else -1
                        rays[u] = sx * (ax - cx), sy * (ay - CY), sx * (bx - ax), sy * (by - ay)
                    x, y, dx, dy = rays[u]
                    off = d + SB - D0
                    seen[u, d] = min((c + off - nx * x - ny * y) / w for nx, ny, c in sides if (w := nx * dx + ny * dy) > 0.05) - d
                return seen[u, d]

            bent = {}

            def bends(*Ds):
                # Where its line bends, that far out: its corners' own way out
                # isn't the path's, so each row has its bends elsewhere.
                us = set()
                for D in Ds:
                    D = round(D, 4)
                    if D not in bent:
                        at_ = []
                        for (ax, ay, a), (bx, by, b) in zip(sides, sides[1:]):
                            a, b, w = a + D - D0, b + D - D0, ax * by - ay * bx
                            at_.append(((a * by - b * ay) / w, (ax * b - bx * a) / w))
                        # (And in a side's or an end's very middle, where it isn't flat.)
                        for j, (nx, ny, c) in ((1, sides[0]), (0, sides[-1])):
                            if 1e-6 < abs((nx, ny)[1 - j]) and abs(pts[0 if j else -1][1 - j]) < 1e-6:
                                at_.append((0.0, (c + D - D0) / ny) if j else ((c + D - D0) / nx, 0.0))
                        bent[D] = {on_plan(q, *p)[0] % L for q in QUARTERS for p in at_}
                    us |= bent[D]
                return sorted({u + j * L for u in us for j in (-1, 0, 1, 2)})

            PLANS[key] = more, lambda x, y: D0 + out(x, y), bends
        PLAN[0], PLAN_D[0], PLAN_BENDS_AT[0] = PLANS[key]
        PLAN_BENDS[0] = PLAN_BENDS_AT[0](*(part["D"] if isinstance(part.get("D"), tuple) else [p[0] for p in part["pts"]] if "pts" in part else [part.get("front", D0)]))
        PLAN_AT[0] = D0
        k["BOW"][0] = PLAN[0]
        fn(part)
        PLAN[0], PLAN_D[0], PLAN_BENDS[0], PLAN_BENDS_AT[0], k["BOW"][0] = None, None, (), None, None

    def bowed(part, fn):
        # fn on a part, further out at its stations as its "bow" says.
        if part.get("plan"):
            planned(part, fn)
            return
        pts = part.get("bow")
        if not pts:
            fn(part)
            return
        key = tuple(pts)
        if key not in BOWS:
            ln = sorted((at(q, st) % L, ft) for q in QUARTERS for st, ft in pts)
            ln = [(ln[-1][0] - L, ln[-1][1]), *ln, (ln[0][0] + L, ln[0][1])]

            def add(u, _, ln=ln):
                u %= L
                for (a, fa), (b, fb) in zip(ln, ln[1:]):
                    if u <= b:
                        return fa + (fb - fa) * (u - a) / max(1e-9, b - a)
                return ln[-1][1]

            BOWS[key] = add
        k["BOW"][0] = BOWS[key]
        fn(part)
        k["BOW"][0] = None

    # ---- Rows of seats ----
    SW = k["SEAT_W"]

    def seat_run(ua, ub, d, z, holes, kind, width=SW, last=None, on=(None, None)):
        # Seats along [ua, ub] as far out as d, but for the holes: each run
        # between them filled evenly from its own two ends. last: (the kind of
        # the one at an end by an aisle, the aisles' holes). on: the ends where
        # another deck's row goes right on: a run that comes there is filled from it.
        for run in runs(ua, ub, holes, 2.0):
            pts = [P(u, d, 0) for u in run]
            s = [0.0]
            for p, q in zip(pts, pts[1:]):
                s.append(s[-1] + math.hypot(q[0] - p[0], q[1] - p[1]))
            goes = -1 if on[0] is not None and abs(run[0] - on[0]) < 1e-6 else 1 if on[1] is not None and abs(run[-1] - on[1]) < 1e-6 else 0
            n = int((s[-1] - (0.15 if goes else 0.3)) / width)
            off = goes * (s[-1] - n * width) / 2
            j = 0
            for i in range(n):
                t = s[-1] / 2 + (i - (n - 1) / 2) * width + off
                while j < len(s) - 2 and s[j + 1] < t:
                    j += 1
                f = (t - s[j]) / max(1e-9, s[j + 1] - s[j])
                u = run[j] + (run[j + 1] - run[j]) * f
                nx, ny = outward(u, d)
                x, y, _ = P(u, d, 0)
                own = kind(u, i) if getattr(kind, "counts", False) else kind(u) if callable(kind) else kind
                if last and i in (0, n - 1):
                    e = run[-1] if i else run[0]
                    if any(abs(near(e, c) - hw) < 1e-3 for c, hw in last[1]):
                        own = last[0]
                seats.append((x, y, z + 1.45, -nx, -ny, own))

    def deck(dk):
        front, rows, rd = dk["front"], dk["rows"], dk["rd"]
        # (rds: rows of more than one depth.)
        rds = [[w for r0, w in dk.get("rds", ((0, rd),)) if r0 <= r][-1] for r in range(rows)]
        D = [front + sum(rds[:r]) for r in range(rows + 1)] if "rds" in dk else [front + r * rd for r in range(rows + 1)]
        Z = [dk["z0"]]
        for r in range(1, rows + 1):
            if dk.get("rises"):
                Z.append(Z[-1] + [h for r0, h in dk["rises"] if r0 <= r][-1])
            else:
                Z.append(Z[-1] + dk["rise"][0] + (dk["rise"][1] * (r - 1) if r < rows else 0.0))
        dk["D"], dk["Z"] = D, Z
        kind = dk.get("kind", "lower")
        tread, riser, step = dk.get("mats", ("tread", "riser", "concreteL"))
        face_ = dk.get("stepFace")
        steps = lambda r: (lambda a: (a, face_ or a))(next((a for r0, a, _ in reversed(dk.get("stepMats", ())) if r0 <= r), step))
        wall = dk.get("wall", "riser")
        foot, lip = dk.get("foot", 0.0), dk.get("lip", 0.0)
        accent = dk.get("accent", "gold")
        edge = (dk.get("edge") or [(front, dk["span"][1])]) if dk["span"][0] in ("side", "end") else dk.get("edge") if dk["span"][0] == "corner" else None
        for region, (s0, s1) in zip(regions(dk["span"]), spans(dk["span"])):
            if edge:
                qa, qb = SIDES.get(region, (region, region))
                ea, eb = [], []
                lines_ = isinstance(edge, dict)
                for De, *st in [(De,) for De in sorted({*D, *(De + e for De in D for e in (-1e-3, 1e-3))})] if lines_ else edge:
                    a, b = (on_path_of(q, edge["lines"][i], De) for q, i in ((qa, 0), (qb, -1))) if lines_ else (at(qa, st[0]), at(qb, st[-1]))
                    st = edge["lines"] if lines_ else st
                    a, b = between(b, a) if len(st) > 1 and ((b - a) % L) > L / 2 else between(a, b)
                    # (Each on the same turn of the path as the span.)
                    j = round((s0 - a) / L)
                    ea.append((De, a + j * L))
                    eb.append((De, b + j * L))
            ends = lambda Dm: (line(Dm, ea), line(Dm, eb)) if edge else (s0, s1)
            always = []  # gaps through every row
            for g in dk.get("gaps", ()):
                always += [((a + b) / 2, (b - a) / 2) for a, b in spans(g)]
            unrailed = [((a + b) / 2, (b - a) / 2) for g in dk.get("unrailed", ()) for a, b in spans(g)]
            shorts = []  # (u, half, rows)
            for g, n in dk.get("short", ()):
                shorts += [((a + b) / 2, (b - a) / 2, n) for a, b in spans(g)]
            lates = []
            for g, n in dk.get("late", ()):
                lates += [((a + b) / 2, (b - a) / 2, n) for a, b in spans(g)]
            # (On flats, one whose stations say the D they were measured at
            # keeps its sides square to the rows, not out along the fan.)
            where_ = {}
            for g in (*dk.get("gaps", ()), *(g for g, _ in (*dk.get("short", ()), *dk.get("late", ())))):
                Dg = next((st[-1] if st[0] == "P" else st[2] for st in g if isinstance(st, tuple) and len(st) > 2), None)
                if FLATS and Dg is not None and g[0] != "at":
                    where_.update({(round((a + b) / 2, 6), round((b - a) / 2, 6)): Dg for a, b in spans(g)})

            def kept_sq(c, hw, De):
                Dg = where_.get((round(c, 6), round(hw, 6)))
                if Dg is None:
                    return c, hw
                a, b = sq(c - hw, Dg, De), sq(c + hw, Dg, De)
                return (a + b) / 2, (b - a) / 2
            # The ways in: (u of its middle, half its width in u, the way).
            ways = []
            for w in dk.get("ways", ()):
                for st in w["at"]:
                    for q in dict.fromkeys(quads(w, region)):
                        r0, r1 = w["rows"]
                        u = at(q, st, (D[r0] + D[r1]) / 2)
                        c, h = about(u, d_((D[r0] + D[r1]) / 2), w["w"] / 2)
                        ways.append((u if FLATS else c, h, w, q))
            # (One at a side's or an end's middle is in two quarters; one may
            # stand over another, in the rows above it.)
            uniq = []
            # (On flats how near in feet: round a bend two far apart are a
            # quarter of a unit of u from each other.)
            twin = lambda w, v: math.dist(P(w[0], d_(D[w[2]["rows"][1]]), 0), P(v[0], d_(D[w[2]["rows"][1]]), 0)) < 2.0 if FLATS else near(w[0], v[0]) < 0.5  # noqa: E731
            for w in ways:
                if not any(twin(w, v) and w[2]["rows"][0] < v[2]["rows"][1] and v[2]["rows"][0] < w[2]["rows"][1] for v in uniq) and not any(near(w[0], c) < h for c, h in always):
                    if not (edge or dk["span"][0] == "from") or any(s0 - 1 <= w[0] + j * L <= s1 + 1 for j in (-1, 0, 1)):
                        uniq.append(w)
            ways = uniq
            pens = []
            for p in dk.get("pens", ()):
                for q in quads(p, region):
                    Dp = (D[p["rows"][0]] + D[p["rows"][1]]) / 2
                    a, b = at(q, p["from"], Dp), at(q, p["to"], Dp)
                    if near(b, a + 1e-3) and ((b - a) % L) > L / 2:
                        a, b = b, a
                    a, b = between(a, b)
                    if any(near((a + b) / 2, c) < h for c, h in always):
                        continue
                    if dk["span"][0] == "from" and not any(s0 - 1 <= (a + b) / 2 + j * L <= s1 + 1 for j in (-1, 0, 1)):
                        continue
                    pens.append(((a + b) / 2, (b - a) / 2, p))

            def way_at(w, De):
                # (Its middle and half its width, so far out.)
                u, hu, wy, _ = w
                if wy.get("square"):
                    return about(u, d_(De), wy["w"] / 2 + 0.25)
                if not FLATS:
                    return u, hu
                Dw = (D[wy["rows"][0]] + D[wy["rows"][1]]) / 2
                if "face" in wy and spec.get("bends"):
                    # (Slanted through its rows: along its own line, as wide as that
                    # and a row's depth make it.)
                    f = math.radians(wy["face"])
                    x, y, _ = P(u, d_(Dw), 0)
                    x, y = abs(x - 47.0), abs(y - 25.0)
                    v = on_line(w[3], ((x, y), (x + 9.0 * math.sin(f), y + 9.0 * math.cos(f))), De)
                    v = u + ((v - u + L / 2) % L - L / 2)
                    nx, ny = outward(v, d_(De))
                    k = max(0.5, abs(nx) * abs(math.sin(f)) + abs(ny) * math.cos(f))
                    return about(v, d_(De), (wy["w"] / 2 + 0.25) / k + rd / 2 * math.sqrt(1 - min(1.0, k) ** 2) / k)
                u = sq(u, Dw, De)
                # (To the middle of its walls: a row's end by a bend isn't quite
                # square to them.)
                return about(u, d_(De), wy["w"] / 2 + (0.25 if spec.get("bends") else 0.0))

            def pen_at(p, De):
                u, hu, pn = p
                if not FLATS:
                    return u, hu
                Dp = (D[pn["rows"][0]] + D[pn["rows"][1]]) / 2
                a, b = sq(u - hu, Dp, De), sq(u + hu, Dp, De)
                return (a + b) / 2, (b - a) / 2

            cuts_ = []  # (rows, u at each D of its one side, of its other)
            for c in dk.get("cuts", ()):
                if "lines" in c:
                    # (Between two lines on the plan, in two quarters.)
                    qs, ls = c["q"], c["lines"]
                    if all(q in quads({}, region) for q in qs):
                        g = [lambda De, q=q, ln=ln: on_path_of(q, ln, De) for q, ln in zip(qs, ls)]
                        cuts_.append((c["rows"], *g, c.get("open")))
                    continue
                if c["q"] in quads({}, region):
                    f = lambda pts, De, q=c["q"]: _on(pts, De, lambda st: at(q, st, None))
                    cuts_.append((c["rows"], lambda De, c=c, f=f: f(c["a"], De), lambda De, c=c, f=f: f(c["b"], De), c.get("open")))

            def cut_at(c, r):
                a, b = [(g(D[r] + 1e-3), g(D[r + 1] - 1e-3)) for g in c[1:3]]
                return tuple(a[0] + ((v - a[0] + L / 2) % L - L / 2) for v in a), tuple(a[0] + (v - a[0]) % L for v in b)

            def _in_cut(c, r, u):
                (a0, a1), (b0, b1) = cut_at(c, r)
                a, b = min(a0, a1), max(b0, b1)
                return near(u, (a + b) / 2) < (b - a) / 2 + 1e-3

            def holes(r, solid=True):
                Dr = D[r] + rds[r] / 2
                h = [kept_sq(c, hw, Dr) for c, hw in always]
                h += [kept_sq(c, hw, Dr) for c, hw, n in shorts if r >= n]
                h += [kept_sq(c, hw, Dr) for c, hw, n in lates if r < n]
                h += [way_at(w, Dr) for w in ways if w[2]["rows"][0] <= r < w[2]["rows"][1]]
                h += [pen_at(p, Dr) for p in pens if p[2]["rows"][0] <= r < p[2]["rows"][1]]
                for c in cuts_:
                    if c[0][0] <= r < c[0][1]:
                        a, b = cut_at(c, r)
                        h.append(((min(a) + max(b)) / 2, (max(b) - min(a)) / 2))
                return h

            def slant(r):
                # Row r's two ends, each (u at its front, u at its back) -
                # square where the edge steps in or out by more than a row's
                # worth there ("slant": more rows' worth, for a stand cut off
                # along a wall that is nearly in line with its rows).
                out = []
                for i in (0, 1):
                    u0, u1 = ends(D[r] + 1e-3)[i], ends(D[r + 1] - 1e-3)[i]
                    if edge is None or abs(u1 - u0) > feet_to_u(u0, d_(D[r]), dk.get("slant", 2.2) * rds[r]):
                        u0 = u1 = ends((D[r] + D[r + 1]) / 2)[i]
                    out.append((u0, u1))
                return out

            def row_runs(r):
                a, b = slant(r)
                return runs(max(a), min(b), holes(r))

            # The aisles: (u at each distance out).
            aisles, owns = [], []
            for st in dk.get("aisles", ()):
                st, own = (st.get("at"), st) if isinstance(st, dict) else (st, {})
                for q in quads(own, region):
                    owns.append(own)
                    if "line" in own:
                        ln = []
                        for De in D:
                            u = on_line(q, own["line"], De)
                            if ln:
                                u = ln[-1][1] + (((u - ln[-1][1]) + L / 2) % L - L / 2)
                            ln.append((De, u))
                        aisles.append(ln)
                        continue
                    if (FLATS or PLAN[0]) and not isinstance(st, list):
                        aisles.append([(De, at(q, st, De)) for De in D])
                        for i in range(1, len(D)):
                            De, u = aisles[-1][i]
                            v = aisles[-1][i - 1][1]
                            aisles[-1][i] = (De, v + ((u - v + L / 2) % L - L / 2))
                    elif FLATS and isinstance(st, list) and any(len(se) > 3 for _, se in st):
                        # (Along a bend, so far from it: a line on its flat,
                        # row by row.)
                        ln = []
                        for De in D:
                            u = _on(st, De, lambda s_, q=q: at(q, s_))
                            if ln:
                                u = ln[-1][1] + (((u - ln[-1][1]) + L / 2) % L - L / 2)
                            ln.append((De, u))
                        aisles.append(ln)
                    elif isinstance(st, list):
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
            for a, own in zip(aisles, owns):
                a = _Line(a, own.get("rows", (0, rows)), own.get("w", AW))
                # (The same one twice, at both its ends; not one that goes on over
                # a way in, nor two that part on a bend.
                # On flats and lines of their own in feet: all a bend is may be a
                # quarter of a unit of u, and a line's rows on past a sharp bend of
                # the path's are all at one u of it.)
                feet, least = FLATS or PLAN[0], 0.6 if PLAN[0] else 0.3
                apart = lambda i, a=a, feet=feet: lambda b: math.dist(P(a[i][1], d_(a[i][0]), 0), P(b[i][1], d_(b[i][0]), 0)) if feet else near(a[i][1], b[i][1])  # noqa: E731
                if not any(all(apart(i)(b) < least for i in (0, -1)) and a.rows[0] < b.rows[1] and b.rows[0] < a.rows[1] for b in kept):
                    kept.append(a)
            aisles = kept

            paint = [(kd, [(at(q, st) % L, lo, hi) for q, st, lo, hi in pts]) for kd, pts in dk.get("paint", ())]
            mix = dk.get("mix")
            checks = dk.get("checks", {})
            prev = []
            for r in range(rows):
                if PLAN[0]:
                    PLAN_BENDS[0] = PLAN_BENDS_AT[0](D[r], D[r + 1])
                rr = row_runs(r)
                z = Z[r]
                Dm = (D[r] + D[r + 1]) / 2
                for run in rr:
                    if z > 0:
                        # (One on the floor itself: the floor's.)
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
                        over = [way_at(w, D[r]) for w in ways if w[2]["rows"][1] == r] + [pen_at(p, D[r]) for p in pens if p[2]["rows"][1] == r]
                        if any(near(m, u) < hu for u, hu in over):
                            continue
                        if r and dk.get("smooth"):
                            continue
                        if wall:
                            wm, lp = dk["jut"] if r and dk.get("jut") else (wall, lip)
                            z1 = z + lp
                            band(wm, part, d_(D[r]), max([foot, *(c[3] for c in cuts_ if c[3] and c[0][1] == r and _in_cut(c, r - 1, m))]), d_(D[r]), z1)
                            if lp:
                                band(dk.get("cap", "black"), part, d_(D[r]), z1, d_(D[r] + 0.5), z1)
                        if dk.get("rail") and not r:
                            for on in cut(part, unrailed) if unrailed else [part]:
                                rail(on, D[r] + 0.25, z + lip, dk["rail"], dk.get("railMat", RAILS))
                for c in cuts_:
                    # (The corners of the treads left out along a cut.)
                    if c[0][0] <= r < c[0][1]:
                        for (u0, u1), out in zip(cut_at(c, r), (min, max)):
                            if abs(u1 - u0) > 1e-4:
                                m = out(u0, u1)
                                acc(tread).poly([P(u0, d_(D[r]), z), P(u1, d_(D[r + 1]), z), P(m, d_(D[r + 1] if m == u0 else D[r]), z)])
                                if m != u0 and r:
                                    band(riser, sorted((u0, m)), d_(D[r]), Z[r - 1], d_(D[r]), z)
                prev = [(run[0], run[-1]) for run in rr]
                if edge and rr:
                    # (The corner of its tread left out at a slanted end.)
                    for (u0, u1), s_ in zip(slant(r), (max, min)):
                        if abs(u1 - u0) > 1e-4:
                            m = s_(u0, u1)
                            acc(tread).poly([P(u0, d_(D[r]), z), P(u1, d_(D[r + 1]), z), P(m, d_(D[r + 1] if m == u0 else D[r]), z)])
                            if r and m != u0:
                                band(riser, sorted((u0, m)), d_(D[r]), Z[r - 1], d_(D[r]), z)
                            elif not r and m != u0 and wall:
                                band(wall, sorted((u0, m)), d_(D[r]), foot, d_(D[r]), z + lip)
                # Its two ends: a wall down each, over the row by `lip2`.
                if edge and dk.get("ends"):
                    _, ew, eh = ends_at(dk, Dm)
                    # (No material: a wall of the building's own is there.)
                    for u0, u1 in slant(r) if ew else ():
                        ew = ends_at(dk, Dm)[1]
                        # (None where this row stops short of it.)
                        side = [i for run in rr for i, e in ((1, run[0]), (-1, run[-1])) for j in (-1, 0, 1) if abs(e + j * L - (u0 + u1) / 2) < max(0.1, abs(u1 - u0))]
                        if not side:
                            continue
                        if isinstance(ew, dict):
                            # (Only its end toward the side's middle, or the end's.)
                            x_, y_, _ = P(u0, d_(D[r]), 0)
                            on = 1 if (x_ > k["COURT_W"] / 2) == (y_ < CY) else -1
                            ew = ew.get("side" if side[0] == on else "end")
                            if not ew:
                                continue
                        zt = z + eh + (dk["rise"][0] if "rise" in dk else Z[r + 1] - z)
                        ew_ = ew if isinstance(ew, str) else ew[P(u0, d_(D[r]), 0)[0] > 47.0]
                        acc(ew_).poly([P(u0, d_(D[r]), foot), P(u1, d_(D[r + 1]), foot), P(u1, d_(D[r + 1]), zt), P(u0, d_(D[r]), z + eh)])
                        # (Its other side, over the row, and its top: one face
                        # seen from both sides is lit for one of them only.)
                        v0, v1 = u0 + side[0] * feet_to_u(u0, d_(D[r]), 0.3), u1 + side[0] * feet_to_u(u1, d_(D[r + 1]), 0.3)
                        acc(ew_).poly([P(v0, d_(D[r]), z), P(v1, d_(D[r + 1]), z), P(v1, d_(D[r + 1]), zt), P(v0, d_(D[r]), z + eh)])
                        acc(ew_).poly([P(u0, d_(D[r]), z + eh), P(u1, d_(D[r + 1]), zt), P(v1, d_(D[r + 1]), zt), P(v0, d_(D[r]), z + eh)])
                # The steps up beside each way in.
                sh = []
                for wy in ways:
                    _, _, w, q = wy
                    u, hu = way_at(wy, Dm)
                    r0, r1 = w["rows"]
                    sw = w.get("stairW", 4.4)
                    if r0 - 1 <= r < r1:
                        for sd in w.get("stairs", (-1, 1)):
                            sd = sd * sense(q)
                            # (From the way's edge out by its own feet.)
                            hsw = feet_to_u(u, d_(Dm), sw / 2)
                            if spec.get("bends"):
                                c_, h_ = about(u + sd * hu, d_(Dm), sw)
                                hsw = abs(c_ + sd * h_ - u - sd * hu) / 2
                            um = u + sd * (hu + hsw)
                            if r >= r0:
                                sh.append(wider(um, hsw, Dm, 0.3))
                            if r + 1 <= r1:
                                # (From within the way's wall, not through it.)
                                c_, h_ = about(u + sd * hu, d_(Dm), 0.275)
                                mid_ = um + c_ + sd * h_ - u - sd * hu
                                if FLATS and spec.get("bends"):
                                    # (Its middle in feet: halfway in u is
                                    # not halfway where a bend starts in it.)
                                    c_, h_ = about(u + sd * hu, d_(Dm), 0.4 + sw / 2)
                                    mid_ = c_ + sd * h_
                                stairs(mid_, sw + 0.25, D[r], D[r + 1], z, Z[r + 1], *steps(r), nose=dk.get("stepEdge"), along=next((run for run in rr if run[0] <= mid_ <= run[-1]), None))
                        if r == r0 - 1:
                            # (The way on along the front of it.)
                            sh.append(wider(u, hu, Dm, 0.8))
                # The aisles' steps, a light on each.
                ah = []
                for a in aisles:
                    if not a.rows[0] <= r < a.rows[1]:
                        continue
                    u = line(Dm, a)
                    w2 = a.w / 2 + 0.4
                    ah.append(about(u, d_(Dm), w2))
                    if in_runs(u, rr) and (in_runs(line(D[r + 1] + rds[min(r + 1, rows - 1)] / 2, a), row_runs(r + 1)) if r + 1 < rows else "on" in dk):
                        # (No wider than the row there: none out past its end.)
                        run, j = next((run, j) for run in rr for j in (0, -1, 1) if run[0] - 1e-6 <= u + j * L <= run[-1] + 1e-6)
                        stairs(line(D[r + 1], a) + j * L, a.w + 0.7, D[r], D[r + 1], z, Z[r + 1] if r + 1 < rows else dk["on"], *steps(r), run, dk.get("stepLow", True), dk.get("stepEdge"))
                if "on" in dk and r + 1 == rows:
                    # (On up into the deck right behind it.)
                    for run in rr:
                        band(riser, run, d_(D[rows]), z, d_(D[rows]), dk["on"])
                hs = holes(r) + ah + sh
                # (Seats kept a little off a way in's walls.)
                hs += [wider(u, hu, Dm, 0.5) for u, hu in (way_at(w, Dm) for w in ways if w[2]["rows"][0] <= r < w[2]["rows"][1])]
                a, b = ends(Dm)
                if hs and not edge and b - a > L - 1e-6:
                    # (All the way round from a way through the seats, not from
                    # the path's own start: a gap there, up a section's middle.)
                    a, b = hs[0][0], hs[0][0] + L
                # (By each end's own feet: a unit of u is many of them past a bend.)
                pad = dk.get("pad", 0.6)
                pad = pad if isinstance(pad, tuple) else (pad, pad)
                pads = [feet_to_u(e, d_(Dm), p or 0.0) if edge else 0.0 for e, p in zip((a, b), pad)]
                goes_on = [e if p is None else None for e, p in zip((a, b), pad)]
                for k0, k1, kd in styles(dk, r, region, a + pads[0], b - pads[1]):
                    if kd == "none":
                        continue
                    seat_run(k0, k1, d_(D[r + 1] - dk.get("sit", 1.1)), z, hs, painted(paint, r, kind) if paint and not kd else mixed(mix, r, kd or kind, dk["rows"]) if mix and (kd or kind) in mix else checked(checks[kd or kind], r) if (kd or kind) in checks else kd or kind, dk.get("seatW", SW), (dk["aisleKind"], ah) if "aisleKind" in dk else None, goes_on)
            # The aisles' handrails, up the middle.
            if dk.get("handrails", True) == "loops":
                # (Short ones, each a post and a loop back down from its head,
                # one every third row - or as `loops` has it.)
                rm = dk.get("railMat", RAILS)
                for a in aisles:
                    for r in range(1, rows, dk.get("loops", 3)):
                        if not (a.rows[0] <= r < a.rows[1] and in_runs(line(D[r], a), row_runs(r))):
                            continue
                        at_ = lambda t, h: P(line(D[r] + rds[r] * t, a), d_(D[r] + rds[r] * t), Z[r] + h)
                        dz = Z[r] - Z[r - 1]
                        loop = [at_(0.6, 0.0), at_(0.6, 2.9), at_(-0.4, 2.7 - dz), at_(-0.4, 1.8 - dz), at_(0.6, 1.8)]
                        for p, q in zip(loop, loop[1:]):
                            pipe(rm, p, q, 0.07, dk.get("loopSides", 4))
            elif dk.get("handrails", True):
                for a in aisles:
                    for r0 in range(1, rows - 2, 6):
                        rows_ = [r for r in range(r0, min(r0 + 5, rows - 1)) if a.rows[0] <= r < a.rows[1] and in_runs(line(D[r], a), row_runs(r))]
                        if len(rows_) < 3:
                            continue
                        pts = [P(line(D[r] + rds[r] / 2, a), d_(D[r] + rds[r] / 2), Z[r] + 2.9) for r in (rows_[0], rows_[-1])]
                        rm = dk.get("railMat", RAILS)
                        pipe(rm, pts[0], pts[1], 0.07, RAIL_N)
                        for r, p in zip((rows_[0], rows_[-1]), pts):
                            pipe(rm, (p[0], p[1], Z[r]), p, 0.06, RAIL_N)
            for u, hu, w, q in ways:
                way(dk, u, hu, w, q, D, Z)
            for u, hu, p in pens:
                pen(u, hu, p, D, Z)

    def ends_at(dk, Dm):
        return [e for e in dk["ends"] if e[0] <= Dm][-1]

    def sense(q):
        # +1 where a station's value (S up, C down, E down: away from the
        # side's middle) goes on along the path, -1 where back along it.
        return 1 if q in ("fr", "nl") else -1

    def _on(pts, D, f):
        # A line of [(D, st), ...] at D: straight in feet between its points.
        if any(st[0] == "R" for _, st in pts):
            raise SystemExit("cuts: stations S, C, E and P")
        st_ = lambda st, De: st if st[0] == "P" else (*st[:2], De, *st[3:])
        if D <= pts[0][0]:
            return sq(f(st_(pts[0][1], pts[0][0])), pts[0][0], D)
        for (a, sa), (b, sb) in zip(pts, pts[1:]):
            if D <= b:
                # (Along the flat of the first, both measured there.)
                ia, ta = lateral(f(st_(sa, a)), a)
                ib, tb = lateral(f(st_(sb, b)), b)
                if ia == ib:
                    return along(ia, ta + (tb - ta) * (D - a) / (b - a), D)
                ua, ub = f(st_(sa, a)), f(st_(sb, b))
                return ua + ((ub - ua + L / 2) % L - L / 2) * (D - a) / (b - a)
        return sq(f(st_(pts[-1][1], pts[-1][0])), pts[-1][0], D)

    def in_runs(u, rr):
        return any(run[0] - 1e-6 <= u + j * L <= run[-1] + 1e-6 for run in rr for j in (-1, 0, 1))

    def painted(paint, r, kind):
        # What a seat of row r is, by where it is along it.
        def kd(u):
            own = kind
            for k_, pts in paint:
                a = min(pts, key=lambda p: (u - p[0]) % L)
                b = min(pts, key=lambda p: (p[0] - u) % L)
                f = ((u - a[0]) % L) / max(1e-6, (b[0] - a[0]) % L)
                if a[1] + (b[1] - a[1]) * f <= r + 0.5 < a[2] + (b[2] - a[2]) * f:
                    own = k_
            return own

        return kd

    def mixed(mix, r, kind, rows):
        # (mix: seats of many colors, no two alike in a row's order - each its
        # own by chance, the same every time.)
        t = r / max(1, rows - 1)
        kds, ws = zip(*((k, w if isinstance(w, (int, float)) else w[0] + (w[1] - w[0]) * t) for k, w in mix[kind]))

        def kd(u):
            return random.Random(f"{r} {u % L:.3f}").choices(kds, ws)[0]

        return kd

    def checked(how, r):
        # (checks: so many of each in turn, the row over it the other way round.)
        one, other, n = how
        kd = lambda _u, i: (one, other)[(i // n + r) % 2]
        kd.counts = True
        return kd

    def styles(dk, r, region, a, b):
        # (kinds: [(span, first row, last row, kind)] - some of a deck's seats
        # another kind.)
        out = [(a, b, None)]
        for span, r0, r1, kd in dk.get("kinds", ()):
            if not r0 <= r <= r1:
                continue
            for ka, kb in spans(span):
                j = round(((a + b) / 2 - (ka + kb) / 2) / L)
                # (Past the seam too, the rest of it is at the other end.)
                for t in (j - 1, j, j + 1):
                    nxt = []
                    for x0, x1, o in out:
                        m0, m1 = max(x0, ka + t * L), min(x1, kb + t * L)
                        if m1 <= m0:
                            nxt.append((x0, x1, o))
                            continue
                        nxt += [(p, q_, kk) for p, q_, kk in ((x0, m0, o), (m0, m1, kd), (m1, x1, o)) if q_ - p > 0.1]
                    out = nxt
        return out

    def stairs(u, w, D0, D1, z0, z1, step, riser, inside=None, low=True, nose=None, along=None):
        # One row's rise in two steps, a light on the first. (nose: what the edge of
        # each is painted with.)
        dm = D0 + (D1 - D0) * 0.5 + 0.2
        c, h = about(u, d_((dm + D1) / 2), w / 2)
        us = us_of(c - h, c + h) if abs(c - u) > 1e-6 else [u - h, u + h]
        if inside:
            us = [max(us[0], inside[0]), *(v for v in us[1:-1] if inside[0] < v < inside[-1]), min(us[-1], inside[-1])]
            if us[-1] - us[0] < h * 0.5:
                return
        zm = (z0 + z1) / 2
        # (Where a wall stands between two rows its stairs go on up it, as many
        # steps as it takes.)
        n = round((z1 - z0) / 0.75)
        if n > 2:
            at_ = lambda j: (D0 + (D1 - D0) * (j - 1) / n, z0 + (z1 - z0) * j / n)  # noqa: E731
            for j in range(1, n):
                (a, z), (b, _) = at_(j), at_(j + 1)
                band(riser, us, d_(a), z0, d_(a), z)
                band(step, us, d_(a), z, d_(b), z)
            band(riser, us, d_(at_(n)[0]), z0, d_(at_(n)[0]), z1)
            band(step, us, d_(at_(n)[0]), z1 + 0.02, d_(D1), z1 + 0.02)
            for u_ in (us[0], us[-1]):
                side_poly(riser, u_, [(d_(D0), z0), (d_(D1), z0), (d_(D1), z1), (d_(at_(n)[0]), z1)])
            return
        # (Over the row's own floor by enough that a camera across the
        # building still has it on top.)
        up = min(0.1, (zm - z0) / 2)
        for a, b, z in (*(((D0, dm, z0 + up),) if low and z0 > 0 else ()), (dm, D1, zm)):
            if nose:
                band(nose, us, d_(a), z, d_(a + 0.33), z)
                a += 0.33
            band(step, us, d_(a), z, d_(b), z)
        band(riser, us, d_(dm), z0, d_(dm), zm)
        # (Before the row's own, which round a bend is straight from one of the
        # run's points to the next.)
        sag = 0.0
        way = inside or along or ()
        for a, b in zip(way, way[1:]):
            if a < us[-1] and b > us[0]:
                p, q, m = P(a, d_(D1), 0), P(b, d_(D1), 0), P((a + b) / 2, d_(D1), 0)
                sag = max(sag, math.hypot((p[0] + q[0]) / 2 - m[0], (p[1] + q[1]) / 2 - m[1]))
        sag = min(sag, (D1 - dm) / 2)
        band(riser, us, d_(D1) - 0.06 - sag, zm, d_(D1) - 0.06 - sag, z1 + 0.1)
        if spec.get("stepLights") is False:
            return
        hl = feet_to_u(u, d_(dm), 0.2)
        band("stepLight", [u - hl, u + hl], d_(dm) - 0.02, z0 + 0.05, d_(dm) - 0.02, z0 + 0.25)

    def rail(us, D, z, h, mat="steel", post=7.0):
        pts = [P(u, d_(D), 0) for u in us]
        for zz in (z + h, z + h * 0.5):
            for a, b in zip(pts, pts[1:]):
                if RAIL_TOP and zz == z + h:
                    k["beam"](RAIL_TOP[0], (a[0], a[1], zz), (b[0], b[1], zz), *RAIL_TOP[1:])
                else:
                    pipe(mat, (a[0], a[1], zz), (b[0], b[1], zz), 0.07, RAIL_N)
        gone = post
        for i, p in enumerate(pts):
            if i:
                gone += math.hypot(p[0] - pts[i - 1][0], p[1] - pts[i - 1][1])
            if gone >= post or i == len(pts) - 1:
                pipe(mat, (p[0], p[1], z), (p[0], p[1], z + h), 0.06, RAIL_N)
                gone = 0.0

    def way(dk, u, hu, w, q, D, Z):
        # A way in: a trench through these rows from the tread in front of
        # them, a wall each side standing over the rows beside it - the
        # accent's color inside - on in under the row behind to the lit
        # concourse; over its mouth a band of the accent, a dark sign panel.
        # (foot: how high the walk it comes in from is, where that is lower
        # than the deck's first row.)
        r0, r1 = w["rows"]
        zf = w["foot"] if "foot" in w else Z[r0 - 1] if r0 else dk["z0"]
        deep = w.get("deep", 9.0)
        # (proud: how far its head stands out before the row over it - room for
        # that row's feet behind it, not over it.)
        proud = w.get("proud", 0.0)
        d0, d1, d2 = d_(D[r0]), d_(D[r1] - proud), d_(D[r1] + deep)
        if FLATS or w.get("square"):
            return flat_way(dk, u, w, q, D, Z, zf, deep)
        us = us_of(u - hu, u + hu) if spec.get("bends") else [u - hu, u + hu]
        ztop = Z[r1] + w.get("lip", 0.4)
        # (A low one's head no higher than the rows over it.)
        zc = min(zf + w.get("door", 8.0), ztop - 0.4)
        accent = w.get("accent", dk.get("accent", "gold"))
        out = w.get("outMat", "slab")
        band("tunnelFloor", us, d0, zf, d1, zf)
        band("tunnelFloor", us, d1, zf, d2, zf)
        band("suiteCeil", us, d1, zc, d2, zc)
        band(w.get("endMat", dk.get("endMat", "concourse")), us, d2, zf, d2, zc)
        s = w.get("side", 0) * sense(q)
        h0, h1 = Z[r0] + w.get("h0", 2.6), Z[r1] + w.get("h1", 2.8)
        for sd, e in ((-1, us[0]), (1, us[-1])):
            inner = accent if s in (0, sd) else out
            side_poly(inner, e, [(d0, zf), (d1, zf), (d1, h1), (d0, h0)])
            # (Its thickness by that side's own bend: a way in where a straight meets
            # a corner has one side on each.)
            t = feet_to_u(e + sd * 1e-3, (d0 + d1) / 2, 0.5) * sd
            # (Its top, its end, its back over the rows beside it.)
            a, b = P(e, d0, h0), P(e, d1, h1)
            c, d = P(e + t, d1, h1), P(e + t, d0, h0)
            face(out, [a, b, c, d], (0, 0, 1))
            band(out, sorted([e, e + t]), d0, zf, d0, h0)
            side_poly(out, e + t, [(d0, zf), (d1, Z[r1 - 1]), (d1, h1), (d0, h0)])
            side_poly("tunnelWall", e, [(d1, zf), (d2, zf), (d2, zc), (d1, zc)])
            if proud:
                # (Its head's own end, back to the row over it.)
                side_poly(out, e, [(d1, zc), (d1 + proud + 0.4, zc), (d1 + proud + 0.4, ztop), (d1, ztop)])
            if w.get("rail"):
                # (Up along it: two bars and their posts.)
                m = e + t / 2
                foot = [P(m, d0 + (d1 - d0) * f, h0 + (h1 - h0) * f) for f in (0.02, 0.5, 0.98)]
                for x, y, z in foot:
                    pipe(RAILS, (x, y, z), (x, y, z + w["rail"]), 0.08, RAIL_N)
                for f in (0.5, 1.0):
                    pipe(RAILS, *((x, y, z + w["rail"] * f) for x, y, z in (foot[0], foot[-1])), 0.08, RAIL_N)
        # (Its sign no lower than its head: two in one plane flicker.)
        sign = min(w.get("sign", 2.2), ztop - zc)
        if ztop - sign > zc + 0.05:
            band(accent, us, d1, zc, d1, ztop - sign)
        band(w.get("signMat", "fascia"), us, d1, ztop - sign, d1, ztop)
        if w.get("lit"):
            band(w["lit"], us, d1 - 0.1, ztop - sign + 0.2, d1 - 0.1, ztop - 0.2)
        band(out if proud else "black", us, d1, ztop, d1 + 0.4 + proud, ztop)
        rail(us, D[r1] + 0.3, Z[r1], 3.0)
        (_, _), (nx, ny), _ = k["base"](u)
        x, y, _ = P(u, d1 - 0.12, 0)
        if w.get("exit", True):
            exits.append((x, y, zc + 0.75, -nx, -ny))
        mid = (d0 + d1) / 2
        portal_lamps.append((P(u, (d1 + d2) / 2, zc - 0.3), P(u, (d1 + d2) / 2, zf), (4.0, 6.0), "down"))
        portal_lamps.append((P(u, d2 - 1.5, zc - 0.8), P(u, d2, zf + 2.0), (4.0, 1.0), "wall"))
        portal_lamps.append((P(u, d1 - 0.5, zc + 0.6), P(u, mid, zf), (5.0, 1.0), "out"))
        if w.get("wash"):
            portal_lamps.append((P(u, d1 - 0.6, zc - 0.1), P(u, d1 - 0.6, zf), (2.0, 0.6), "out", w["wash"]))

    def flat_way(dk, u, w, q, D, Z, zf, deep):
        # The same, square to its flat: worked in feet along it (a) and out
        # (D).
        r0, r1 = w["rows"]
        D0, D1, D2 = D[r0], D[r1], D[r1] + deep
        Dm = (D0 + D1) / 2
        nx, ny = outward(u, d_(Dm))
        if "face" in w:
            f = math.radians(w["face"])
            nx, ny = math.sin(f) * (1 if q[1] == "r" else -1), math.cos(f) * (1 if q[0] == "n" else -1)
        ox, oy, _ = P(u, d_(Dm), 0)
        pt = lambda a, De, z: (ox - ny * a + nx * (De - Dm), oy + nx * a + ny * (De - Dm), z)
        fc = lambda m, *ps: acc(m).poly([pt(*p) for p in ps])
        hw = w["w"] / 2
        zc = zf + w.get("door", 8.0)
        ztop = Z[r1] + w.get("lip", 0.4)
        accent = w.get("accent", dk.get("accent", "gold"))
        out = w.get("wayMat", dk.get("wayMat", "slab"))
        s = w.get("side", 0) * sense(q)
        if w.get("through"):
            D2 = D1
        fc("tunnelFloor", (-hw, D0, zf), (hw, D0, zf), (hw, D2, zf), (-hw, D2, zf))
        if D2 > D1:
            fc("suiteCeil", (-hw, D1, zc), (hw, D1, zc), (hw, D2, zc), (-hw, D2, zc))
            fc(w.get("endMat", dk.get("endMat", "concourse")), (-hw, D2, zf), (hw, D2, zf), (hw, D2, zc), (-hw, D2, zc))
        h0, h1 = Z[r0] + w.get("h0", 2.6), Z[r1] + w.get("hb", 2.8)
        low = w.get("low", 0) * sense(q)
        over = h0, h1
        for sd in (-1, 1):
            e, t = sd * hw, sd * (hw + 0.5)
            # (low: this side's wall no higher than the rows beside it.)
            h0, h1 = (Z[r0] + 0.05, Z[r1 - 1] + 0.05) if sd == low else over
            fc(accent if s in (0, sd) else out, (e, D0, zf), (e, D1, zf), (e, D1, h1), (e, D0, h0))
            cap, hc = w.get("cap", (out, 0.0))
            fc(cap, (e, D0, h0), (e, D1, h1), (t, D1, h1), (t, D0, h0))
            if hc:
                fc(cap, *((e * 0.99, De, h) for De, h in ((D0, h0 - hc), (D1, h1 - hc), (D1, h1), (D0, h0))))
            fc(out, (e, D0, zf), (t, D0, zf), (t, D0, h0), (e, D0, h0))
            fc(out, (t, D0, zf), (t, D1, Z[r1 - 1]), (t, D1, h1), (t, D0, h0))
            if w.get("square") and w.get("rail"):
                m = (e + t) / 2
                foot = [pt(m, D0 + (D1 - D0) * f, h0 + (h1 - h0) * f) for f in (0.02, 0.5, 0.98)]
                for x, y, z in foot:
                    pipe(RAILS, (x, y, z), (x, y, z + w["rail"]), 0.08, RAIL_N)
                for f in (0.5, 1.0):
                    pipe(RAILS, *((x, y, z + w["rail"] * f) for x, y, z in (foot[0], foot[-1])), 0.08, RAIL_N)
            if not w.get("through"):
                fc("tunnelWall", (e, D1, zf), (e, D2, zf), (e, D2, zc), (e, D1, zc))
        if w.get("through"):
            return
        sign = min(w.get("sign", 2.2), ztop - zc)
        if ztop - sign > zc + 0.05:
            fc(accent, (-hw, D1, zc), (hw, D1, zc), (hw, D1, ztop - sign), (-hw, D1, ztop - sign))
        fc(w.get("signMat", "fascia"), (-hw, D1, ztop - sign), (hw, D1, ztop - sign), (hw, D1, ztop), (-hw, D1, ztop))
        if w.get("lit"):
            fc(w["lit"], (-hw + 0.2, D1 - 0.1, ztop - sign + 0.2), (hw - 0.2, D1 - 0.1, ztop - sign + 0.2), (hw - 0.2, D1 - 0.1, ztop - 0.2), (-hw + 0.2, D1 - 0.1, ztop - 0.2))
        fc("black", (-hw, D1, ztop), (hw, D1, ztop), (hw, D1 + 0.4, ztop), (-hw, D1 + 0.4, ztop))
        proud = w.get("square") and ztop - Z[r1] > 0.6
        if proud:
            # (Its sign stands up past the row behind it: its back.)
            fc("black", (hw, D1 + 0.4, Z[r1]), (-hw, D1 + 0.4, Z[r1]), (-hw, D1 + 0.4, ztop), (hw, D1 + 0.4, ztop))
            for a in (-hw, hw):
                fc("black", (a, D1, Z[r1]), (a, D1 + 0.4, Z[r1]), (a, D1 + 0.4, ztop), (a, D1, ztop))
        for zz in () if proud else (1.5, 3.0):
            pipe(RAILS, pt(-hw, D1 + 0.3, Z[r1] + zz), pt(hw, D1 + 0.3, Z[r1] + zz), 0.07, RAIL_N)
        if w.get("exit", True):
            exits.append((*pt(0, D1 - 0.12, zc + 0.75), -nx, -ny))
        portal_lamps.append((pt(0, (D1 + D2) / 2, zc - 0.3), pt(0, (D1 + D2) / 2, zf), (4.0, 6.0), "down"))
        portal_lamps.append((pt(0, D2 - 1.5, zc - 0.8), pt(0, D2, zf + 2.0), (4.0, 1.0), "wall"))
        portal_lamps.append((pt(0, D1 - 0.5, zc + 0.6), pt(0, Dm, zf), (5.0, 1.0), "out"))
        if w.get("wash"):
            portal_lamps.append((pt(0, D1 - 0.6, zc - 0.1), pt(0, D1 - 0.6, zf), (2.0, 0.6), "out", w["wash"]))

    def port(po):
        # A way in standing on its own behind the rows (see the top of this
        # file), square to its flat: worked in feet along it (a) and out (D).
        D0, D1, D2 = po["D"]
        zf, zc = po["z"]
        hw, half, top = po["w"] / 2, po.get("half", po["w"] / 2), po["top"]
        mat = po.get("mat", "plaster")
        for q in po.get("only", QUARTERS):
            for st in po["at"]:
                u = at(q, st, D1)
                (_, _), (nx, ny), _ = k["base"](u)
                ox, oy, _ = P(u, d_(D1), 0)
                if any(math.hypot(ox - x, oy - y) < 1.0 for x, y in po.setdefault("_done", [])):
                    continue
                po["_done"].append((ox, oy))
                pt = lambda a, De, z: (ox - ny * a + nx * (De - D1), oy + nx * a + ny * (De - D1), z)

                def fc(m, out, *ps):
                    # (out: the way it faces - along, out, up.)
                    a, o, z = out
                    face(m, [pt(*p) for p in ps], (-ny * a + nx * o, nx * a + ny * o, z))

                fc("tunnelFloor", (0, 0, 1), (-hw, D0, zf), (hw, D0, zf), (hw, D1, zf), (-hw, D1, zf))
                fc("tunnelFloor", (0, 0, 1), (-hw, D1, zf), (hw, D1, zf), (hw, D2, zf), (-hw, D2, zf))
                fc("suiteCeil", (0, 0, -1), (-hw, D1, zc), (hw, D1, zc), (hw, D2, zc), (-hw, D2, zc))
                fc(po.get("back", "concourse"), (0, -1, 0), (-hw, D2, zf), (hw, D2, zf), (hw, D2, zc), (-hw, D2, zc))
                for s in (-1, 1):
                    fc("tunnelWall", (-s, 0, 0), (s * hw, D1, zf), (s * hw, D2, zf), (s * hw, D2, zc), (s * hw, D1, zc))
                    if half > hw:
                        # (Beside its mouth, up to the beam.)
                        fc(mat, (0, -1, 0), (s * hw, D1, zf), (s * half, D1, zf), (s * half, D1, zc), (s * hw, D1, zc))
                    for a0, a1, Da, Db, z0, z1 in po.get("blocks", ()):
                        fc(mat, (0, -1, 0), (s * a0, Da, z0), (s * a1, Da, z0), (s * a1, Da, z1), (s * a0, Da, z1))
                        fc(mat, (0, 0, 1), (s * a0, Da, z1), (s * a1, Da, z1), (s * a1, Db, z1), (s * a0, Db, z1))
                        for a, o in ((a0, -s), (a1, s)):
                            fc(mat, (o, 0, 0), (s * a, Da, z0), (s * a, Db, z0), (s * a, Db, z1), (s * a, Da, z1))
                    ck = po.get("cheeks", ())
                    for (Da, a0, a1), (Db, b0, b1) in zip(ck, ck[1:]):
                        for o in (-0.12, 0.12):
                            a = s * half + o
                            fc(mat, (o, 0, 0), (a, Da, a0), (a, Db, b0), (a, Db, b1), (a, Da, a1))
                # The beam over it, its board let into it.
                sg = po.get("sign")
                holes_ = [(-half, half, zc, top)]
                if sg:
                    a0, a1, z0, z1 = sg
                    holes_ = [(-half, half, zc, z0), (-half, a0, z0, z1), (a1, half, z0, z1), (-half, half, z1, top)]
                    c, h = about(u, d_(D1), (a1 - a0) / 2)
                    band(po.get("signMat", "ribbon"), [c - h, c + h], d_(D1), z0, d_(D1), z1)
                for a0, a1, z0, z1 in holes_:
                    if a1 - a0 > 0.05 and z1 - z0 > 0.05:
                        fc(mat, (0, -1, 0), (a0, D1, z0), (a1, D1, z0), (a1, D1, z1), (a0, D1, z1))
                line_ = [(D1, top), *po.get("roof", ())]
                for (Da, za), (Db, zb) in zip(line_, line_[1:]):
                    flat = Db - Da > 0.05
                    fc(mat, (0, 0, 1) if flat else (0, -1, 0), (-half, Da, za), (half, Da, za), (half, Db, zb), (-half, Db, zb))
                if po.get("rail"):
                    m, h = po["rail"]
                    for zz in (h * 0.5, h):
                        pipe(m, pt(-half, D1 + 0.2, top + zz), pt(half, D1 + 0.2, top + zz), 0.07, RAIL_N)
                    n = max(1, int(round(2 * half / 7.0)))
                    for i in range(n + 1):
                        a = -half + 2 * half * i / n
                        pipe(m, pt(a, D1 + 0.2, top), pt(a, D1 + 0.2, top + h), 0.06, RAIL_N)
                if po.get("chairs"):
                    n = int(2 * hw / 3.4)
                    for i in range(n):
                        x, y, _ = pt((i - (n - 1) / 2) * 3.4, po["chairs"], 0)
                        seats.append((x, y, zf + 1.45, -nx, -ny, "dark"))
                if po.get("lit", 1.0):
                    portal_lamps.append((pt(0, (D1 + D2) / 2, zc - 0.3), pt(0, (D1 + D2) / 2, zf), (4.0, 6.0), "down"))
                    portal_lamps.append((pt(0, D2 - 1.5, zc - 0.8), pt(0, D2, zf + 2.0), (4.0, 1.0), "wall"))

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
        if "z" in p:
            # (Up on a platform, z its floor: a low wall down its front to the
            # row before it, a rail on it, its chairs along that; its ends.)
            z, lip = p["z"], p.get("lip", 0.6)
            band("tread", us, d0, z, d1, z)
            # (A landing's stands on the way in under it.)
            band(mat, us, d0, Z[r0] + 0.5 if p.get("bare") else zf, d0, z + lip)
            band(mat, us, d0, z + lip, d0 + 0.5, z + lip)
            band(mat, us, d0 + 0.5, z, d0 + 0.5, z + lip)
            for e in (us[0], us[-1]):
                side_poly(mat, e, [(d0, zf), (d1, zf), (d1, z), (d0, z + lip)])
            # (Rows go on behind it: the wall up to them, and round its ends.)
            if r1 < len(D) - 1 and Z[r1] > z + 0.5:
                band(mat, us, d1, z, d1, Z[r1])
                for e in (us[0], us[-1]):
                    side_poly(mat, e, [(d0, z), (d1, z), (d1, Z[r1]), (d0, max(z, Z[r0]))])
            if p.get("bare"):
                # (Only a landing: its front is its rail, nobody sits on it.)
                return
            k["pipe_rail"](us, d0 + 0.25, z + lip, h=2.6 - lip, post=7.0)
            seat_run(u - hu * 0.9, u + hu * 0.9, d0 + 2.4, z, [], "dark", 2.6)
            return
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
                # (ceilD: where the slab over it starts, its first rows out
                # in front in the open.)
                Dc = rm.get("ceilD", D0)
                k["bands"](rm.get("ceil", "suiteCeil"), run, d_(Dc), zc, d_(D1), zc, 3)
                # (In two, for the same reason as the walls between: below.)
                k["bands"](back, run, d_(D1), z0, d_(D1), zc, 2)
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
                    glow = rm.get("glow")
                    if glow and 0 < j < n:
                        # (A bar of light down its front.)
                        band(glow[j % len(glow)], [e - feet_to_u(e, d_(Dc), 0.3), e + feet_to_u(e, d_(Dc), 0.3)], d_(Dc + 0.4), z0 + 2.6, d_(Dc + 0.4), zc - 1.0)
                    # (In two, corners halfway up it, over the counter: the near
                    # side's light is its corners' alone, and the rest of them
                    # are tucked in dark places.)
                    zm, m = z0 + min(3.4, (zc - z0) * 0.6), rm.get("ends", wall) if j in (0, n) else wall
                    side_poly(m, e, [(d_(Dc + 0.6), z0 - 1.5), (d_(D1), z0 - 1.5), (d_(D1), zm), (d_(Dc + 0.6), zm)])
                    side_poly(m, e, [(d_(Dc + 0.6), zm), (d_(D1), zm), (d_(D1), zc), (d_(Dc + 0.6), zc)])
                    if j in (0, n) and rm.get("cheek"):
                        # (Beside a way through: its other side, in the room.)
                        ei = e + feet_to_u(e, d_(Dc), 0.7) * (1 if j == 0 else -1)
                        side_poly(wall, ei, [(d_(Dc + 0.6), z0 - 1.5), (d_(D1), z0 - 1.5), (d_(D1), zm), (d_(Dc + 0.6), zm)])
                        side_poly(wall, ei, [(d_(Dc + 0.6), zm), (d_(D1), zm), (d_(D1), zc), (d_(Dc + 0.6), zc)])
                    if j in (0, n) and rm.get("cheek"):
                        # (It runs on out to the front, beside a way through.)
                        side_poly(m, e, [(d_(De), ze) for De, ze in rm["cheek"]])
                    if post:
                        # (Its own middle: by a bend it has more of u on one side.)
                        c_, h = about(e, d_(Dc), rm.get("postW", 0.7))
                        # (In three, corners up its middle: as the walls.)
                        k["bands"](post, [c_ - h, c_ + h], d_(Dc + 0.5), z0 - 1.5, d_(Dc + 0.5), zc, 3)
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
                        # (In its ceiling, wherever that starts.)
                        Dl = max(Dr, Dc) + 1.2
                        h = feet_to_u(c, d_(Dl + 0.3), 0.3)
                        band("suiteLight", [c - h, c + h], d_(Dl), zc - 0.05, d_(Dl + 0.6), zc - 0.05)
                    for i in range(nb := rm.get("lamps", 1)):
                        x, y, _ = P(u0 + (u1 - u0) * (i + 0.5) / nb, d_((Dr + D1) / 2), 0)
                        lamps.append((x, y, zc - 0.3, rm.get("lit", 0.8), None))
                        if rm.get("cove"):
                            lamps.append((x, y, zc - 3.0, rm["cove"], (x, y, zc + 5.0)))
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
                for (D0, z0), (D1, z1) in zip(st["pts"], st["pts"][1:]) if st.get("spots") else ():
                    D, z = (D0 + D1) / 2, (z0 + z1) / 2 - 0.08
                    u, i = run[0], 0
                    while (u := u + feet_to_u(u, d_(D), st["spots"] / (1 if i else 2))) < run[-1]:
                        (c, h), i = about(u, d_(D), 0.35), i + 1
                        band("suiteLight", [c - h, c + h], d_(D - 0.35), z, d_(D + 0.35), z)
                if st.get("ends"):
                    for e in (run[0], run[-1]):
                        side_poly(st["ends"], e, [(d_(D), z) for D, z in st.get("endPts", st["pts"])])
                if st.get("rail"):
                    rail(run, st["pts"][-1][0], st["pts"][-1][1], st["rail"], st.get("railMat", RAILS))

    def slant_wall(sl):
        # An upright from one station and distance out to another.
        (sa, Da), (sb, Db) = sl["from"], sl["to"]
        for q in sl.get("only", QUARTERS):
            a, b = P(at(q, sa, Da), d_(Da), 0), P(at(q, sb, Db), d_(Db), 0)
            (z0, z1), (z2, z3) = sl["z"] if isinstance(sl["z"][0], tuple) else (sl["z"], sl["z"])
            if sl.get("thick"):
                # (Two faces, its ends and its top between them.)
                ln = math.hypot(b[0] - a[0], b[1] - a[1])
                hx, hy = -(b[1] - a[1]) / ln * sl["thick"] / 2, (b[0] - a[0]) / ln * sl["thick"] / 2
                n = max(1, int(math.ceil(ln / 9.0)))
                mid = lambda f, s_, i: (a[0] + (b[0] - a[0]) * f + hx * s_, a[1] + (b[1] - a[1]) * f + hy * s_, (z0 + (z2 - z0) * f, z1 + (z3 - z1) * f)[i])
                for i in range(n):
                    f, g = i / n, (i + 1) / n
                    for s_ in (-1, 1):
                        face(sl["mat"], [mid(f, s_, 0), mid(g, s_, 0), mid(g, s_, 1), mid(f, s_, 1)], (hx * s_, hy * s_, 0))
                    face(sl["mat"], [mid(f, -1, 1), mid(g, -1, 1), mid(g, 1, 1), mid(f, 1, 1)], (0, 0, 1))
                for f, s_ in ((0, -1), (1, 1)):
                    face(sl["mat"], [mid(f, -1, 0), mid(f, 1, 0), mid(f, 1, 1), mid(f, -1, 1)], ((b[0] - a[0]) * s_, (b[1] - a[1]) * s_, 0))
            else:
                acc(sl["mat"]).poly([(a[0], a[1], z0), (b[0], b[1], z2), (b[0], b[1], z3), (a[0], a[1], z1)])
            if sl.get("rail"):
                h, rm = sl["rail"], sl.get("railMat", RAILS)
                for f in (0.5, 1.0):
                    pipe(rm, (a[0], a[1], z1 + h * f), (b[0], b[1], z3 + h * f), 0.07, RAIL_N)
                n = max(1, int(math.hypot(b[0] - a[0], b[1] - a[1]) / 7.0))
                for i in range(n + 1):
                    x, y, z = [p + (q_ - p) * i / n for p, q_ in ((a[0], b[0]), (a[1], b[1]), (z1, z3))]
                    pipe(rm, (x, y, z), (x, y, z + h), 0.06, RAIL_N)

    def uprights(po):
        for st in po["at"]:
            done = []
            for q in po.get("only", QUARTERS):
                u = at(q, st, po["D"])
                if any(near(u, v) < 0.3 for v in done):
                    continue
                done.append(u)
                (_, _), (nx, ny), _ = k["base"](u)
                z0, z1 = po["z"]
                hw, hd = po.get("half", (0.7, 0.7))
                box(po["mat"], P(u, d_(po["D"]), (z0 + z1) / 2), ((nx, ny, 0), (-ny, nx, 0), (0, 0, 1)), (hd, hw, (z1 - z0) / 2))

    def column(co):
        r0, r1 = co["r"] if isinstance(co["r"], tuple) else (co["r"], co["r"])
        z0, z1 = co["z"]
        n = co.get("n", 14)
        every = co.get("seams", 12.0)
        m = max(1, int(round((z1 - z0) / every))) if every else 1
        for st in co["at"]:
            for q in co.get("only", QUARTERS):
                x, y, _ = P(at(q, st, co["D"]), d_(co["D"]), 0)
                ring = lambda f: [(x + (r0 + (r1 - r0) * f) * math.cos(2 * math.pi * i / n), y + (r0 + (r1 - r0) * f) * math.sin(2 * math.pi * i / n), z0 + (z1 - z0) * f) for i in range(n)]
                for j in range(m):
                    # (A dark joint at the foot of each length.)
                    j0 = 0.35 / (z1 - z0) if j and co.get("seams") else 0.0
                    levels = [(j / m, j / m + j0, "plaster")] if j0 else []
                    for f0, f1, mat in (*levels, (j / m + j0, (j + 1) / m, co["mat"])):
                        a, b = ring(f0), ring(f1)
                        for i in range(n):
                            i2 = (i + 1) % n
                            t = 2 * math.pi * (i + 0.5) / n
                            face(mat, [a[i], a[i2], b[i2], b[i]], (math.cos(t), math.sin(t), 0))
                face(co["mat"], ring(1.0), (0, 0, 1))
                if co.get("hung"):
                    # (A lamp under a ceiling: its underside.)
                    face(co["mat"], ring(0.0)[::-1], (0, 0, -1))

    def side_wall(sw):
        # A wall across the rows at a station (a profile of (D, z)).
        for q in sw.get("only", QUARTERS):
            if FLATS:
                acc(sw["mat"]).poly([P(at(q, sw["at"], D), d_(D), z) for D, z in sw["pts"]])
                continue
            u, pts = at(q, sw["at"]), [(d_(D), z) for D, z in sw["pts"]]
            if not sw.get("thick"):
                side_poly(sw["mat"], u, pts)
                continue
            # (Seen from either side, each its own light: two faces of it, its
            # edges between them.)
            h = feet_to_u(u, sum(d for d, _ in pts) / len(pts), sw["thick"]) / 2
            for v in (u - h, u + h):
                side_poly(sw["mat"], v, pts)
            for (d0, z0), (d1, z1) in zip(pts, [*pts[1:], pts[0]]):
                acc(sw["mat"]).poly([P(u - h, d0, z0), P(u + h, d0, z0), P(u + h, d1, z1), P(u - h, d1, z1)])

    # ---- Seats on the floor ----
    def block(bl):
        cx, cy = bl["at"]
        t = math.radians(bl["face"])
        fx, fy = math.cos(t), math.sin(t)  # the way they look
        ax, ay = -fy, fx  # along the row
        q3 = lambda a, b, z: (cx + ax * a - fx * b, cy + ay * a - fy * b, z)
        w, rows, pitch = bl.get("w", 0.0), bl["rows"], bl.get("pitch", 0.0)
        z0, rise, foot = bl.get("z0", 0.0), bl.get("rise", 0.0), bl.get("foot", 0.0)
        cuts = [(c, bl.get("aisleW", 3.6) / 2) for c in bl.get("aisles", ())]
        pn = bl.get("panel")
        top, front = bl.get("mats", ("tread", "riser"))
        if bl.get("bent"):
            ln = bl["bent"].get("lean", 0.0)
            bent(bl, bl["bent"], lambda a, b, z: q3(a + ln * b, b, z), (fx, fy), (ax, ay))
            return
        if bl.get("within"):
            within(bl, q3, w, rows, pitch, z0, rise, cuts, (fx, fy), (ax, ay))
            side_rails(bl, q3, w, rows * pitch, z0, z0 + (rows - 1) * rise)
            return
        ends_ = bl.get("ends") or [(0.0, -w / 2, w / 2)]
        for r in range(rows):
            b0, b1 = r * pitch, (r + 1) * pitch
            z = z0 + r * rise
            lo, hi = (line((b0 + b1) / 2, [(e[0], e[i]) for e in ends_]) for i in (1, 2))
            pieces = k["runs_x"](lo, hi, cuts, 12.0)
            if z - foot > 0.02:
                for a0, a1, gap in pieces:
                    face(bl.get("stepMat", top) if gap else top, [q3(a0, b0, z), q3(a1, b0, z), q3(a1, b1, z), q3(a0, b1, z)], (0, 0, 1))
                    zb = z - rise if r and not bl.get("ends") else foot
                    if bl.get("deep"):
                        zb = max(zb, z - bl["deep"])
                    face(front, [q3(a0, b0, zb), q3(a1, b0, zb), q3(a1, b0, z), q3(a0, b0, z)], (fx, fy, 0))
                for a0, s in ((lo, -1), (hi, 1)):
                    zs = max(foot, z - bl["deep"]) if bl.get("deep") else foot
                    face(front, [q3(a0, b0, zs), q3(a0, b1, zs), q3(a0, b1, z), q3(a0, b0, z)], (ax * s, ay * s, 0))
                if bl.get("deep") and z - bl["deep"] > foot:
                    face(front, [q3(lo, b0, z - bl["deep"]), q3(hi, b0, z - bl["deep"]), q3(hi, b1, z - bl["deep"]), q3(lo, b1, z - bl["deep"])], (0, 0, -1))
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
                n = int((a1 - a0 - 0.2) / bl.get("seatW", SW)) if bl.get("kind", "dark") else 0
                for j in range(n):
                    a = (a0 + a1) / 2 + (j - (n - 1) / 2) * bl.get("seatW", SW)
                    x, y, _ = q3(a, b1 - 1.0, 0)
                    seats.append((x, y, z + 1.45, fx, fy, one_of(bl, r, a, bl.get("kind", "dark"))))
        ztop = z0 + (rows - 1) * rise
        side_rails(bl, q3, w, rows * pitch, z0, ztop)
        if ztop - foot > 0.02:
            face(front, [q3(lo, rows * pitch, foot), q3(hi, rows * pitch, foot), q3(hi, rows * pitch, ztop), q3(lo, rows * pitch, ztop)], (-fx, -fy, 0))

    def one_of(bl, r, a, kind):
        # (What the seat so far along row r is, in a block of many colors.)
        mix = bl.get("mix")
        return mixed(mix, r, kind, bl["rows"])(a + 7.3 * bl["at"][0] + 3.1 * bl["at"][1]) if mix and kind in mix else kind

    def side_rails(bl, q3, w, back, z0, ztop):
        # One down each side of a block of rows (so far back only, by its third
        # entry), from its first row's floor up to its last's.
        if not bl.get("rail"):
            return
        h, rm = bl["rail"][:2]
        t = bl["rail"][2] / back if len(bl["rail"]) > 2 else 1.0
        for a0 in (-w / 2, w / 2):
            a, b = q3(a0, 0.3, z0), q3(a0, back * t, z0 + (ztop - z0) * t)
            for f in (0.5, 1.0):
                pipe(rm, (a[0], a[1], a[2] + h * f), (b[0], b[1], b[2] + h * f), 0.07, RAIL_N)
            for i in range(5):
                x, y, z = [p + (q_ - p) * i / 4 for p, q_ in zip(a, b)]
                pipe(rm, (x, y, z), (x, y, z + h), 0.06, RAIL_N)

    def bent(bl, bn, q3, f, a_):
        # A block turned round at its sides, each row its own shape between
        # the first's front and the last's back.
        rows = bl["rows"]
        top, front = bl.get("mats", ("tread", "riser"))
        side = bn.get("side", front)
        val = lambda pts, r: line(r, [(p[0], p[1]) for p in pts])

        def shape(r):
            # (Its line at row r's front, one way out: [(along, back), ...].)
            t = r / rows
            return [(p[0] + (q[0] - p[0]) * t, p[1] + (q[1] - p[1]) * t) for p, q in zip(bn["front"], bn["back"])]

        def pick(r, a):
            # The point so far along that line.
            pts, s = shape(r), abs(a)
            for i, ((a0, b0), (a1, b1)) in enumerate(zip(pts, pts[1:])):
                if s <= a1 or i == len(pts) - 2:
                    return (a, b0 + (b1 - b0) * (s - a0) / (a1 - a0))

        # (How high the floor of row r is at a point, z where it is level.)
        tilt = bn.get("tilt", 0.0)
        high = lambda z, r, p: z + tilt * p[0] * (1 - max(0, r) / (rows - 1)) if tilt else z
        z = bl.get("z0", 0.0)
        half = bl.get("aisleW", 3.6) / 2
        for r in range(rows):
            if r:
                z += [h for r0, h in bn["rises"] if r0 <= r][-1]
            zb = 0.0 if not r else z - [h for r0, h in bn["rises"] if r0 <= r][-1]
            e0, e1 = val(bn["edge"], r), val(bn["edge"], r + 1)
            if e1 - e0 > 3.0:
                e0 = e1
            mids = [p[0] for p in shape(r + 0.5)[1:-1]]
            # (Its own bends, its aisles' two sides.)
            ways_ = sorted({c * s for w in bn["aisles"] for c in (val(w["at"] if isinstance(w, dict) else w, r + 0.5),) for s in ((w["way"],) if isinstance(w, dict) else (-1, 1))})
            e = min(e0, e1)
            cuts = sorted({-e, e, *(m * s for m in mids for s in (-1, 1) if m < e), *(c + o for c in ways_ for o in (-half, half))})
            sat = [k_ for r0, k_ in bn["kinds"] if r0 <= r][-1]
            mid = bn.get("mid", 0.0)
            if mid:
                cuts = sorted({c for c in cuts if abs(c) > mid + 0.05} | {-mid, mid})
                for s in (-1, 1):
                    p, q_ = pick(r, mid * s), pick(r + 1, mid * s)
                    face(side, [q3(*p, 0.0), q3(*q_, 0.0), q3(*q_, high(z, r, q_)), q3(*p, high(z, r, p))], (-a_[0] * s, -a_[1] * s, 0))
            for a0, a1 in zip(cuts, cuts[1:]):
                m = (a0 + a1) / 2
                if abs(m) < mid:
                    continue
                aisle = any(abs(m - c) < half for c in ways_)
                l0, l1 = (-e0 if a0 == -e else a0), (e0 if a1 == e else a1)
                h0, h1 = (-e1 if a0 == -e else a0), (e1 if a1 == e else a1)
                p0, p1, p2, p3 = pick(r, l0), pick(r, l1), pick(r + 1, h1), pick(r + 1, h0)
                face(bl.get("stepMat", "concreteL") if aisle else top, [q3(*p, high(z, r, p)) for p in (p0, p1, p2, p3)], (0, 0, 1))
                face(front, [q3(*p0, high(zb, r - 1, p0) if r else 0.0), q3(*p1, high(zb, r - 1, p1) if r else 0.0), q3(*p1, high(z, r, p1)), q3(*p0, high(z, r, p0))], (*f, 0))
                if aisle and bl.get("stepEdge"):
                    face(bl["stepEdge"], [q3(p[0], p[1] - 0.02, high(z, r, p) - d) for p, d in ((p0, 0.3), (p1, 0.3), (p1, 0.0), (p0, 0.0))], (*f, 0))
                if aisle or bn.get("smooth"):
                    continue
                # (Its seats, square to its own line.)
                b0, b1 = pick(r + 1, a0), pick(r + 1, a1)
                ln = math.hypot(b1[0] - b0[0], b1[1] - b0[1])
                ta, tb = (b1[0] - b0[0]) / ln, (b1[1] - b0[1]) / ln
                sw = bl.get("seatW", SW)
                n = int((ln - 0.3) / sw)
                for j in range(n):
                    t = ln / 2 + (j - (n - 1) / 2) * sw
                    x, y, _ = q3(b0[0] + ta * t + tb * 1.0, b0[1] + tb * t - ta * 1.0, 0)
                    seats.append((x, y, high(z, r, (m + t,)) + 1.45, f[0] * ta + a_[0] * tb, f[1] * ta + a_[1] * tb, one_of(bl, r, m + t, sat)))
            if bn.get("smooth"):
                ends_ = sorted({-e, e, *(c + o for c in ways_ for o in (-half, half) if abs(c + o) < e), *((-mid, mid) if mid else ())})
                for a0, a1 in zip(ends_, ends_[1:]):
                    m = (a0 + a1) / 2
                    if abs(m) < mid or any(abs(m - c) < half for c in ways_):
                        continue
                    ln_ = [pick(r + 1, a) for a in (a0, *(c for c in cuts if a0 < c < a1), a1)]
                    far_ = [0.0]
                    for p, q_ in zip(ln_, ln_[1:]):
                        far_.append(far_[-1] + math.dist(p, q_))
                    sw = bl.get("seatW", SW)
                    n, i = int((far_[-1] - 0.3) / sw), 0
                    for j in range(n):
                        t = far_[-1] / 2 + (j - (n - 1) / 2) * sw
                        while i < len(far_) - 2 and far_[i + 1] < t:
                            i += 1
                        (pa, pb), (qa, qb) = ln_[i], ln_[i + 1]
                        d = far_[i + 1] - far_[i]
                        ta, tb, t = (qa - pa) / d, (qb - pb) / d, t - far_[i]
                        x, y, _ = q3(pa + ta * t + tb * 1.0, pb + tb * t - ta * 1.0, 0)
                        seats.append((x, y, high(z, r, (pa + ta * t,)) + 1.45, f[0] * ta + a_[0] * tb, f[1] * ta + a_[1] * tb, one_of(bl, r, m + t, sat)))
            for s in (-1, 1):
                p, q_ = pick(r, e0 * s), pick(r + 1, e1 * s)
                face(side, [q3(*p, 0.0), q3(*q_, 0.0), q3(*q_, high(z, r, q_)), q3(*p, high(z, r, p))], (a_[0] * s, a_[1] * s, 0))
        rl = bn.get("rail")
        if rl:
            # (A rail up each side of it.)
            h, rm = rl
            zs = [bl.get("z0", 0.0)]
            for r in range(1, rows + 1):
                zs.append(zs[-1] + [d for r0, d in bn["rises"] if r0 <= r][-1])
            outs = [(lambda r: val(bn["edge"], r)), (lambda r: bn["mid"])][: 2 if bn.get("mid") else 1]
            for out, s in ((o, s) for o in outs for s in (-1, 1)):
                for r0 in range(0, rows, 3):
                    r1 = min(rows, r0 + 3)
                    a, b = (q3(*pick(r, out(r) * s), zs[min(r, rows - 1)]) for r in (r0, r1))
                    for g in (0.5, 1.0):
                        pipe(rm, (a[0], a[1], a[2] + h * g), (b[0], b[1], b[2] + h * g), 0.07, RAIL_N)
                    pipe(rm, a, (a[0], a[1], a[2] + h), 0.06, RAIL_N)

    def within(bl, q3, w, rows, pitch, z0, rise, cuts, f, a_):
        # A block whose rows are cut to a curve behind them: each row's floor
        # as long as it may be at its front and at its back.
        cx, cy = bl["at"]
        top, front = bl.get("mats", ("tread", "riser"))
        ring = [P(u, d_(bl["within"]), 0) for u in us_of(0.0, L, 6.0)]
        ring = [((x - cx) * a_[0] + (y - cy) * a_[1], -(x - cx) * f[0] - (y - cy) * f[1]) for x, y, _ in ring]

        def reach(b):
            # (How far along the row it may go either way, so far back.)
            hit = [p[0] + (q[0] - p[0]) * (b - p[1]) / (q[1] - p[1]) for p, q in zip(ring, ring[1:]) if (p[1] - b) * (q[1] - b) < 0]
            lo, hi = max([h for h in hit if h < 0], default=0.0), min([h for h in hit if h >= 0], default=0.0)
            return max(-w / 2, lo), min(w / 2, hi)

        def mid(b):
            # (How far the floor between its two halves goes each way, there.)
            ln = bl["mid"]
            for (ba, ma), (bb, mb) in zip(ln, ln[1:]):
                if b <= bb:
                    return ma + (mb - ma) * (b - ba) / (bb - ba)
            return ln[-1][1]

        for r in range(rows):
            b0, b1 = r * pitch, (r + 1) * pitch
            z = z0 + r * rise
            (l0, h0), (l1, h1) = reach(b0), reach(b1)
            if h1 - l1 < 2.0:
                break
            parts = [((l0, h0), (l1, h1))]
            if bl.get("mid"):
                m0, m1 = mid(b0), mid(b1)
                parts = [((l0, -m0), (l1, -m1)), ((m0, h0), (m1, h1))]
            holes = cuts + [((g0 + g1) / 2, (g1 - g0) / 2) for (r0, r1), g0, g1 in bl.get("open", ()) if r0 <= r < r1]
            for (l0, h0), (l1, h1) in parts:
                if h1 - l1 < 1.0 or h0 - l0 < 1.0:
                    continue
                if z > 0.02:
                    # (Its floor: its aisles' - bl's "stepMat" - another's.)
                    sm = bl.get("stepMat")
                    ax_ = sorted((c - w_, c + w_) for c, w_ in cuts if sm and max(l0, l1) < c - w_ and c + w_ < min(h0, h1))
                    xs = [(l0, l1), *((v, v) for ab in ax_ for v in ab), (h0, h1)]
                    for i, (p0, p1) in enumerate(zip(xs, xs[1:])):
                        face(sm if i % 2 else top, [q3(p0[0], b0, z), q3(p1[0], b0, z), q3(p1[1], b1, z), q3(p0[1], b1, z)], (0, 0, 1))
                    zb = z - rise if r and z - rise > 0.02 else 0.0
                    face(front, [q3(l0, b0, zb), q3(h0, b0, zb), q3(h0, b0, z), q3(l0, b0, z)], (*f, 0))
                    for (a0, a1), s in (((l0, l1), -1), ((h0, h1), 1)):
                        face(bl.get("side", front), [q3(a0, b0, 0), q3(a1, b1, 0), q3(a1, b1, z), q3(a0, b0, z)], (a_[0] * s, a_[1] * s, 0))
                    if r == rows - 1:
                        face(front, [q3(l1, b1, 0), q3(h1, b1, 0), q3(h1, b1, z), q3(l1, b1, z)], (-f[0], -f[1], 0))
                if not bl.get("kind", "dark"):
                    continue
                for a0, a1, gap in _merge(k["runs_x"](max(l0, l1), min(h0, h1), holes, 1e3)):
                    n = 0 if gap else int((a1 - a0 - 0.2) / bl.get("seatW", SW))
                    for j in range(n):
                        x, y, _ = q3((a0 + a1) / 2 + (j - (n - 1) / 2) * bl.get("seatW", SW), b1 - 1.0, 0)
                        seats.append((x, y, z + 1.45, *f, bl.get("kind", "dark")))

    def _merge(pieces):
        out = []
        for a, b, g in pieces:
            if out and out[-1][2] == g and abs(out[-1][1] - a) < 1e-6:
                out[-1] = (out[-1][0], b, g)
            else:
                out.append((a, b, g))
        return out

    # ---- Hung from the roof ----
    def hung(h):
        pts, sd = h["line"], h["side"]
        n = len(pts)
        dirs = []
        for (ax, ay), (bx, by) in zip(pts, pts[1:]):
            ln = math.hypot(bx - ax, by - ay)
            dirs.append(((bx - ax) / ln, (by - ay) / ln, ln))
        # (Each corner's way back: square to both its runs.)
        out = []
        for i in range(n):
            d0, d1 = dirs[max(0, i - 1)], dirs[min(n - 2, i)]
            mx, my = -(d0[1] + d1[1]) * sd, (d0[0] + d1[0]) * sd
            m2 = (mx * mx + my * my) / 2
            out.append((mx / m2, my / m2))
        q = lambda i, w, z: (pts[i][0] + out[i][0] * w, pts[i][1] + out[i][1] * w, z)
        for mat, sect in h["sect"]:
            for i in range(n - 1):
                for (w0, z0), (w1, z1) in zip(sect, sect[1:]):
                    acc(mat).poly([q(i, w0, z0), q(i + 1, w0, z0), q(i + 1, w1, z1), q(i, w1, z1)])
        for i in (0, n - 1):
            if h.get("ends"):
                mat, sect = h["ends"]
                # (Two sheets: one looks out, one in.)
                dx, dy, _ = dirs[0] if i == 0 else dirs[-1]
                for o in (0.0, -0.3 if i == 0 else 0.3):
                    acc(mat).poly([(x + dx * o, y + dy * o, z) for x, y, z in (q(i, w, z) for w, z in sect)])

        def along(w, every, from_=0.5):
            # So many feet apart along it, that far back: (x, y, ways).
            p2 = [q(i, w, 0) for i in range(n)]
            s = [0.0]
            for a, b in zip(p2, p2[1:]):
                s.append(s[-1] + math.hypot(b[0] - a[0], b[1] - a[1]))
            m = int(s[-1] / every)
            j = 0
            for k_ in range(m):
                t = (s[-1] - m * every) / 2 + (k_ + from_) * every
                while j < n - 2 and s[j + 1] < t:
                    j += 1
                f = (t - s[j]) / (s[j + 1] - s[j])
                a, b = p2[j], p2[j + 1]
                yield t, a[0] + (b[0] - a[0]) * f, a[1] + (b[1] - a[1]) * f, dirs[j]

        gaps_ = h.get("gaps", ())
        for w, z in h.get("rows", ()):
            for t, x, y, d in along(w, h.get("seatW", SW)):
                if not any(abs(t - g) < 1.8 for g in gaps_):
                    seats.append((x, y, z + 1.45, d[1] * sd, -d[0] * sd, h.get("kind", "upper")))
        for w, z, hi in h.get("rail", ()):
            for i in range(n - 1):
                pipe("steel", q(i, w, z + hi), q(i + 1, w, z + hi), 0.08, RAIL_N)
        fn = h.get("fins")
        if fn:
            # (Walls across it, square to its front.)
            for t, x, y, d in along(0.0, fn["every"], 0.0):
                bx, by = -d[1] * sd, d[0] * sd
                acc(fn["mat"]).poly([(x + bx * w, y + by * w, z) for w, z in fn["pts"]])
        hg = h.get("hangers")
        if hg:
            for w in hg["at"]:
                for _, x, y, _ in along(w, hg["every"]):
                    pipe("steel", (x, y, hg["z"]), (x, y, hg["top"] if "top" in hg else k["fan_z"](x, y)), 0.14, 4)

    for h in spec.get("hung", ()):
        hung(h)
    for part, fn in (("decks", deck), ("ports", port), ("rooms", room_run), ("strips", strip), ("posts", uprights), ("columns", column), ("walls", side_wall), ("slants", slant_wall)):
        for one in spec.get(part, ()):
            bowed(one, fn)
    for bl in spec.get("blocks", ()):
        block(bl)

    def lamp(lp):
        for st in lp["at"]:
            for q in lp.get("only", QUARTERS):
                x, y, _ = P(at(q, st, lp["D"]), d_(lp["D"]), 0)
                lamps.append((x, y, lp["z"], lp.get("lit", 1.0), None))

    for lp in spec.get("lamps", ()):
        bowed(lp, lamp)
    for pn in spec.get("panels", ()):
        if pn["mat"] == "ribbon":
            # (A ribbon board off the rings: the picture along it by the feet
            # as on theirs, its middle in the middle, the right way round for
            # whoever it faces. Its foot's two corners first, then its top's.
            # along: one piece of a long one, its middle so many feet to the
            # right of the picture's.)
            q = list(pn["pts"])
            if (q[1][0] - q[0][0]) * pn["out"][1] - (q[1][1] - q[0][1]) * pn["out"][0] < 0:
                q = [q[1], q[0], q[3], q[2]]
            h = math.dist(q[0], q[1]) / 2 / k["RIBBON_ROUND"]
            m = (k["RIBBON_MID"] + pn.get("along", 0.0)) / k["RIBBON_ROUND"]
            acc("ribbon").poly(q[::-1], [(m - h, 1), (m + h, 1), (m + h, 0), (m - h, 0)])
            continue
        face(pn["mat"], pn["pts"], pn.get("out", (0, 0, -1)))
    for cb in spec.get("cables", ()):
        for a, b in zip(cb["line"], cb["line"][1:]):
            pipe(cb["mat"], a, b, cb.get("r", 0.1), cb.get("n", 4))
    for pb in spec.get("boxes", ()):
        (x0, x1), (y0, y1), (z0, z1) = pb["x"], pb["y"], pb["z"]
        box(pb["mat"], ((x0 + x1) / 2, (y0 + y1) / 2, (z0 + z1) / 2), ((1, 0, 0), (0, 1, 0), (0, 0, 1)), ((x1 - x0) / 2, (y1 - y0) / 2, (z1 - z0) / 2))
    for rd_ in spec.get("rounds", ()):
        (cx, cy), r_, (z0, z1), n = rd_["at"], rd_["r"], rd_["z"], rd_.get("n", 24)
        ring = lambda r, z: [(cx + r * math.cos(2 * math.pi * i / n), cy + r * math.sin(2 * math.pi * i / n), z) for i in range(n)]
        a, b = ring(r_, z0), ring(r_, z1)
        for i in range(n):
            t = 2 * math.pi * (i + 0.5) / n
            face(rd_["mat"], [a[i], a[(i + 1) % n], b[(i + 1) % n], b[i]], (math.cos(t), math.sin(t), 0))
        face(rd_["mat"], b, (0, 0, 1))
        if rd_.get("foot"):
            face(rd_["mat"], a, (0, 0, -1))
        for j, (m, r) in enumerate(rd_.get("top", ())):
            face(m, ring(r, z1 + 0.03 * (j + 1)), (0, 0, 1))
    # Explicit points for stands that change pitch independently on
    # each side of a mitre. Same (x,y,z,fx,fy,kind) as row_seats.
    seats.extend(spec.get("placedSeats", ()))
    print("decks: seats", len(seats))
    return {"seats": seats, "exits": exits, "lamps": lamps, "portal_lamps": portal_lamps}
