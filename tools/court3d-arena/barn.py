"""Williams Arena, Minnesota. Dimensions and sources in barn.md.

Use bowl.py's court frame. The ends of the gallery reach farther back
than the sides, with a media corner on the home end. The student end
has three deep banks and two short wedges at their backs.
"""
import os
from math import ceil, dist, hypot

# Clockwise from the home end. Each straight bank and each corner owns
# its rows. Rows behind the cross aisle change from chairs to benches.
LOWER = (
    (104, 105, 106, 107), (108,), (110, 111, 112), (114,),
    (115, 116, 117, 118), (119,), (120, 101, 102), (103,),
)
UPPER = (
    (205, 206, 207, 208, 209, 210), (), (211, 212, 213, 214, 215), (),
    (216, 217, 218, 219, 220, 221), (222, 223), (224, 201, 202), (203, 204),
)


# Midcourt chair pattern from the balcony and refinish views (barn.md).
# Read upward from the first plain row. Intervals include both ends,
# in chairs from the center line, reflected across that line.
ACCENT = (
    ((3, 8),), ((3, 8),), ((4, 7), (0, 2)), ((4, 7), (0, 1)),
    ((3, 6), (0, 0)), ((1, 5),), ((1, 5),),
)


def outline(t, upper):
    # Mitres recede with the banks. The second deck returns square on
    # the student end. Its outside corners have no numbered seats there.
    if upper:
        x, y, left, right = 98+35*t, 70+29*t, 24+6*t, 6+4*t
    else:
        x, y, left, right = 63+66*t, 40+60*t, 14+37*t, 14+37*t
    return [(47+a, 25+b) for a, b in (
        (-x+left, -y), (x-right, -y), (x, -y+right), (x, y-right),
        (x-right, y), (-x+left, y), (-x, y-left), (-x, -y+left))]


# Estimated rake constrained by views below the balcony (barn.md).
def lower_height(t):
    return 1.1 + 21*t + 2*t*t


def roof(y):
    return 94-32*(y/105)**2


def vault_height(y):
    """Underside at a court y, interpolating the baked 15 ft facets."""
    offset = abs(y-25)
    start = 15*(offset//15)
    return roof(start)+(roof(start+15)-roof(start))*(offset-start)/15


def building(*, raised=None, labels=None):
    from barn_deck import DROP, surround
    if raised is None:
        # Offline fit check only. The live surround is still at court height.
        raised = os.environ.get("BARN_DECK_CHECK") == "1"

    seats, panels, cables = [], [], []

    def face(mat, points, normal, **kwargs):
        panels.append(dict(mat=mat, pts=points, out=normal, **kwargs))

    def pipe(line, radius=0.06, mat="black"):
        cables.append(dict(line=line, mat=mat, r=radius, n=4))

    # Reserve a half seat pitch around the gallery steel. Use the
    # pipe's circumscribed radius regardless of its mesh rotation.
    posts = [(x, 25+s*67) for x in (-73, 167) for s in (-1, 1)]
    radius = .6

    def bank(i, sections, upper):
        end = i in (2, 6)
        corner = i % 2
        if upper:
            rows = 16 if i == 6 else 15 if end or corner else 12
            first = 1
        else:
            rows = (27, 29, 32, 28, 27, 22, 30, 22)[i]
            first = (2, 2, 1, 2, 2, 8, 1, 8)[i]
        # Section widths from the seating map, normalized along each flat.
        div = [j/len(sections) for j in range(len(sections)+1)] if sections else [0, 1]
        sideline = not upper and i in (0, 4)
        if not upper and i == 2:
            div = [0, .34, .66, 1]
        if not upper and i == 6:
            div = [0, .32, .68, 1]

        def ends(t):
            pts = outline(t, upper)
            return pts[i], pts[(i+1) % 8]

        (ax, ay), (bx, by) = ends(0)
        length = hypot(bx-ax, by-ay)
        fx, fy = (ay-by)/length, (bx-ax)/length
        inward = (fx, fy, 0)
        up = (0, 0, 1)

        def at(t, u, z):
            (x, y), (xx, yy) = ends(t)
            return (x+(xx-x)*u, y+(yy-y)*u, z)

        def wall(mat, t, a, b, low, high, **kwargs):
            face(mat, [at(t, a, low), at(t, b, low),
                       at(t, b, high), at(t, a, high)], inward, **kwargs)

        if upper:
            wall("slab", 0, 0, 1, 27, 31.5)
            wall("ribbon", -.002, 0, 1, 27.6, 30.5, along=(ax+bx)/2-47)
            face("suiteCeil", [at(0, 0, 27), at(0, 1, 27),
                               at(1, 1, 45), at(1, 0, 45)], (0, 0, -1))
            pipe([at(0, 0, 32.7), at(0, 1, 32.7)])
            for j in range(ceil(length/6)):
                u = j/ceil(length/6)
                pipe([at(0, u, 31.5), at(0, u, 32.7)])
        else:
            wall("fascia", 0, 0, 1, -DROP if raised else 0, 1.1)

        # Leave a landing before the first bench row without deleting
        # an entire numbered row. Keep both decks within their footprints.
        landing = (2 if i == 6 else 3) if upper else 22-first+1
        extra = 1 if sections and (upper or i in (0, 4)) else 0
        last = 31.5 if upper else 1.1
        for r in range(rows):
            t = (r + (extra if r > landing else 0))/(rows+extra)
            back = (r+1 + (extra if r >= landing else 0))/(rows+extra)
            frac = r/rows
            z = 31.5+18*frac if upper else lower_height(frac)
            w = dist(*ends(t))
            row = first+r
            sit = back - .5/(rows+extra)
            if sideline:
                # Aisles flank the midcourt block. Ticket sections meet
                # inside it, with no stair at the half-court line.
                half = (21*1.75 + 2*1.9) / (2*w)
                div = [0, .5-half, .5+half, 1]
            for j, (a, b) in enumerate(zip(div, div[1:])):
                section = sections[j] if sections else None
                # Stairs flank each block. Portal mouths widen the stairs
                # into access wells at the recorded entry rows.
                entry = (3 if i == 6 else 4) if upper else (6 if i == 2 else 12)
                mouth = (not corner and (upper or i != 6)
                         and entry <= row < entry+4)
                gap = (4.3 if mouth else 1.9)/w
                lo, hi = a+gap, b-gap
                if hi <= lo:
                    lo = hi = (a+b)/2
                # Share the exact jambs at adjacent treads as banks widen.
                rear_a, rear_b = a, b
                rear_lo, rear_hi = lo, hi
                if mouth:
                    rear_w = dist(*ends(back))
                    if sideline:
                        # The midcourt stairs stay a fixed distance from center.
                        if a:
                            rear_a = .5 + (a-.5)*w/rear_w
                        if b < 1:
                            rear_b = .5 + (b-.5)*w/rear_w
                    rear_lo = rear_a + (lo-a)*w/rear_w
                    rear_hi = rear_b - (b-hi)*w/rear_w
                    # Meet the preceding tread, even on a nonlinear rake.
                    start = (entry-first-1)/rows
                    stop = (r+1)/rows
                    foot = 31.5+18*start if upper else lower_height(start)
                    top = (31.5+18*stop if upper else lower_height(stop))+.8
                for l, h, rl, rh, mat in ((a, lo, rear_a, rear_lo, "concrete"),
                                          (lo, hi, rear_lo, rear_hi, "tread"),
                                          (hi, b, rear_hi, rear_b, "concrete")):
                    if h <= l:
                        continue
                    if mouth and mat == "concrete" and sections:
                        # Recess the access floor and close its sides.
                        face("tunnelFloor", [at(t, l, foot), at(t, h, foot),
                                             at(back, rh, foot), at(back, rl, foot)], up)
                        u = h if l == a else l
                        rear_u = rh if l == a else rl
                        sign = 1 if l == a else -1
                        face("tunnelWall", [at(t, u, foot), at(back, rear_u, foot),
                                            at(back, rear_u, top), at(t, u, z+.8)],
                             (-fy*sign, fx*sign, 0))
                        pipe([at(t, u, z+.8), at(back, rear_u, top)])
                        if row == entry+3:
                            wall("tunnelWall", back, rl, rh, foot, top)
                        continue
                    if r:
                        wall("riser", t, l, h, last, z)
                    face(mat, [at(t, l, z), at(t, h, z),
                               at(back, rh, z), at(back, rl, z)], up)
                if not section or (section == 120 and row < 2):
                    continue
                if row == 30 and section in (102, 120):
                    continue
                if section in (204, 222) and row > (13 if section == 204 else 12):
                    continue
                if upper and section in (203, 223) and row < 4:
                    continue
                kind = ("upper" if row <= 3 else "bench") if upper else (
                    "bench" if row > 23 else "lower")
                # The student corner sections split off from the backs
                # of the 110 and 112 banks at the top of the diagonal.
                if i == 2 and not upper and j != 1 and row >= (24 if j == 0 else 23):
                    gap_u = 1.8/w
                    mid = (lo+hi)/2
                    spans = [(lo, mid-gap_u), (mid+gap_u, hi)]
                else:
                    spans = [(lo, hi)]
                for start, stop in spans:
                    pitch = 1.55 if kind == "bench" else 1.75
                    n = int((stop-start)*w / pitch)
                    center = sideline and j == 1 and not mouth and kind == "lower"
                    if center:
                        n = 21
                    for k in range(n):
                        u = start+(stop-start)*(k+.5)/n
                        x, y, height = at(sit, u, z+1.45)
                        if upper and any(hypot(x-px, y-py) < radius+pitch/2
                                         for px, py in posts):
                            continue
                        accent = (center and 1 <= r <= len(ACCENT) and
                                  any(l <= abs(k-10) <= h for l, h in ACCENT[r-1]))
                        if labels is not None:
                            number = section
                            if sideline:
                                number = sections[0 if j == 0 else 3 if j == 2 else 1 if u < .5 else 2]
                            elif len(spans) == 2 and not upper and i == 2:
                                if j == 0 and start == lo:
                                    number = 109
                                elif j == 2 and stop == hi:
                                    number = 113
                            labels.append((number, row))
                        seats.append((x, y, height, fx, fy, "dark" if accent else kind))
                if upper and row >= 5 and not mouth and j and row < rows:
                    pipe([at(t, a, z), at(t, a, z+2.7),
                          at(back, a, z+2.7+18/rows)])
            last = z

        if i == 2 and not upper:
            # The middle three blocks stop at 32. Continue only the
            # outside halves of the split banks to 34 (109 and 113).
            # Keep the return square and inside the end wall.
            (x, y0), (_, y1) = ends(1)
            width = y1-y0
            run = (x-ends(0)[0][0])/rows
            rise = z-lower_height((rows-2)/rows)
            for side, edge in ((1, y0), (-1, y1)):
                end_y = edge + side*width*div[1]/2
                n = int((abs(end_y-edge)-1.9-1.8)/1.55)
                for k in (1, 2):
                    a, b = x+(k-1)*run, x+k*run
                    h = last+k*rise
                    face("riser", [(a, edge, h-rise), (a, end_y, h-rise),
                                   (a, end_y, h), (a, edge, h)], inward)
                    face("tread", [(a, edge, h), (a, end_y, h),
                                   (b, end_y, h), (b, edge, h)], up)
                    for y, normal in ((edge, -side), (end_y, side)):
                        face("slab", [(a, y, 0), (b, y, 0), (b, y, h),
                                      (a, y, h)], (0, normal, 0))
                    for j in range(n):
                        y = edge+side*(1.9+(j+.5)*(abs(end_y-edge)-3.7)/n)
                        if labels is not None:
                            labels.append((109 if side == 1 else 113, rows+k))
                        seats.append(((a+b)/2, y, h+1.45, fx, fy, "bench"))
                face("slab", [(b, edge, 0), (b, end_y, 0),
                              (b, end_y, h), (b, edge, h)], (1, 0, 0))

    for upper, banks in enumerate((LOWER, UPPER)):
        for i, sections in enumerate(banks):
            bank(i, sections, upper)

    if raised:
        surround(face, outline(0, False))

    # Barrel vault along the court, open steel trusses across it.
    ys = list(range(-105, 106, 15))
    for x in range(-120, 121, 30):
        def node(y, drop):
            return (47+x, 25+y, roof(y)-drop)
        for drop in (1, 7):
            pipe([node(y, drop) for y in ys], .34, "steel")
        for y in ys[:-1]:
            pipe([node(y, 1), node(y, 7), node(y+15, 1)], .16, "steel")
    for y in ys:
        pipe([(47+x, 25+y, roof(y)-1.5) for x in (-135, 135)], .17, "steel")
    for s in (-1, 1):
        for a, b in zip(ys, ys[1:]):
            x = 47+s*135
            face("cream", [(x, 25+a, 0), (x, 25+b, 0),
                           (x, 25+b, roof(b)), (x, 25+a, roof(a))], (-s, 0, 0))
        y = 25+s*105
        for a in range(-135, 135, 15):
            face("cream", [(47+a, y, 0), (62+a, y, 0),
                           (62+a, y, 62), (47+a, y, 62)], (0, -s, 0))
        # Open Barn Lofts. These modules describe the framing, not leases.
        def loft(u, depth, height):
            return (47+u, 25+s*depth, height)

        def front(mat, a, b, d, bottom, top):
            face(mat, [loft(a, d, bottom), loft(b, d, bottom),
                       loft(b, d, top), loft(a, d, top)], (0, -s, 0))

        for a in range(-85, 85, 17):
            b = a+17
            front("cream", a, b, 100, 48, 51)
            front("rail", a, b, 100, 51, 54)
            for z in (51, 54):
                pipe([loft(a, 100, z), loft(b, 100, z)], .09, "trim")
            for u in (a, a+8.5, b):
                if u != b or b == 85:
                    pipe([loft(u, 100, 51), loft(u, 100, 54)], .08, "trim")
            front("riser", a, b, 102.5, 51, 52.5)
            for d, z in ((100, 51), (102.5, 52.5)):
                face("tread", [loft(a, d, z), loft(b, d, z),
                               loft(b, d+2.5, z), loft(a, d+2.5, z)], (0, 0, 1))
                # Static upholstery only. Keep unverified suite inventory
                # out of ticketed crowd placement and row numbering.
                for j in range(7):
                    u = a+1+j*2
                    front("black", u, u+1.9, d+1, z, z+1.4)
                    front("trim", u, u+1.9, d+2.2, z+1.4, z+3)
                    face("trim", [loft(u, d+1, z+1.4), loft(u+1.9, d+1, z+1.4),
                                  loft(u+1.9, d+2.2, z+1.4), loft(u, d+2.2, z+1.4)],
                         (0, 0, 1))
            for u in (a+15, b):
                pipe([loft(u, 100, 54), loft(u, 102.5, 55.5),
                      loft(u, 105, 55.5), loft(u, 105, 52.5)], .08, "trim")
    for x, y in posts:
        pipe([(x, y, 27), (x, y, roof(67)-2)], radius, "steel")

    return {
        "SIDE_BACK": 15, "END_BACK": 16, "OCTAGON": 14,
        "SEAT": "#3d4048", "SEAT_UPPER": "#3d4048",
        "WALL": "plain", "ROOF": "closed", "ROOF_Z": 94,
        "CATWALK_Z": 60, "BANNERS_BACK": 30, "BANNERS_NEAR": True,
        "BANNERS_FAR": 148, "STEEL": "#646c77", "CEIL": "#515862",
        "TRIM": "#7a0019", "TREAD": "#84817d", "CREAM": "#b9aa97",
        "FLOOR_RING": None if raised else {"mat": "tunnelFloor", "r": 105, "under": 6,
                       "steps": (0, .12, .3, .6, 1)},
        "CLOSED": {"across": [(y, roof(y)) for y in ys if y >= 0],
                   "to": (135, 105),
                   "lamps": [(x, 45, roof(45)-8) for x in (5, 10, 15, 30, 35, 40, 55, 60, 65)],
                   "up": [(50, 40, 60, 60, 20, .24)]},
        "DECKS": {"at": {"ribbon": 45, "ribbons": [(27.6, 30.5)],
                         "upper": (45, 31.5), "top": (74, 49.5)},
                  "panels": panels, "cables": cables, "placedSeats": seats},
    }
