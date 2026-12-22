# ONE CITY, off the real map (Overture Maps' - OpenStreetMap's, mostly -
# buildings, water, parks and roads; terrain tiles' heights) into the small
# file the lead-in's look over the city draws (see court3d/city/cityFile.ts):
# only what its shots' cameras can see, in the detail they can see it in.
#   python bake.py sf   (after fetch.py; cities.py says what each city is)
import gzip, io, json, math, os, struct, sys, time, urllib.request
import numpy as np
import pyarrow.parquet as pq
import shapely, shapely.ops
from shapely.geometry import box as sbox
from PIL import Image, ImageDraw
from scipy import ndimage
import cities
from solids import *

RAW = os.environ.get("CITY_RAW", "/tmp/city/raw")
OUT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "../../public/img/cities")
XY, Z, Z0 = 0.25, 0.1, -300.0  # metres a step; the height of a height of 0
ASPECT, SLACK = 16 / 9, 1.12
key = sys.argv[1]
C = cities.CITIES[key]
LAT0, LON0 = C["at"]
KY = 111132.0
KX = 111320.0 * math.cos(math.radians(LAT0))
rng = np.random.default_rng(7)
T = time.time()
def say(*a): print(f"[{time.time()-T:5.1f}]", *a, flush=True)
def xy(lat, lon): return ((lon - LON0) * KX, (lat - LAT0) * KY)

def load(kind, folder=key):
    p = f"{RAW}/{folder}/{kind}.parquet"
    if not os.path.exists(p): return [], np.array([])
    t = pq.read_table(p).to_pydict()
    g = shapely.from_wkb(t.pop("g"))
    g = shapely.transform(g, lambda c: np.column_stack(((c[:, 0] - LON0) * KX, (c[:, 1] - LAT0) * KY)))
    ks = list(t)
    return [dict(zip(ks, v)) for v in zip(*t.values())], g

# THE GROUND'S HEIGHTS, near and far.
def tiles(z, x0, y0, x1, y1, step):
    lon = lambda x: x / KX + LON0
    lat = lambda y: y / KY + LAT0
    n = 2 ** z
    tx = lambda lo: (lo + 180) / 360 * n
    ty = lambda la: (1 - math.asinh(math.tan(math.radians(la))) / math.pi) / 2 * n
    a0, a1 = int(tx(lon(x0))), int(tx(lon(x1)))
    b0, b1 = int(ty(lat(y1))), int(ty(lat(y0)))
    big = np.zeros(((b1 - b0 + 1) * 256, (a1 - a0 + 1) * 256), np.float32)
    os.makedirs("/tmp/city/dem", exist_ok=True)
    for a in range(a0, a1 + 1):
        for b in range(b0, b1 + 1):
            f = f"/tmp/city/dem/{z}_{a}_{b}.png"
            if not os.path.exists(f):
                d = urllib.request.urlopen(f"https://elevation-tiles-prod.s3.amazonaws.com/terrarium/{z}/{a}/{b}.png", timeout=30).read()
                open(f, "wb").write(d)
            im = np.asarray(Image.open(f).convert("RGB"), np.float32)
            big[(b - b0) * 256:(b - b0 + 1) * 256, (a - a0) * 256:(a - a0 + 1) * 256] = im[..., 0] * 256 + im[..., 1] + im[..., 2] / 256 - 32768
    xs = np.arange(x0, x1 + step / 2, step); ys = np.arange(y0, y1 + step / 2, step)
    X = np.array([tx(lon(x)) for x in xs]); Y = np.array([ty(lat(y)) for y in ys])
    gy, gx = np.meshgrid((Y - b0) * 256 - 0.5, (X - a0) * 256 - 0.5, indexing="ij")
    return ndimage.map_coordinates(big, [gy, gx], order=1, mode="nearest")

HALF = C.get("near", 6000)
CX, CY = C.get("mid", (0, 0))
NX0, NY0, NX1, NY1 = CX - HALF, CY - HALF, CX + HALF, CY + HALF
RES = 2048
PX = 2 * HALF / RES

def raster(items, res=RES, half=HALF, mid=(CX, CY), widths=None):
    # (Drawn twice as fine and brought down: soft edges.)
    S = 2
    im = Image.new("L", (res * S, res * S)); d = ImageDraw.Draw(im)
    k = res * S / (2 * half)
    to = lambda c: [((x - mid[0] + half) * k, (mid[1] + half - y) * k) for x, y in np.asarray(c)[:, :2]]
    for i, (g, v) in enumerate(items):
        for p in getattr(g, "geoms", [g]):
            if p.is_empty: continue
            if p.geom_type == "Polygon":
                d.polygon(to(p.exterior.coords), fill=v)
                for r in p.interiors: d.polygon(to(r.coords), fill=0)
            elif p.geom_type == "LineString":
                d.line(to(p.coords), fill=v, width=max(1, int(round(widths[i] * k))), joint="curve")
    return np.asarray(im.resize((res, res), Image.BOX), np.uint8)

# ITS WEATHER, month by month (NASA POWER's climatology): the mean
# temperature (C), what falls (mm a day), cloud and lying snow (shares).
def climate():
    f = f"/tmp/city/climate/{key}.json"
    if not os.path.exists(f):
        os.makedirs(os.path.dirname(f), exist_ok=True)
        q = f"https://power.larc.nasa.gov/api/temporal/climatology/point?parameters=T2M,PRECTOTCORR,CLOUD_AMT,FRSNO&community=RE&latitude={LAT0}&longitude={LON0}&format=JSON"
        open(f, "wb").write(urllib.request.urlopen(q, timeout=60).read())
    p = json.load(open(f))["properties"]["parameter"]
    m = ["JAN", "FEB", "MAR", "APR", "MAY", "JUN", "JUL", "AUG", "SEP", "OCT", "NOV", "DEC"]
    return [[round(p["T2M"][k], 1), round(p["PRECTOTCORR"][k], 2), round(p["CLOUD_AMT"][k] / 100, 2), round(p["FRSNO"][k], 2)] for k in m]
CLIMATE = climate()
# (Desert to forest, by its year's rain in mm: how green what grows by itself
# is, and how leafy its streets.)
RAIN = sum(m[1] for m in CLIMATE) * 30.4
WILD = C.get("wild", min(1.0, max(0.06, (RAIN - 150) / 650)))
LEAFY = C.get("leafy", 0.55 * min(1.0, max(0.12, (RAIN - 100) / 800)))
say("rain", round(RAIN), "mm; wild", round(WILD, 2), "leafy", round(LEAFY, 2))
say("layers")
wp, wg = load("water")
wide = shapely.box(NX0 - 100, NY0 - 100, NX1 + 100, NY1 + 100)
big_water = [(g.intersection(wide), 255) for p, g in zip(wp, wg) if g.geom_type.endswith("Polygon") and p["class"] not in ("swimming_pool", "wastewater", "fountain") and p["name"] not in C.get("dry", ()) and g.intersects(wide)]
ip, ig = load("infrastructure")
piers = [(g, 255) for p, g in zip(ip, ig) if p["class"] == "pier" and g.geom_type.endswith("Polygon")]
water = raster(big_water)
inside = water > 127
sd = ndimage.gaussian_filter(ndimage.distance_transform_edt(inside) - ndimage.distance_transform_edt(~inside), 1.0)
shore = np.clip(128 + sd * PX / 32 * 127, 0, 255).astype(np.uint8)

N_NEAR = 129 if HALF <= 6000 else 193
STEP = 2 * HALF / (N_NEAR - 1)
dem = tiles(13, NX0, NY0, NX1, NY1, STEP)
fine = tiles(13, NX0, NY0, NX1, NY1, PX * 4)  # (south up)
BASE = 0.0 if C.get("sea") else float(np.median(tiles(13, -300, -300, 300, 300, 50)))
wetf = np.asarray(Image.fromarray(water).resize((512, 512), Image.BOX))[::-1] > 200
def calm(h, wet):
    lab, n = ndimage.label(wet)
    for i, sl in enumerate(ndimage.find_objects(lab)):
        m = lab[sl] == i + 1
        if m.sum() > 60:
            v = float(np.percentile(h[sl][m], 20))
            h[sl][m] = 0 if C.get("sea") and v < 4 else v
    return h
fine = calm(fine[:512, :512].copy(), wetf)
if C.get("sea"): fine = np.where(wetf, fine, np.maximum(fine, 1.2))
fine = ndimage.gaussian_filter(fine, 0.7) - BASE
def ground(x, y):
    q = np.array([(np.asarray(y, float) - NY0) / (PX * 4), (np.asarray(x, float) - NX0) / (PX * 4)])
    return ndimage.map_coordinates(fine, q.reshape(2, -1), order=1, mode="nearest").reshape(np.shape(x))

# THE CAMERAS: each shot's, from here to there, over `ms`.
shots = []
for sh in C["shots"]:
    s = dict(sh)
    for k in ("from", "to", "look", "lookTo"):
        if k in s:
            la, lo, z = s[k]; s[k] = [*xy(la, lo), float(z)]
    s.setdefault("to", s["from"]); s.setdefault("lookTo", s["look"])
    # (`here`: its heights are over the ground where it looks.)
    if s.pop("here", False):
        up = float(ground(*s["look"][:2]))
        for k in ("from", "to", "look", "lookTo"): s[k][2] += up
    shots.append(s)
for s in shots:
    # (Low over the ground, or - further down - inside something?)
    for u in (0, 0.5, 1):
        x, y, z = (np.array(s["from"]) * (1 - u) + np.array(s["to"]) * u)
        if z - float(ground(x, y)) < 45: say("A CAMERA LOW:", round(z - float(ground(x, y))), "m over the ground")
views = []
for s in shots:
    for u in (0, 0.33, 0.67, 1):
        P = np.array(s["from"]) * (1 - u) + np.array(s["to"]) * u
        L = np.array(s["look"]) * (1 - u) + np.array(s["lookTo"]) * u
        f = L - P; f /= np.linalg.norm(f)
        r = np.cross(f, (0, 0, 1)); r /= np.linalg.norm(r); up = np.cross(r, f)
        tx = math.tan(math.radians(s["fov"]) / 2) * SLACK
        views.append((P, f, r, up, tx, tx / ASPECT, 640 / math.tan(math.radians(s["fov"]) / 2)))

def seen(P, rad):
    # Points (n, 3) with a radius: in any view, and px a metre at the nearest.
    ok = np.zeros(len(P), bool); px = np.zeros(len(P))
    for V, f, r, up, tx, ty, F in views:
        d = P - V; z = d @ f; x = d @ r; y = d @ up
        m = (z > -rad) & (np.abs(x) < np.maximum(z, 0) * tx + rad * 1.4) & (np.abs(y) < np.maximum(z, 0) * ty + rad * 1.4)
        ok |= m; px = np.maximum(px, np.where(m, F / np.maximum(np.linalg.norm(d, axis=1) - rad, 30), 0))
    return ok, px

# THE BUILDINGS.
say("buildings")
bp, bg = load("building")
pp, pg = load("building_part")
gone = set(C.get("gone", ())); swap = set(C.get("landmark", ()))
def hx(c):
    if not c: return None
    c = c.strip().lstrip("#")
    try:
        if len(c) == 3: c = "".join(q * 2 for q in c)
        return tuple(int(c[i:i + 2], 16) for i in (0, 2, 4))
    except ValueError: return None
parts = {}
for p, g in zip(pp, pg): parts.setdefault(p["building_id"], []).append((p, g))
blocks = []  # (polygon, z0 over ground, height, tags, own id's number, whole's height)
ROOFED = ("dome", "mercedes-benz stadium", "lucas oil", "ford field", "u.s. bank stadium", "us bank stadium", "state farm stadium", "loandepot", "nrg stadium", "at&t stadium", "bc place", "caesars superdome")
clear = [(*xy(la, lo), r) for la, lo, r in C.get("clear", ())]
for i, (p, g) in enumerate(zip(bp, bg)):
    if p["name"] in C.get("as", {}):
        p = {**p, **C["as"][p["name"]]}
        if "height" in C["as"][p["name"]]: parts.pop(p["id"], None)
    if clear and any(math.hypot(g.centroid.x - x, g.centroid.y - y) < r for x, y, r in clear): continue
    if p["is_underground"] or p["name"] in gone or p["name"] in swap or p["id"] in gone: continue
    if p["class"] == "bridge_structure" or (p["height"] or 9) < 0.5: continue
    mine = [q for q in parts.get(p["id"], []) if not q[0]["is_underground"] and (q[0]["height"] or q[0]["num_floors"])]
    area = g.area
    nm = (p["name"] or "").lower()
    if (p["class"] == "stadium" or "stadium" in nm or p["name"] in C.get("open", ())) and area > 14000 and g.geom_type == "Polygon" and not p.get("roof_shape") and not any(q in nm for q in (*ROOFED, "arena", "center", "garden", "centre", "forum")) and not len(mine) > 3:
        # (An open bowl: its stands going down to the field.)
        H = max(p["height"] or 0, 28); o = shapely.Polygon(g.exterior) if area > 0.6 * shapely.Polygon(g.exterior).area else shapely.Polygon(g.convex_hull.exterior)
        d = math.sqrt(o.area) * 0.052; q = {**p, "roof_shape": None, "class": "commercial"}
        for u in range(4):
            a, b = o.buffer(-d * u), o.buffer(-d * (u + 1))
            if b.is_empty: break
            blocks.append((a.difference(b), 0, H * (1 - 0.27 * u), {**q, "roof_color": "#8f9298" if u % 2 else "#9da0a4"}, i, H))
        if not b.is_empty: blocks.append((b, 0, 1.2, {**q, "roof_color": "#4c8a3c"}, i, H))
        continue
    def tall(q, a):
        # (`big`: how high, at least, what covers much ground is where the map
        # has no height.)
        if not q["height"] and not q["num_floors"] and "big" in C and a > C["big"][0]: return C["big"][1]
        # (A height read off the air, long in decimals, is often short: its
        # floors and `kinds` - what a city's hotels are at least - over it.)
        h, f = q["height"], q["num_floors"]
        least = C.get("kinds", {}).get(q.get("class"), 0) if a > 900 else 0
        if h and abs(h - round(h, 2)) < 1e-4: return h
        if h or f: return max(h or 0, f * 3.1 + 1 if f else 0, least)
        return least or (4.5 if a < 60 else C.get("low", 7) + (3 if a > 400 else 0))
    H = tall(p, area)
    if mine and shapely.union_all([q[1] for q in mine]).area > area * 0.6:
        H = max(max(tall(q, 0) for q, _ in mine), 1)
        for q, h in mine:
            m = {**{k: v for k, v in p.items()}, **{k: v for k, v in q.items() if v is not None}, "name": p["name"], **{k: v for k, v in C.get("as", {}).get(p["name"], {}).items() if "color" in k}}
            blocks.append((h, q["min_height"] or 0, tall(q, h.area), m, i, H))
    else:
        # (Its parts not the whole of it: those that stand over it, on it.)
        over = [(q, h) for q, h in mine if (q["height"] or 0) > H + 1.5]
        W = max([H, *(q["height"] for q, _ in over)])
        blocks.append((g, p["min_height"] or 0, H, p, i, W))
        for q, h in over: blocks.append((h, max(q["min_height"] or 0, 0), q["height"], {**p, **{k: v for k, v in q.items() if v is not None}, "name": p["name"], **{k: v for k, v in C.get("as", {}).get(p["name"], {}).items() if "color" in k}}, i, W))
# (Nothing hangs in the air: what the map starts high up, with nothing lower
# reaching up to it from under it or beside it, comes down to what is there.)
hung = set(C.get("hung", ()))
high = [j for j, b in enumerate(blocks) if b[1] > 12 and b[3]["name"] not in hung]
if high:
    tree = shapely.STRtree([b[0] for b in blocks])
    for j in sorted(high, key=lambda j: blocks[j][1]):
        g, lo, H, p, i, W = blocks[j]
        by = [blocks[q] for q in tree.query(g, predicate="dwithin", distance=3) if q != j and blocks[q][1] < lo - 0.5]
        if any(q[2] >= lo - 2 for q in by): continue
        blocks[j] = (g, max((q[2] for q in by if q[0].intersection(g).area > 0.3 * g.area), default=0), H, p, i, W)
cx = shapely.centroid([b[0] for b in blocks]); P2 = np.column_stack((shapely.get_x(cx), shapely.get_y(cx)))
hs = np.array([b[2] for b in blocks]); rad = np.sqrt(shapely.area([b[0] for b in blocks]) / 2) + hs / 2
gz = ground(P2[:, 0], P2[:, 1])
for s in shots:
    for u in np.linspace(0, 1, 7):
        x, y, z = (np.array(s["from"]) * (1 - u) + np.array(s["to"]) * u)
        for j in np.nonzero((np.hypot(P2[:, 0] - x, P2[:, 1] - y) < 160) & (gz + hs > z - 12))[0]:
            if blocks[j][0].distance(shapely.Point(x, y)) < 35: say("A CAMERA IN A BUILDING:", blocks[j][3]["name"], round(hs[j]), "m, shot", shots.index(s))
ok, px = seen(np.column_stack((P2, gz + hs / 2)), rad)
inb = (P2[:, 0] > NX0) & (P2[:, 0] < NX1) & (P2[:, 1] > NY0) & (P2[:, 1] < NY1)
size = np.minimum(hs, rad * 2) * px
ok &= inb & (size > C.get("least", 2.2))
say(len(blocks), "blocks,", ok.sum(), "in view")
# (What stands behind what: over each camera's way round the compass, the
# highest anything nearer reaches.)
AZ = 8192
vis = np.zeros(len(blocks), bool)
idx = np.nonzero(ok)[0]
top = gz + hs; low = gz + np.array([b[1] for b in blocks])
bnd = shapely.bounds([b[0] for b in blocks])
for V, f, *_ in views:
    d = P2[idx] - V[:2]; dist = np.hypot(*d.T)
    hor = np.full(AZ, -9.0)
    for j in idx[np.argsort(dist)]:
        c = np.array([(bnd[j, a], bnd[j, b]) for a in (0, 2) for b in (1, 3)]) - V[:2]
        D = np.hypot(*(P2[j] - V[:2]))
        if D < 40: vis[j] = True; continue
        az = np.arctan2(c[:, 1], c[:, 0]); mid = math.atan2(*(P2[j] - V[:2])[::-1])
        off = (az - mid + math.pi) % (2 * math.pi) - math.pi
        w = max((off.max() - off.min()) * 0.5, 2 * math.pi / AZ)
        a, b = int((mid - w) / (2 * math.pi) * AZ), int((mid + w) / (2 * math.pi) * AZ)
        k = np.arange(a, b + 1) % AZ
        e = (top[j] - V[2]) / D
        if (e > hor[k]).any(): vis[j] = True
        if low[j] <= gz[j] + 1:
            q = np.arange(a + 1, max(a + 1, b)) % AZ
            hor[q] = np.maximum(hor[q], e)
say(vis.sum(), "not hidden")

pal = C["colors"]
roofs = [(118, 114, 108), (96, 96, 98), (140, 136, 130), (82, 76, 72), (156, 150, 140), (110, 92, 82), (170, 170, 170), (70, 74, 78)]
def tame(c):
    # (The map's colors are names - "brown", "blue" - not paint: brought in to
    # what brick, stone and glass come in.)
    if c is None: return None
    v = np.array(c, float); l = v @ (0.3, 0.55, 0.15)
    # (Purples and teals least of all.)
    most = 12 if v[1] <= v[0] and v[1] < v[2] - 8 else 20 if v[0] < v[1] and v[0] < v[2] and v[1] > v[2] - 40 else 42
    v = l + (v - l) * min(1.0, most / max(1.0, np.abs(v - l).max()) * 0.9 + 0.1 if np.abs(v - l).max() > most else 0.9)
    return tuple(np.clip(38 + v * 0.8, 40, 226))
def facing(p, h, H, i, area):
    r = np.random.default_rng(i * 2654435761 % 2**32)
    own = tame(hx(p.get("facade_color"))); mat = p.get("facade_material")
    cls, sub = p.get("class"), p.get("subtype")
    home = cls in ("house", "apartments", "residential", "terrace", "detached") or sub == "residential"
    if H < 16 and not (cls in ("office", "commercial", "industrial", "warehouse")):
        st = HOMES; col = own or pal["low"][r.integers(len(pal["low"]))]
        if H < 5 or area > 3000: st = BANDS if cls in ("office", "commercial") else PLAIN
    elif mat == "glass" or (mat is None and H > 90 and (own is None or own[2] > own[0] + 6) and r.random() < pal.get("glassy", 0.5)):
        st = GLASS; col = own or pal["glass"][r.integers(len(pal["glass"]))]
    elif H > 60 and not home:
        st = (PIERS, BANDS, PUNCHED)[r.integers(3)]; col = own or pal["tall"][r.integers(len(pal["tall"]))]
    else:
        st = PUNCHED if r.random() < 0.75 else BANDS; col = own or pal["mid"][r.integers(len(pal["mid"]))]
    ov = C.get("faces", {}).get(p.get("name")) or C.get("faces", {}).get(bp[i]["id"])
    if ov: st, col = ov
    j = r.normal(0, 5)
    # (A tall one's top lit up at night, now and then.)
    if H > C.get("crowns", 150) and h >= H - 1 and (ov or r.random() < 0.55): st += 16
    return st, tuple(int(min(255, max(0, c + j))) for c in col), int(r.integers(256))
def c565(c):
    c = [int(v) for v in c]
    return (c[0] >> 3) << 11 | (c[1] >> 2) << 5 | c[2] >> 3

# A roof that is not flat: its height over any point of the plan, the plan
# cut where that bends, the walls up to it.
def tilted(solid, poly, z0, eave, z1, shape, p, st, col, rc, seed):
    box = np.array(poly.minimum_rotated_rectangle.exterior.coords)
    e1, e2 = box[1] - box[0], box[2] - box[1]
    if np.hypot(*e1) < np.hypot(*e2): e1, e2 = e2, e1
    o = box[:4].mean(0)
    if p.get("roof_orientation") == "across" and shape != "skillion": e1, e2 = e2, e1
    W = np.hypot(*e2) / 2; ax = e2 / np.hypot(*e2)
    if shape == "skillion":
        t = math.radians(p["roof_direction"]) if p.get("roof_direction") is not None else math.atan2(ax[0], ax[1])
        ax = np.array((math.sin(t), math.cos(t)))
        q = np.array(poly.exterior.coords) @ ax; q0, q1 = q.min(), q.max()
        h = lambda x, y: 1 - (np.dot((x, y), ax) - q0) / max(q1 - q0, 0.1)
        cuts = []
    else:
        d = lambda x, y: np.dot((x - o[0], y - o[1]), ax) / max(W, 0.1)
        h = (lambda x, y: math.sqrt(max(0, 1 - d(x, y) ** 2))) if shape == "round" else (lambda x, y: max(0, 1 - abs(d(x, y))))
        cuts = np.sin(np.linspace(-1.2, 1.2, 7)) if shape == "round" else [0.0]
    top = lambda x, y: eave + (z1 - eave) * min(1, max(0, h(x, y)))
    pieces = [poly]
    for c in cuts:
        m = o + ax * W * c; al = np.array((-ax[1], ax[0])) * 2000
        pieces = [q for g in pieces for q in shapely.ops.split(g, shapely.LineString([m - al, m + al])).geoms]
    edge = poly.exterior
    for g in pieces:
        if g.geom_type != "Polygon" or g.area < 0.5: continue
        g = shapely.geometry.polygon.orient(g); r = [q[:2] for q in list(g.exterior.coords)[:-1]]
        pts, tri = ears([r])
        for a, b, c in tri.reshape(-1, 3):
            f = [(*pts[i], top(*pts[i])) for i in (a, b, c)]
            if np.cross(np.subtract(f[1], f[0]), np.subtract(f[2], f[0]))[2] < 0: f = f[::-1]
            n = np.cross(np.subtract(f[1], f[0]), np.subtract(f[2], f[0])); n = n / (np.linalg.norm(n) or 1)
            steep = n[2] < 0.35
            solid.tri(*f, st if steep else PLAIN, col if steep else rc, seed)
        for a, b in zip(r, r[1:] + r[:1]):
            if edge.distance(shapely.Point((a[0] + b[0]) / 2, (a[1] + b[1]) / 2)) > 0.05: continue
            if z1 - z0 < 90 and not ((cams[:, 0] - a[0]) * (b[1] - a[1]) + (cams[:, 1] - a[1]) * (a[0] - b[0]) > 0).any(): continue
            solid.quad((*a, z0), (*b, z0), (*b, top(*b)), (*a, top(*a)), st, col, seed)

walls, rv, ri = [], [], []
solid = Solid()
cams = np.array([v[0][:2] for v in views])
beacons = []
def along(p, cell=60.0):
    # (Neighbors by one another - along a Z over the map - so the file packs.)
    a = np.clip(((np.asarray(p)[:, :2] + 131072) / cell).astype(np.int64), 0, 65535); k = np.zeros(len(a), np.int64)
    for b in range(16): k |= ((a[:, 0] >> b) & 1) << (2 * b) | ((a[:, 1] >> b) & 1) << (2 * b + 1)
    return np.argsort(k, kind="stable")
order = np.nonzero(vis)[0]
# WHAT A PHONE HAS ROOM FOR, the city whatever its size: the buildings that
# are biggest on the picture, up to so many corners, and the roofs that pitch
# (a mesh of their own), nearest first, up to so many faces.
CORNERS, PITCHES = C.get("corners", 116000), C.get("pitches", 34000)
plan = {j: blocks[j][0].simplify(min(4.0, max(0.25, 1.0 / max(px[j], 1e-6)))) for j in order}
corners = lambda g: shapely.get_num_coordinates(g) - 1
order = order[np.argsort(-size[order], kind="stable")]
order = order[np.cumsum([corners(plan[j]) for j in order]) <= CORNERS]
def pitches(j):
    g, lo, H, p, own, whole = blocks[j]
    return not p.get("roof_shape") and own % 100 < 100 * pal.get("pitched", 0) and 4 < H < 32 and lo < 0.5 and g.area < 1100 and H * px[j] > 12 and p.get("class") not in ("industrial", "warehouse", "commercial")
pitched = np.array(sorted((j for j in order if pitches(j)), key=lambda j: -px[j]), int)
pitched = set(pitched[np.cumsum([corners(plan[j]) * 3 + 2 for j in pitched]) <= PITCHES].tolist()) if len(pitched) else set()
say(len(order), "of", vis.sum(), "drawn,", len(pitched), "roofs pitched")
order = order[along(P2[order])]
for j in order:
    g, lo, H, p, own, whole = blocks[j]
    s = plan[j]
    if s.is_empty or not s.area: continue
    st, col, seed = facing(p, H, whole, own, g.area)
    if lo >= C.get("crown", {}).get(p.get("name"), 1e9): st = 8
    z1 = gz[j] + H; z0 = gz[j] + lo if lo > 0.5 else min(gz[j], float(ground(*np.array(g.bounds)[[0, 1]])), float(ground(*np.array(g.bounds)[[2, 3]]))) - 1
    shape, rh = p.get("roof_shape"), p.get("roof_height")
    # (Tiled, slate or tin: what its low roofs come in, and that they pitch.)
    if j in pitched: shape, rh = "gabled", min(5.0, math.sqrt(g.area) * 0.22)
    rs = pal["roofs"] if "roofs" in pal and whole < 40 else roofs
    rc = tame(hx(p.get("roof_color"))) or rs[own * 7 % len(rs)]
    for poly in getattr(s, "geoms", [s]):
        if poly.geom_type != "Polygon" or poly.area < 2: continue
        poly = shapely.geometry.polygon.orient(poly)
        rings = [list(poly.exterior.coords)[:-1]] + [list(r.coords)[:-1] for r in poly.interiors if shapely.Polygon(r).area > 25]
        near = H * px[j] > 6 and (H - lo) > 1
        peak = shape in ("pyramidal", "dome", "onion", "cone") and near
        tilt = shape in ("skillion", "gabled", "round", "hipped", "gambrel", "half-hipped", "saltbox") and near and poly.area > 12
        rise = min(rh or min(H - lo, math.sqrt(poly.area) * (0.5 if peak else 0.2)), H - lo)
        eave = z1 - rise if peak or tilt else z1
        if tilt:
            tilted(solid, poly, z0, eave, z1, shape, p, st & 15, col, rc if hx(p.get("roof_color")) or shape != "skillion" else col, seed)
            continue
        for r in rings:
            for a, b in zip(r, r[1:] + r[:1]):
                if math.hypot(b[0] - a[0], b[1] - a[1]) < 0.3: continue
                # (Out of sight all along, and too low for its shadow to be missed.)
                nx, ny = b[1] - a[1], a[0] - b[0]
                if H < 90 and not ((cams[:, 0] - a[0]) * nx + (cams[:, 1] - a[1]) * ny > 0).any(): continue
                if eave > z0 + 0.2: walls.append((a[0], a[1], b[0], b[1], z0, eave, st, seed, c565(col)))
        if peak:
            c = poly.centroid; ex = rings[0]
            if shape == "pyramidal" or shape == "cone":
                for a, b in zip(ex, ex[1:] + ex[:1]): solid.tri((*a, eave), (*b, eave), (c.x, c.y, z1), PLAIN if H - lo < 60 else st & 15, rc if hx(p.get("roof_color")) else col, seed)
            else:
                rr = [[(c.x + (x - c.x) * math.cos(t), c.y + (y - c.y) * math.cos(t), eave + (z1 - eave) * math.sin(t)) for x, y in ex] for t in np.linspace(0, 1.45, 6)]
                solid.loft(rr, PLAIN, rc, seed)
        else:
            pts, tri = ears(rings); base = len(rv)
            rv.extend((x, y, z1, c565(rc), seed) for x, y in pts); ri.extend(int(t) + base for t in tri)
    if whole > C.get("beacon", 150) and H >= whole - 1: beacons.append((P2[j, 0], P2[j, 1], z1 + 2))
# Its piers: decks on the water.
for g, _ in piers:
    g = g.simplify(1.0).buffer(0).intersection(shapely.box(NX0, NY0, NX1, NY1))
    for poly in getattr(g, "geoms", [g]):
        if poly.geom_type != "Polygon" or poly.area < 250: continue
        c = poly.centroid
        good, near = seen(np.array([(c.x, c.y, 2.0)]), math.sqrt(poly.area))
        if not good[0] or math.sqrt(poly.area) * near[0] < 6: continue
        poly = shapely.geometry.polygon.orient(poly); r = list(poly.exterior.coords)[:-1]
        d = float(ground(c.x, c.y)) + 1.8
        for a, b in zip(r, r[1:] + r[:1]): walls.append((*a[:2], *b[:2], d - 4, d, PLAIN, 0, c565((104, 98, 90))))
        pts, tri = ears([[q[:2] for q in r]]); base = len(rv)
        rv.extend((x, y, d, c565((132, 128, 122)), 0) for x, y in pts); ri.extend(int(t) + base for t in tri)
say(len(walls), "walls", len(rv), "roof points", len(ri) // 3, "roof faces")

# ITS LANDMARKS AND BRIDGES (cities.py; every other bridge over water below,
# off the map).
lamps = []
class Kit: pass
kit = Kit(); kit.s = solid; kit.xy = xy; kit.ground = lambda x, y: float(ground(x, y)); kit.lamps = lamps; kit.beacons = beacons; kit.cars = []
def cross(made): lamps.extend(made[0]); kit.cars.extend(made[1])
kit.cross = cross; kit.lights = []
# (`over`: its bridges' heights are over its water, wherever that lies.)
UP = float(np.median(fine[wetf])) if C.get("over") and wetf.any() else 0.0
kit.ground = lambda x, y: float(ground(x, y)) - UP
n0 = (len(solid.tris), len(lamps))
if "build" in C: C["build"](kit)
if UP:
    say("its water at", round(UP, 1))
    up = lambda p: (p[0], p[1], p[2] + UP)
    solid.tris[n0[0]:] = [((up(t[0][0]), up(t[0][1]), up(t[0][2])), *t[1:]) for t in solid.tris[n0[0]:]]
    lamps[n0[1]:] = [up(l) for l in lamps[n0[1]:]]
    kit.cars = [(*up(c[:3]), *up(c[3:6]), c[6]) for c in kit.cars]
    kit.lights = [(*up(l[:3]), l[3]) for l in kit.lights]
sp, sg = load("segment")
WIDE = {"motorway": 24, "trunk": 22, "primary": 19, "secondary": 16, "tertiary": 13, "residential": 10, "unclassified": 10, "living_street": 8, "service": 5, "pedestrian": 8}
own_lines = shapely.union_all([shapely.LineString([c[:2], c[3:5]]) for c in kit.cars]).buffer(45) if kit.cars else shapely.Point(1e9, 1e9)
def on_water(x, y): return water[np.clip(((NY1 - np.asarray(y)) / PX).astype(int), 0, RES - 1), np.clip(((np.asarray(x) - NX0) / PX).astype(int), 0, RES - 1)]
decks = 0
nodeck = [(*xy(la, lo), q) for la, lo, q in C.get("nodeck", ())]
for p, g in zip(sp, sg):
    # (A road or a railway over water: its deck, eased up off its banks, on
    # piers.)
    if "is_bridge" not in (p["flags"] or "") or "is_tunnel" in (p["flags"] or "") or not (p["subtype"] == "rail" or p["class"] in WIDE or p["class"] in ("footway", "cycleway", "path")): continue
    if not g.intersects(wide) or own_lines.contains(g.interpolate(0.5, normalized=True)): continue
    if nodeck and any(g.distance(shapely.Point(x, y)) < q for x, y, q in nodeck): continue
    wdt = WIDE.get(p["class"], 5)
    for ls in getattr(g, "geoms", [g]):
        L = ls.length
        if ls.geom_type != "LineString" or L < 14: continue
        n = max(2, int(L // 18) + 1); m = np.array([ls.interpolate(L * i / n).coords[0][:2] for i in range(n + 1)])
        w_ = on_water(m[:, 0], m[:, 1]) > 128
        if not w_.any(): continue
        a, b = np.nonzero(w_)[0][[0, -1]]; a, b = max(0, a - 1), min(n, b + 1)
        if b - a < 1: continue
        m = m[a:b + 1]; ln_ = L * (b - a) / n; g0, g1 = (float(ground(*m[0])), float(ground(*m[-1])))
        u = np.linspace(0, 1, len(m)); rise = min(9.0, ln_ * 0.035)
        dz = g0 + (g1 - g0) * u + 1 + rise * 4 * u * (1 - u)
        if not seen(np.array([[*m[len(m) // 2], dz.mean()]]), ln_ / 2 + 20)[0][0]: continue
        for i in range(len(m) - 1):
            solid.beam((*m[i], dz[i] - 0.8), (*m[i + 1], dz[i + 1] - 0.8), wdt, 1.6, (132, 130, 126))
            kit.cars.append((*m[i], dz[i], *m[i + 1], dz[i + 1], wdt)) if p["class"] in ("motorway", "trunk", "primary", "secondary", "tertiary") and ln_ / (len(m) - 1) >= 12 else None
            if i and i % 2 == 0: solid.beam((*m[i], min(float(ground(*m[i])), dz[i] - 3) - 5), (*m[i], dz[i] - 1.6), wdt * 0.8, 2.4, (146, 142, 134))
            if p["class"] in WIDE and i % 2 == 0:
                e = np.array((-(m[i + 1] - m[i])[1], (m[i + 1] - m[i])[0])); e /= np.linalg.norm(e) or 1
                for sd_ in (-1, 1): lamps.append((*(m[i] + e * sd_ * wdt * 0.45), dz[i] + 8))
        decks += 1
say(decks, "bridges over water")
P = np.array([t[0] for t in solid.tris], np.float64).reshape(-1, 3, 3) if solid.tris else np.zeros((0, 3, 3))
N = np.cross(P[:, 1] - P[:, 0], P[:, 2] - P[:, 0]); ln = np.linalg.norm(N, axis=1); keep = ln > 1e-4
N = N[keep] / ln[keep, None]; P = P[keep]
tags = [t for t, k in zip(solid.tris, keep) if k]
N3 = np.array([t[4] if t[4] is not None else (n, n, n) for t, n in zip(tags, N)], float).reshape(-1, 3)
say(len(P), "landmark faces")

# THE GROUND'S PICTURE: roads, green, the shore.
say("ground")
lp, lg = load("land_use"); np_, ng = load("land")
GREEN = {"park", "grass", "garden", "golf", "golf_course", "cemetery", "forest", "wood", "recreation_ground", "nature_reserve", "meadow", "scrub", "grassland", "heath", "pitch", "village_green", "dog_park", "flowerbed", "shrubbery", "tree_row", "national_park", "protected_landscape_seascape", "state_park", "fairway", "rough"}
SELF = {"wood", "forest", "scrub", "heath", "grassland", "meadow", "nature_reserve", "national_park", "protected_landscape_seascape", "state_park"}
def shade(p): return int({"wood": 255, "forest": 255, "scrub": 190, "heath": 170}.get(p["class"], 130) * (WILD if p["class"] in SELF else 1))
greens = [(g, shade(p)) for ps, gs in ((lp, lg), (np_, ng)) for p, g in zip(ps, gs) if p["class"] in GREEN and g.geom_type.endswith("Polygon") and g.intersects(wide)]
# (What the map has as water for the day it floods.)
greens += [(g, 125) for p, g in zip(wp, wg) if p["name"] in C.get("dry", ()) and g.geom_type.endswith("Polygon")]
greens.sort(key=lambda q: -q[0].area)
green = raster(greens).copy()
green[(green > 0) & (green < 25)] = 25
lit = {"motorway": 255, "trunk": 250, "primary": 245, "secondary": 230, "tertiary": 205, "residential": 170, "unclassified": 160}
rd = [(p, g) for p, g in zip(sp, sg) if p["subtype"] == "road" and p["class"] in WIDE and g.intersects(wide) and "is_tunnel" not in (p["flags"] or "")]
rd.sort(key=lambda q: WIDE[q[0]["class"]])
road = raster([(g, lit.get(p["class"], 110)) for p, g in rd], widths=[WIDE[p["class"]] for p, g in rd])
bridge_px = (road > 90) & (water > 200)
road = np.where(water > 200, 0, road)
# (Its yards and its streets' trees: green wherever there is a house about and
# nothing built, paved or wet.)
built = raster([(b[0], 255) for b in blocks if b[1] < 1])
homes = ndimage.uniform_filter((raster([(b[0], 255) for b in blocks if b[1] < 1 and b[2] < 16 and b[0].area < 700]) > 100).astype(np.float32), int(260 / PX))
free = (built < 40) & (road < 60) & (water < 20)
yards = LEAFY * np.clip(homes * 14, 0.25, 1)
patch = ndimage.gaussian_filter(rng.random((RES, RES)).astype(np.float32), 9 / PX); patch = np.clip((patch - patch.mean()) / patch.std() * 0.5 + 0.5, 0, 1)
green = np.where(free, np.maximum(green, np.clip(yards * 230 * (0.35 + 0.9 * patch), 0, 125)), green).astype(np.uint8)
def in_view(res, half, mid, height, most=512):
    # Which of a picture's points any shot can see (its others left blank).
    g = min(res, most); q = (np.arange(g) + 0.5) / g * 2 - 1
    x, y = np.meshgrid(mid[0] + q * half, mid[1] - q * half)
    m, _ = seen(np.column_stack((x.ravel(), y.ravel(), height(x, y).ravel())), 2.5 * half / g)
    m = ndimage.binary_dilation(m.reshape(g, g), iterations=2)
    return np.asarray(Image.fromarray(m.astype(np.uint8)).resize((res, res), Image.NEAREST)) > 0
np_view = in_view(RES, HALF, (CX, CY), ground)
pic = Image.fromarray(np.where(np_view[..., None], np.dstack((road & 0xE0, green & 0xE0, shore & 0xF8)), 0).astype(np.uint8))
buf = io.BytesIO(); pic.save(buf, "WEBP", lossless=True, quality=100, method=6, exact=True); near_png = buf.getvalue()

# TREES where it is green, seen from near enough.
trees = []
tp = [g for p, g in zip(np_, ng) if p["class"] == "tree" and g.geom_type == "Point"]
if tp: trees.append(np.column_stack((shapely.get_x(tp), shapely.get_y(tp))))
n = 90000
q = np.column_stack((rng.uniform(NX0, NX1, n * 6), rng.uniform(NY0, NY1, n * 6)))
gi = green[np.clip(((NY1 - q[:, 1]) / PX).astype(int), 0, RES - 1), np.clip(((q[:, 0] - NX0) / PX).astype(int), 0, RES - 1)]
wi = water[np.clip(((NY1 - q[:, 1]) / PX).astype(int), 0, RES - 1), np.clip(((q[:, 0] - NX0) / PX).astype(int), 0, RES - 1)]
at_ = lambda pic: pic[np.clip(((NY1 - q[:, 1]) / PX).astype(int), 0, RES - 1), np.clip(((q[:, 0] - NX0) / PX).astype(int), 0, RES - 1)]
trees.append(q[((rng.random(len(q)) * 255 < np.where(gi > 125, gi, 0) * C.get("wooded", 0.5)) | (rng.random(len(q)) < at_(yards) * 0.55 * at_(patch) ** 1.5 * 1.6 * (at_(free) > 0))) & (wi < 20)])
t2 = np.concatenate(trees); tz = ground(t2[:, 0], t2[:, 1]); th = rng.uniform(6, 14, len(t2))
tk, tpx = seen(np.column_stack((t2, tz + 5)), 8.0)
tk &= tpx * th > 2.2
w = np.nonzero(tk)[0]; w = w[np.argsort(-(tpx[w] * th[w]))][:C.get("trees", 13000)]
w = w[along(t2[w])]; trees = np.column_stack((t2[w], tz[w], th[w]))
say(len(trees), "trees")

# TRAFFIC: the big roads' stretches, for cars to run along.
cars = []
for p, g in rd:
    if p["class"] not in ("motorway", "trunk", "primary", "secondary", "tertiary"): continue
    over = "is_bridge" in (p["flags"] or ""); up = 8 if over else 0
    for ls in getattr(g, "geoms", [g]):
        if ls.geom_type != "LineString": continue
        c = np.asarray(ls.simplify(4).coords)[:, :2]
        for a, b in zip(c, c[1:]):
            L = math.hypot(*(b - a))
            if L < 25: continue
            for k in range(int(L // 400) + 1):
                m = int(L // 400) + 1; u, v = a + (b - a) * k / m, a + (b - a) * (k + 1) / m
                cars.append((*u, float(ground(*u)) + up, *v, float(ground(*v)) + up, WIDE[p["class"]]))
own_cars = len(cars)
cars += kit.cars
ca = np.array(cars, float).reshape(-1, 7)
mid = (ca[:, :3] + ca[:, 3:6]) / 2
ck, cpx = seen(mid, 60.0)
mw = np.max([on_water(*(ca[:, :2] * (1 - u) + ca[:, 3:5] * u).T) for u in np.linspace(0, 1, 9)], axis=0)
ck &= (cpx > 0.12) & ((mw < 128) | (np.arange(len(ca)) >= own_cars))
cpx[own_cars:] += 9
w = np.nonzero(ck)[0]; w = w[np.argsort(-cpx[w])][:C.get("cars", 2600)]; w = w[along(ca[w])]; ca = ca[w]
say(len(ca), "stretches of traffic")

# FAR OFF: hills, mountains, water to the horizon.
say("far")
FAR = C.get("far", 60000); NF = C.get("farPoints", 161); FS = 2 * FAR / (NF - 1)
fres = 512
ffp, ffg = load("water", key + "-far")
fw = raster([(g, 255) for g in ffg if g.geom_type.endswith("Polygon")], fres, FAR, (0, 0)) if len(ffg) else np.zeros((fres, fres), np.uint8)
ffine = tiles(C.get("farTiles", 9), -FAR, -FAR, FAR, FAR, 2 * FAR / fres)[:fres, :fres]
wet = fw[::-1] > 127
if C.get("sea"): wet |= ffine <= 0.5
ffine = calm(ffine.copy(), wet) - BASE
gx = -FAR + np.arange(NF) * FS
FX, FY = np.meshgrid(gx, gx)
fz = ndimage.map_coordinates(ffine, [(FY + FAR) / (2 * FAR) * fres, (FX + FAR) / (2 * FAR) * fres], order=1, mode="nearest")
lcp, lcg = load("land_cover", key + "-far")
fg = raster(sorted([(g, int({"forest": 255 * max(WILD, 0.6), "shrub": 170 * WILD, "grass": 120 * WILD, "crop": 90}.get(p["subtype"], 0))) for p, g in zip(lcp, lcg) if p["subtype"] in ("forest", "shrub", "grass", "crop")], key=lambda q: -q[0].area), fres, FAR, (0, 0)) if lcp else np.zeros((fres, fres), np.uint8)
fu = raster([(g, 255) for p, g in zip(lcp, lcg) if p["subtype"] == "urban"], fres, FAR, (0, 0)) if lcp else np.zeros((fres, fres), np.uint8)
wn = np.asarray(Image.fromarray(np.where(wet[::-1], 255, 0).astype(np.uint8)))
far_h = lambda x, y: ndimage.map_coordinates(ffine, [(y + FAR) / (2 * FAR) * (fres - 1), (x + FAR) / (2 * FAR) * (fres - 1)], order=1, mode="nearest")
buf = io.BytesIO(); Image.fromarray(np.where(in_view(fres, FAR, (0, 0), far_h)[..., None], np.dstack((fu & 0xE0, fg & 0xE0, wn)), 0).astype(np.uint8)).save(buf, "WEBP", lossless=True, quality=100, method=6, exact=True); far_png = buf.getvalue()
SH = C.get("farShape", 512)
hs2 = ndimage.gaussian_filter(tiles(C.get("farTiles", 9) + (1 if SH > 512 else 0), -FAR, -FAR, FAR, FAR, 2 * FAR / SH)[:SH, :SH], 0.6)
dy, dx = np.gradient(hs2, 2 * FAR / SH)
nn = np.dstack((-dx, -dy, np.ones_like(dx))); nn /= np.linalg.norm(nn, axis=2, keepdims=True)
sh_ = np.dstack((np.round(nn[::-1, :, 0] * 50) * 2 + 128, np.round(nn[::-1, :, 1] * 50) * 2 + 128, np.clip(hs2[::-1] / 18, 0, 255)))
buf = io.BytesIO(); Image.fromarray(np.where(in_view(SH, FAR, (0, 0), far_h)[..., None], sh_, (128, 128, 0)).astype(np.uint8)).save(buf, "WEBP", lossless=True, quality=100, method=6, exact=True); shape_png = buf.getvalue()
# (The towns' lights out there: points of their own, so that they stay points
# however flat they are looked at.)
n = 400000
q = np.column_stack((rng.uniform(-FAR, FAR, n), rng.uniform(-FAR, FAR, n)))
at = lambda pic, q: pic[np.clip(((FAR - q[:, 1]) / (2 * FAR) * fres).astype(int), 0, fres - 1), np.clip(((q[:, 0] + FAR) / (2 * FAR) * fres).astype(int), 0, fres - 1)]
q = np.concatenate((q, q * 0.4, q * 0.16))
q = q[(at(fu, q) > 90) & (at(fw, q) < 60) & ~((q[:, 0] > NX0) & (q[:, 0] < NX1) & (q[:, 1] > NY0) & (q[:, 1] < NY1))]
qz_ = ndimage.map_coordinates(fz, [(q[:, 1] + FAR) / FS, (q[:, 0] + FAR) / FS], order=1, mode="nearest") + 8 if len(q) else np.zeros(0)
towns = np.column_stack((q, qz_))
tk2, _ = seen(towns, 1.0) if len(towns) else (np.zeros(0, bool), 0)
towns = towns[tk2]
if len(towns):
    near_ = np.min([np.hypot(*(towns[:, :2] - V[:2]).T) for V, *_ in views], axis=0)
    k_ = rng.random(len(towns)) ** (1 / np.maximum(1e-9, 1 / near_ ** 1.2 * 1e4)); towns = towns[np.argsort(-k_)[:C.get("towns", 7000)]]; towns = towns[along(towns, 200)]
say(len(towns), "far lights")
hole = (FX > NX0) & (FX < NX1) & (FY > NY0) & (FY < NY1)
fz = np.where((FX > NX0 - FS) & (FX < NX1 + FS) & (FY > NY0 - FS) & (FY < NY1 + FS) & hole, fz - 25, fz)
nxs = NX0 + np.arange(N_NEAR) * STEP; nys = NY0 + np.arange(N_NEAR) * STEP
GX, GY = np.meshgrid(nxs, nys); nz = ground(GX, GY)

# WRITE IT.
qi = lambda v, k: np.clip(np.round(np.asarray(v) / k), -32768, 32767).astype("<i2")
qz = lambda v: np.clip(np.round((np.asarray(v) - Z0) / Z), 0, 65535).astype("<u2")
def rec(n, *fields, ring=False):
    # (Each number by how it differs from the last one's, a byte's place at a
    # time: what the card takes, packed small - see cityFile.ts, which puts
    # it back.)
    a = np.zeros(n, dtype=[(f"f{i}", d, s) if s else (f"f{i}", d) for i, (d, s, _) in enumerate(fields)])
    for i, (_, _, v) in enumerate(fields): a[f"f{i}"] = v
    form = [(int(d[-1]), s or 1, *([2] if ring and i == 0 else [])) for i, (d, s, _) in enumerate(fields)]
    out = []
    for i, (d, s, _) in enumerate(fields):
        b = int(d[-1])
        for c in range(s or 1):
            v = (a[f"f{i}"][:, c] if s else a[f"f{i}"]).astype(f"i{b}" if d[0] == "i" or d[1] == "i" else f"u{b}").view(f"u{b}")
            # (A wall's start: from the last one's end.)
            last = a[f"f{i}"][:, c + 2].view(v.dtype) if ring and i == 0 and c < 2 else v
            v = v - np.concatenate((np.zeros(1, v.dtype), last[:-1]))
            by = v.astype(f"<u{b}").view(np.uint8).reshape(-1, b)
            out += [by[:, k].tobytes() for k in range(b)]
    return Packed(b"".join(out), form)
class Packed(bytes):
    def __new__(cls, b, f): o = super().__new__(cls, b); o.fields = f; return o
W = np.array([w[:6] for w in walls]); wt = np.array([w[6:] for w in walls])
secs = {}
secs["walls"] = rec(len(W), ("<i2", 4, qi(W[:, :4], XY)), ("<u2", 2, qz(W[:, 4:6])), ("u1", 2, wt[:, :2]), ("<u2", 0, wt[:, 2]), ring=True)
R = np.array(rv)
secs["roofs"] = rec(len(R), ("<i2", 2, qi(R[:, :2], XY)), ("<u2", 2, np.column_stack((qz(R[:, 2]), R[:, 3].astype("<u2")))))
secs["roofFaces"] = rec(len(ri), ("<u4", 0, np.array(ri, "<u4")))
sp3 = P.reshape(-1, 3); sn = np.round(N3 * 127).astype("i1")
secs["solids"] = rec(len(sp3), ("<i2", 2, qi(sp3[:, :2], XY)), ("<u2", 2, np.column_stack((qz(sp3[:, 2]), np.repeat([c565(t[2]) for t in tags], 3)))), ("i1", 3, sn), ("u1", 0, np.repeat([t[1] for t in tags], 3)))
secs["ground"] = rec(nz.size, ("<u2", 0, qz(nz).ravel()))
secs["far"] = rec(fz.size, ("<i2", 0, np.clip(np.round(fz / 0.5), -32768, 32767).astype("<i2").ravel()))
secs["trees"] = rec(len(trees), ("<i2", 2, qi(trees[:, :2], XY)), ("<u2", 2, np.column_stack((qz(trees[:, 2]), np.round(trees[:, 3] * 100).astype("<u2")))))
secs["cars"] = rec(len(ca), ("<i2", 2, qi(ca[:, :2], XY)), ("<i2", 2, qi(ca[:, 3:5], XY)), ("<u2", 2, np.column_stack((qz(ca[:, 2]), qz(ca[:, 5])))), ("u1", 2, np.column_stack((ca[:, 6], rng.integers(0, 256, len(ca))))), ("<u2", 0, np.zeros(len(ca))))
li = np.array([(*l, 0) for l in lamps] + [(*b, 1) for b in beacons] + kit.__dict__.get("lights", []), float).reshape(-1, 4)
secs["lights"] = rec(len(li), ("<i2", 2, qi(li[:, :2], XY)), ("<u2", 2, np.column_stack((qz(li[:, 2]), li[:, 3].astype("<u2")))))
secs["towns"] = rec(len(towns), ("<i2", 2, qi(towns[:, :2], 4)), ("<u2", 2, np.column_stack((qz(towns[:, 2]), np.full(len(towns), 2))))) if len(towns) else b""
secs["nearPic"], secs["farPic"], secs["farShape"] = near_png, far_png, shape_png
head = {"v": 1, "climate": CLIMATE, "wild": round(WILD, 2), "name": C["name"], "lat": LAT0, "lon": LON0, "near": [CX, CY, HALF, N_NEAR], "far": [FAR, NF], "hole": [NX0, NY0, NX1, NY1],
        "base": BASE, "sea": bool(C.get("sea")), "shots": shots, "sky": C.get("sky", {}), "at": {}}
body = b""
for k, v in secs.items():
    body += b"\0" * (-len(body) % 4); head["at"][k] = [len(body), len(v), *([v.fields] if isinstance(v, Packed) else [])]; body += v
h = json.dumps(head, separators=(",", ":")).encode(); h += b" " * (-(len(h) + 4) % 4)
os.makedirs(OUT, exist_ok=True)
z = gzip.compress(struct.pack("<I", len(h)) + h + body, 9, mtime=0)
open(f"{OUT}/{key}.bin", "wb").write(z)
say({k: round(len(v) / 1024) for k, v in secs.items()}, "KB; whole", round(len(body) / 1024), "KB, packed", round(len(z) / 1024), "KB")
