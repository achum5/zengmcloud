# Unpack a SportVU .7z, convert to 10 Hz npz: continuous runs, all ten + ball,
# game clock, shot clock, quarter. Usage: real2npz.py <7z> <outdir>
import sys, os, json, tempfile, numpy as np, py7zr
src, outdir = sys.argv[1], sys.argv[2]
name = os.path.basename(src)[:-3]
with tempfile.TemporaryDirectory(dir=os.environ.get("TMPD")) as td:
    with py7zr.SevenZipFile(src) as z:
        z.extractall(td)
    f = [x for x in os.listdir(td) if x.endswith(".json")][0]
    d = json.load(open(os.path.join(td, f)))
gid = d["gameid"]
seen = {}
for e in d["events"]:
    for m in e["moments"]:
        if len(m[5]) == 11 and m[5][0][0] == -1:
            seen.setdefault((m[0], m[1]), m)
keys = sorted(seen)
n = len(keys)
q = np.zeros(n, int); ms = np.zeros(n, np.int64); gc = np.zeros(n); sc = np.full(n, np.nan)
ball = np.zeros((n, 3)); team = np.zeros((n, 10), np.int64); pid = np.zeros((n, 10), np.int64); xy = np.zeros((n, 10, 2))
for i, k in enumerate(keys):
    m = seen[k]
    q[i], ms[i], gc[i] = m[0], m[1], m[2]
    if m[3] is not None: sc[i] = m[3]
    ball[i] = m[5][0][2:5]
    for j, r in enumerate(sorted(m[5][1:], key=lambda r: (r[0], r[1]))):
        team[i, j], pid[i, j] = r[0], r[1]
        xy[i, j] = r[2], r[3]
cont = np.zeros(n, bool)
cont[1:] = (np.abs(np.diff(ms) - 40) <= 3) & (q[1:] == q[:-1]) & np.all(pid[1:] == pid[:-1], 1)
run = np.cumsum(~cont)
DT = 0.1
out = {k: [] for k in ("t", "seg", "q", "gc", "sc", "ball", "xy", "team", "pid")}
for r in np.unique(run):
    idx = np.nonzero(run == r)[0]
    if len(idx) < 25: continue
    t = (ms[idx] - ms[idx[0]]) / 1000.0
    grid = np.arange(0, t[-1], DT)
    def at(arr):
        flat = arr[idx].reshape(len(idx), -1)
        cols = [np.interp(grid, t, flat[:, c]) for c in range(flat.shape[1])]
        return np.stack(cols, 1).reshape((len(grid),) + arr.shape[1:])
    out["t"].append(grid + ms[idx[0]] / 1000.0)
    out["seg"].append(np.full(len(grid), r))
    out["q"].append(np.full(len(grid), q[idx[0]]))
    out["gc"].append(np.interp(grid, t, gc[idx]))
    s = sc[idx]; ok = ~np.isnan(s)
    out["sc"].append(np.interp(grid, t[ok], s[ok]) if ok.sum() > 1 else np.full(len(grid), np.nan))
    out["ball"].append(at(ball)); out["xy"].append(at(xy))
    out["team"].append(np.repeat(team[idx[:1]], len(grid), 0)); out["pid"].append(np.repeat(pid[idx[:1]], len(grid), 0))
F = {k: np.concatenate(v) for k, v in out.items()}
names = {}
e0 = d["events"][0]
for side in ("home", "visitor"):
    for p in e0[side]["players"]:
        names[p["playerid"]] = [f"{p['firstname']} {p['lastname']}", p["position"], e0[side]["abbreviation"], e0[side]["teamid"]]
np.savez_compressed(os.path.join(outdir, name + ".npz"), **F, gid=gid, names=json.dumps(names), home=e0["home"]["teamid"], visitor=e0["visitor"]["teamid"])
print(name, gid, len(F["t"]))
