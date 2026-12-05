# Builds the college level's school logos (public/img/college/<ABBREV>.svg):
# a varsity letter mark per school - its initials in the Graduate typeface
# (SIL OFL 1.1, tools/college-logos/OFL-Graduate.txt), filled with its first
# color, an inline of its second and an outline of its first, like a school's
# block letter. Run: python3 tools/college-logos/make_logos.py <graduate.woff>
import json, re, subprocess, sys, os
from fontTools.ttLib import TTFont
from fontTools.pens.svgPathPen import SVGPathPen
from fontTools.pens.boundsPen import BoundsPen

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
font = TTFont(sys.argv[1])
cmap = font.getBestCmap()
gs = font.getGlyphSet()
UPM = font["head"].unitsPerEm

src = open(os.path.join(ROOT, "src/common/collegeSchools.ts")).read()
confs = []
for cm in re.finditer(r'conf\(\s*"([^"]+)",\s*"([^"]+)",\s*(\d),\s*\[(.*?)\]\s*\),?\s*(?=conf\(|\];)', src, re.S):
    rows = re.findall(r'\[\s*"([^"]+)",\s*"([^"]+)",\s*"([A-Z0-9&]+)",\s*"(#[0-9a-fA-F]+)",\s*"(#[0-9a-fA-F]+)",\s*"(#[0-9a-fA-F]+)",\s*"([A-Z]+)",\s*(\d+),?\s*\]', cm.group(4))
    confs.append(rows)
n = sum(len(c) for c in confs)
assert n == 365, n

def initials(region):
    words = [w for w in re.split(r"[ \-]+", region) if re.search(r"[A-Za-z]", w)]
    if len(words) == 1:
        return words[0][0].upper()
    return "".join(w[0].upper() for w in words)[:3]

def rgb(h):
    h = h.lstrip("#")
    if len(h) == 3:
        h = "".join(c * 2 for c in h)
    return tuple(int(h[i:i + 2], 16) for i in (0, 2, 4))

def dist(a, b):
    return sum((x - y) ** 2 for x, y in zip(rgb(a), rgb(b))) ** 0.5

def lum(h):
    r, g, b = rgb(h)
    return 0.299 * r + 0.587 * g + 0.114 * b

out_dir = os.path.join(ROOT, "public/img/college")
os.makedirs(out_dir, exist_ok=True)
for f in os.listdir(out_dir):
    if f.endswith(".svg"):
        os.remove(os.path.join(out_dir, f))

glyph_cache = {}
def glyph(ch):
    if ch not in glyph_cache:
        name = cmap[ord(ch)]
        pen = SVGPathPen(gs)
        gs[name].draw(pen)
        bp = BoundsPen(gs)
        gs[name].draw(bp)
        glyph_cache[ch] = (pen.getCommands(), gs[name].width, bp.bounds)
    return glyph_cache[ch]

marks = {}
for rows in confs:
    # Two schools in a conference never share a mark: the less prestigious
    # one takes its abbreviation.
    taken = {}
    for row in sorted(rows, key=lambda r: -int(r[7])):
        region, name, abbrev = row[0], row[1], row[2]
        text = initials(region)
        if text in taken:
            text = abbrev
        taken[text] = abbrev
        marks[abbrev] = (text, row[3], row[4], row[5])

for abbrev, (text, c0, c1, c2) in marks.items():
    fill, inline = c0, c1
    # An inline that can't be told from the fill: white (or the third color
    # on a white fill).
    if dist(fill, inline) < 90:
        inline = "#ffffff" if lum(fill) < 200 else c2
    if dist(fill, inline) < 90:
        inline = "#000000"
    # A white letter needs a dark outline to show on a white page.
    outline = fill if lum(fill) < 225 else inline

    # Letters set tight, a little apart for the outlines.
    x = 0
    parts = []
    ymin, ymax = 10**9, -(10**9)
    track = UPM * 0.04
    for i, ch in enumerate(text):
        d, adv, b = glyph(ch)
        parts.append((x - b[0], d))
        ymin, ymax = min(ymin, b[1]), max(ymax, b[3])
        x += (b[2] - b[0]) + track
    width = x - track
    sw = UPM * 0.07  # inline stroke
    ow = UPM * 0.16  # outline stroke
    pad = ow / 2 + 4
    vb = (-pad, -ymax - pad, width + 2 * pad, (ymax - ymin) + 2 * pad)
    paths = "".join(
        f'<path transform="translate({dx:.0f} 0) scale(1 -1)" d="{d}"/>'
        for dx, d in parts
    )
    svg = (
        f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="{vb[0]:.0f} {vb[1]:.0f} {vb[2]:.0f} {vb[3]:.0f}">'
        f'<defs><g id="l">{paths}</g></defs>'
        f'<use href="#l" fill="{outline}" stroke="{outline}" stroke-width="{ow:.0f}" stroke-linejoin="round"/>'
        f'<use href="#l" fill="{inline}" stroke="{inline}" stroke-width="{sw:.0f}" stroke-linejoin="round"/>'
        f'<use href="#l" fill="{fill}"/>'
        "</svg>\n"
    )
    open(os.path.join(out_dir, f"{abbrev}.svg"), "w").write(svg)

print(len(marks), "logos")
from collections import Counter
print(Counter(len(t) for t, *_ in marks.values()))
