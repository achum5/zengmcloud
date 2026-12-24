# Hair cards (3D grown hair, groomed and baked)

How a haircut gets its cards (src/ui/views/LiveGame/court3d/hairCards.ts):

1. `curl_tiles.py` grooms its locks as real strands (Blender hair curves) and
   renders them with Cycles, side by side as tiles: once lit (`MODE=lit`,
   Principled Hair BSDF, white, a soft key light from over the card: its own
   light and shade among the strands) and once for which way each strand
   runs (`MODE=tan`). Needs `bpy` (`python3 -m venv X && X/bin/pip install bpy
   numpy pillow`; no Blender install). ~2 min at 96 samples on 4 cores.
2. `merge.py lit.png tan.png tiles.png`: R = lit shade, G/B = strand way
   across/along the card, A = coverage.
3. `groom.py ref-scalp.json <cut> cards.json`: lays the cards over the
   reference skull (`ref-scalp.json`, what hairMass.ts `scalpOf` gives for a
   Drawn 3D head): how long the cut is over each part of the scalp (CUTS), the
   way it is combed (from its whorl), roots Poisson-disc spaced, each card a
   strip from its root out over the scalp in layers, ends a little past the
   cut. Three sets, finest first (heads3d.ts headLod).
4. `pack.py cards.json tiles.png public/img/hair/cards`: `<cut>.bin` (the
   cards: way out from the skull's middle, height off the skull, picture
   place, how far out of the hair) and `<cut>.<level>.png` (the picture and
   its smaller sizes, each keeping as much coverage as the biggest; color
   pushed into the empty texels so no dark fringes).
5. A new picture (not a new cut of one there is): its name into `small.py`,
   then `python small.py ../../public/img/hair/cards` - its locks at the size
   heads are cast at (court3d/headCast.ts) - and `LOCKS_URL`'s v up.

Then list the cut in `CARD_FILES` (bump `v` when its files change). In game
each card point is laid on the man's own skull (as far off it as on the
reference), only where his hair grows (his drawing's hairline), mirrored
with his drawing.

Curly (the first cut): `MODE=lit SAMPLES=96 python curl_tiles.py lit.png &&
MODE=tan SAMPLES=8 python curl_tiles.py tan.png && python merge.py lit.png
tan.png tiles.png && python groom.py ref-scalp.json curly cards.json && python
pack.py cards.json tiles.png ../../public/img/hair/cards`.

`ref-scalp.json` is `scalpOf`'s `C`, `dirs`, `rs`, `dens`, `rootN`, `ear`,
`top` for one Drawn 3D head (seed 11, curly). Dump it again the same way if
the skull in headGeo.ts changes.

Short cuts (short, short2, short3, crop, crop-fade, crop-fade2, short-fade,
short-fade-2, short-bald) share one picture, `short`: `short_tiles.py` renders
8 tiles of short hair laid over a card and rooted all along it, 4 straight
(small piecey clumps) then 4 coiled (tight little coils). Their cards use
the straight half; the game takes the coiled half for a man whose hair
coils (`cardsAtlas`, `uShift`). Each cut's roots where its own drawing grows
hair (`dens-short.json`: scalpOf's `dens` for the reference head, per cut);
a faded cut shorter as it thins (`fade` in CUTS); in game short cards go on
down a fade thinner and shorter (hairCards.ts THIN). `short3`'s waves are
lit ridges round the crown in the shader (CARD_FILES `waves`).
`MODE=lit SAMPLES=96 python short_tiles.py lit.png && MODE=tan SAMPLES=8
python short_tiles.py tan.png && python merge.py lit.png tan.png tiles.png`,
then per cut `python groom.py ref-scalp.json <cut> cards.json && python
pack.py cards.json tiles.png ../../public/img/hair/cards short`.

Big cuts (afro, afro2, high, juice, tall-fade) and spiky cuts (spike,
spike2-4, messy-short, faux-hawk, fauxhawk-fade): `groom_big.py`, not
groom.py. Each cut's shape is worked out for what its drawing stands for,
not its outline taken literally (CUTS `shape`): an afro a ball of hair round
his head, a high top a box flat on top and straight up its sides (juice: its
top slanting, a part shaved in). A cut that thick is layers of cards, each
rising out of the one under it, the outer ones its surface, a few standing
out of it (its fuzz). Spiky cuts: short flat cards all over, and out of them
spikes, each two cards round it (a cone of hair), leaning as each cut is
combed (`lean`, `splay`, `fringe`, `ridge`, `mess`). Roots where each cut's
drawing grows hair (`big-cuts.json`: scalpOf's `dens` per cut, and the old
mass's `thick`). Pictures: `coily_tiles.py` (fine kinky coils, matte) ->
"coily"; `spike_tiles.py` (4 spike clumps, 4 short piecey) -> "spiky".
CARD_FILES `mass` lights them as the mass of hair; `over` lets a fringe or
splayed spikes reach past the hairline. `MODE=lit SAMPLES=96 python
coily_tiles.py lit.png && MODE=tan SAMPLES=8 python coily_tiles.py tan.png &&
python merge.py lit.png tan.png coily.png` (same for spike_tiles.py), then
per cut `python groom_big.py ref-scalp.json <cut> cards.json && python
pack.py cards.json - ../../public/img/hair/cards` (the picture once:
`pack.py cards.json coily.png ../../public/img/hair/cards coily`).
Combed cuts (parted, middle-part, hair, emo, shaggy1, shaggy2, messy,
shortBangs) share one picture, `lock`: `lock_tiles.py` renders 8 tiles of
combed locks, 12 x 48 mm (4 straight, 4 wavy), each strand gathered into
locks that end in points, fewer toward the tile's sides so no card shows a
straight edge. Their CUTS (`lock(...)` in groom.py) lay long strips flat
over the scalp: `reach` how far a card runs over it, the lengths how far out
of the skull the hair stands; combed out from a `part` (a line) or a whorl,
then `fall` and `back`; cards near the hairline or the part start at the
scalp (no trench under them), the rest lie at the outside of the cut; each
starts `pre` back of its root so roots leave no gaps. In game their cards
go on past the hairline and fade out there (`cardsCombed`, per point dens,
`uCombed`), and are lit as the mass of hair (`uFlat`).
`MODE=lit SAMPLES=32 python lock_tiles.py lit.png && MODE=tan SAMPLES=4
python lock_tiles.py tan.png && python merge.py lit.png tan.png tiles.png`,
then `python pack.py <any>.cards.json tiles.png ../../public/img/hair/cards
lock` once and per cut `python groom.py ref-scalp.json <cut> cards.json &&
python pack.py cards.json - ../../public/img/hair/cards lock`.

Knotted cuts (dreads, cornrows): `groom_knots.py`, laid with "knots"
(`loc_tiles.py`: tiles 0-1 a loc's rope, seamless along it; 2-3 its end;
4-5 a three-strand braid, seamless along it). A loc is card after card
along a rope, each two half-round cards round it; locs run over the scalp
up to a tie on top, out of it their ends sprout (CARD_FILES `whole`: not
thinned at the hairline). Cornrows: 23 rows straight back 8 degrees apart
round the head (19 land on hair), each braid card its picture's length and
round across, as wide as the gaps to the rows each side allow (parts ~1/5
of the spacing, as real cornrows); each row laid from the top of the head
both ways so the game cuts both ends at the hairline row by row (`whole`
without `over`). Its extent comes from dens/cornrows.json: the game's own
density with the drawing's bars drawn whole (faces.ts rowsWhole - the
drawing's gaps between rows otherwise dropped the front braids). CARD_FILES
`bare` paints skin in the parts. `MODE=lit SAMPLES=48 python loc_tiles.py lit.png && MODE=tan
SAMPLES=4 python loc_tiles.py tan.png && python merge.py lit.png tan.png
knots.png 6 0,1,2,3` (the last two: shade those tiles round, as ropes),
then `python groom_knots.py ref-scalp.json <cut> cards.json && python
pack.py cards.json knots.png ../../public/img/hair/cards knots`.

High tops (crisp cuts in groom_big.py) are one shingled layer of big cards
at their surface, each at its own depth, combed up - inner layers showed
through as dark flakes. Juice's part is a shaved line along the side under
the ledge (CARD_FILES `part`, skin in the head shader). Faux hawks' sides
use CARD_FILES `lift` (drawn lighter there, not thinned).

Long cuts (longHair, female1-7, female9, female10, female12): `groom_long.py`,
laid with "lock". Each card is a strand that falls in one go: stiff out of
its root, then toward its cut's gravity (`flare`, `over`, `lean`), lying
on a shell over the skull (`vol`) and snapped to it on top, steered round
his face (`frame`, `tuck`), stopped by his neck and shoulders (a body
proxy) and ending at the cut's `to` (faces.js y; chin 200, shoulders ~380),
`ragged` and `flip` at the ends. `wave` / `curl` bend whole locks together;
`fringe`, `part`, `side`/`sweep`, `swoop`, `lockover` and `tail` (a
ponytail: a ring of cards round its axis; CARD_FILES `tied`, cut short at
the nape) make each cut its own. Points out past 1.15 are hanging: in
game dens 1, not thinned or faded (`HANGING`). female11 is cut short and
swept up (a combed cut in groom.py). `python groom_long.py ref-scalp.json
<cut> cards.json && python pack.py cards.json - ../../public/img/hair/cards
lock`.

Cuts of our own faces.js (2026-12-23): `groom.py` curly-fringe, twists-fade
(curls), slick-back, quiff, comb-over (lock); `groom_big.py` mini-afro, frohawk
(coily); `groom_knots.py` cornrows-curved (knots); `groom_long.py` mullet,
long-curls, man-bun (lock), locs-short, locs-long, locs-fade, braids-long and
cornrow-tails, the braids behind cornrows-back (knots; ropes of cards, laid by
`ropes.py`). `byHang` (the mullet) cuts hair by where it hangs, not by where it
grows. waves, lineup and receding are grown from the drawing alone, no cards.

Redrawn 2026-12-24 from photos of NBA players: the hanging cuts' parts run
right from the hairline (`FRONT`: any number of points), a row of roots first
along each side of the part; `loose` bends each loc its own way; `ropes`
`curl` lays ringlets (ropes.py `ringlet`, the "curls" picture's tiles 8-11).
`dens/frohawk.json` is the strip hairGrown.ts gives it (`wide` 62): change
both together, or its top narrows to a point.
