# faces.js parts as 3D objects

Every faces.js drawing of a part (17 noses, 17 mouths, 35 eyes...) becomes a
3D object of its own on the Drawn 3D head (Global Settings > 3D Heads >
Drawn 3D). Each is traced from its faces.js SVG, sculpted as a signed
distance field, meshed, decimated in Blender, and placed in the game with
faces.js's own transform for it, so its size, angle, flip and fatness all
work as they do in the drawing. The drawing stays on the face, so from the
front the head still looks exactly like faces.js.

Game side: `src/ui/views/LiveGame/court3d/faceParts.ts` (file format,
loading, `partPlacements` = faces.js `drawFeature` replicated and checked
against it in `faceParts.test.ts`), `headGeo.ts` (`placeParts`,
`withParts`, `reliefAt` skip), `gpu/heads3d.ts` (`PART3D.back` branch in
FRAG). A new part needs none of those touched.

## Add a part

Needs `pip install bpy==5.3.0 scipy scikit-image` (Blender 5.3 as a Python
module) and the repo's node_modules (Playwright, faces.js).

1. `node tools/heads/parts/trace.mjs <part>` writes `traces/<part>.json`:
   per id its getBBox box, `offset` (where faces.js puts it at its first
   position, size 1, unflipped, unturned: placed = own + offset) and its
   lines sampled every half unit. `traces/<part>.png` shows every drawing.
2. Write `tools/heads/parts/<part>.py` (see `nose.py`):
   - `PART` = the faces.js part name (`mouth`, `eye`, `eyebrow`, `ear`,
     `head`, `facialHair`, `eyeLine`, `smileLine`, `miscLine`, `glasses`,
     `accessories`).
   - `HEAD = {"paint": "skin" | "drawn", "rest": "face" | "free",
     "replaces": [...]}`. `skin`: skin color, the drawn lines on it where it
     faces ahead (a nose). `drawn`: the drawing's own color all over it
     (lips, brows, a beard). `face`: z is height out of the face's own shape
     there, foot sunk in a little. `free`: z is in the head (from the middle
     of the face). `replaces`: relief pieces of the face it takes over
     (`nose`, `brow`, `nasion`, `eyes`, `cheeks`, `lips`, `fold`, `chin`).
   - `LODS` triangle counts for the three levels (nose: 1400, 450, 140).
     Head + ears + every part of one level must stay under 65535 points.
   - `IDS`: every id, and `sculpt(id, trace) -> (field, shade, box)`, in
     placed coordinates (faces.js's 400 x 600 box where the first copy sits
     at size 1; x right, y down, z out of the face). `field(P)` is a signed
     distance (under 0 inside) on arrays of points `(..., 3)`; for a `face`
     part, smoothly union it with the plane `z` (see `nose.py`) so it
     fillets into the face. `shade(P)` darkness 0 - 1 per point (nostrils).
     Helpers in `kit.py`: `smin`, `smax`, `ellipsoid`, `pressed` (a dent, no
     holes: holes tear the decimation).
   - Parts drawn twice (eyes, brows, ears, smile lines): sculpt the first
     copy; faces.js's transform mirrors the second.
   - Optional `face_shade(id, field, box) -> (x0, y0, res, H, D)`: what the
     part does to the face round it, packed as a `relief` beside its levels
     of detail (see Lines below; the game adds it the same way). The nose
     gives no height there (H zeros) and only its shade: shut in round its
     foot, and its shadow on his lip under it from the lights over him.
3. `python3 tools/heads/parts/build.py <part> [id,id]` writes
   `public/img/heads/parts/<part>.bin` (format `FPK1`, see `kit.pack`).
   Given ids, only those are rebuilt.
4. Add `<part>: { v: 1 }` to `PART_FILES` in `faceParts.ts` (bump `v` on
   every rebuild so phones fetch the new file). A part in `UNDRAWN` there
   has its drawing left off the face wherever its 3D object loaded (noses:
   no drawn lines, only the real nose).
5. Look at it on the turntable (real game code, Drawn 3D heads): project
   files `face-parts/tools/tt` (`./shot.sh out.png 'faces=[["nose6",1]]'`).

## Noses (nose.py)

Built as a real nose is (Daniel, Farkas): a bridge flat across its top and
round over its shoulders, walls falling to the cheeks and turning out into
them (no edges); broad and low at its root, a real nose's spread down its
length however far out it stands (`SPREAD`); its lower third one mass out to
its wings; a two-domed tip a little proud of the bridge (supratip break), at
least `TIP_OF_WINGS` as wide as the wings; each wing a thick egg turned round
its side of the foot, a soft crease over it (`WING_JOIN`); a columella; real
sized teardrop nostrils pressed up into the underside (`NOSTRIL`). Out from
the face `DEPTH` x the spec (a drawing gives none); Pinocchio a real long
nose (`LONGEST`), not the drawing's spike. `shade` bakes in how shut in each
point is (traced over a hemisphere through the field, the face plane not
counted), its shadow from the arena's key light (`KEY`, see meshGl.ts
realLit), and the nostrils dark; `face_shade` the same onto the face round
it (`FACE`). Clay renders of the meshes alone (Cycles):
`face-parts/noses-real/tools/clay.py` in project files.

## Lines on the face (eyeLine, smileLine, miscLine)

These are not objects of their own: each faces.js line is the crease it
stands for in the skin (a smile line's cheek rolled over a valley, a bag over
an under-eye line, a furrow across the forehead). `crease.py` builds a height
over the face round each traced line (rolls either side, a groove down it,
uneven along it) and how shaded down in it; `<part>.py` holds the numbers per
id. `python3 tools/heads/parts/relief.py eyeLine smileLine miscLine` writes
them as FPK1 files with no levels of detail and a `relief` per id (bump the
`v`s in `PART_FILES`). In the game `headGeo.ts lineRelief` adds them into the
head's own fine relief (lit per pixel) and darkens the picture down in each
fold; the drawn lines are left off (`UNDRAWN`). Blush and freckles have no
relief: `faces.ts skinLook` paints them as a soft flush and scattered spots.

## Traps

- Marching cubes leaves slivers: `kit.decimate` merges and dissolves them
  first, or Blender's Decimate stalls at a few hundred triangles.
- Symmetric decimation (`use_symmetry`) stalls too: off.
- A flat island inside a part (behind a columella) must stay: `kit.mesh`
  cuts away only the face plane joined to the edge of the box.
- `bmesh` imports only after `bpy`.
