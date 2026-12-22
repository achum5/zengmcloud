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
2. Write `tools/heads/parts/<part>.py`:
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
   - `LODS` triangle counts, finest first (nose: 1400, 450, 130, 56).
     Head + ears + every part of one level must stay under 65535 points.
   - `IDS`: every id, and `sculpt(id, trace) -> (field, shade, box)`, in
     placed coordinates (faces.js's 400 x 600 box where the first copy sits
     at size 1; x right, y down, z out of the face). `field(P)` is a signed
     distance (under 0 inside) on arrays of points `(..., 3)`; for a `face`
     part, smoothly union it with the plane `z` so it
     fillets into the face. `shade(P)` darkness 0 - 1 per point (nostrils).
     Helpers in `kit.py`: `smin`, `smax`, `ellipsoid`, `pressed` (a dent, no
     holes: holes tear the decimation).
   - Parts drawn twice (eyes, brows, ears, smile lines): sculpt the first
     copy; faces.js's transform mirrors the second.
   - Optional `face_shade(id, field, box) -> (x0, y0, res, H, D)`: what the
     part does to the face round it, packed as a `relief` beside its levels
     of detail (see Lines below; the game adds it the same way).
3. `python3 tools/heads/parts/build.py <part> [id,id]` writes
   `public/img/heads/parts/<part>.bin` (format `FPK1`, see `kit.pack`).
   Given ids, only those are rebuilt.
4. Add `<part>: { v: 1 }` to `PART_FILES` in `faceParts.ts` (bump `v` on
   every rebuild so phones fetch the new file). A part in `UNDRAWN` there
   has its drawing left off the face wherever its 3D object loaded (noses:
   no drawn lines, only the real nose).
5. Look at it on the turntable (real game code, Drawn 3D heads): project
   files `face-parts/tools/tt` (`./shot.sh out.png 'faces=[["nose6",1]]'`).

## Noses and ears (cut.py, nose.py, ear.py)

Not sculpted: cut out of a real man. `../man.py` fetches Blender Studio's
"Body Male - Realistic" (Human Base Meshes, CC0), cuts his nose and his ear
off his head, and writes the rest of his face as a grid of heights
(`public/img/heads/man.bin`) that `manHead.ts` shapes every drawn head by.
`cut.py` turns a cut piece into a part (`trimmed`, `from_edge`, `shade_of`:
how shut in each point is, `lods`: decimated, each point's normal the whole
sculpt's). `nose.py` bends his nose to each of faces.js's 17 (`IDS`: how wide
its wings, how far out its tip, how low its foot, how big its lobe); its
nostrils are his own, shaded dark. Bridges stay straight. Each nose has
`pins` (its middle, its root, its foot) so `headGeo.ts noseOn` sets its root
between the eyes and its foot where it is drawn. `ear.py` does the 3 ears the
same way (`rest` "ear": mm from the ear's own place on the side of the head).

A part whose module has `build(id, trace)` instead of `sculpt` is made so
(`TRACED = False`: it needs no trace). After a rebuild bump its `v` in
`PART_FILES`, and `MAN_FILE.v` for man.bin.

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
