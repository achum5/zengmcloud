# The Barn, Minneapolis — working game build

December 28, 2026. This is an integrated home build for review. The
2026–27 identity, floor and elevations still need visual acceptance.
The old Williams Arena name remains useful when looking up seating.

## December 29, 2026 — raised floor enabled

The raised bake is now the default for the exact barn key. Earlier preview
instructions below are historical. Reload with ?barnDeck=0 for the flat
v5 comparison. Only the court worker inherits this override. The picker
and game use the same mesh. The [venue description](https://www.lorenzbus.com/places-we-go/minnesota/minneapolis/williams-arena/)
corroborates approximately two feet above the benches. The 7.5 ft apron
is still a model estimate. No new geometry or rebake.

Blender 4.3.2 mesh preflight passed, as did all three furniture pack
checks and 21 focused tests, including the bench traversal and worker
override. Chromium with no query loaded the deck and matching lightmap.
Ten frames returned true with zero GL errors including broadcast,
baseline and reverse wide. This isolated simulation uses the previous
seven example retirements, fallback faces and MIN lettering. Live
substitutions and shadows through a complete game still need review.
Both December video links remained inaccessible. Section dimensions,
artwork and full app acceptance are unresolved.

## Rebuild

From the repository root with Blender 4.3.2 and NumPy, run

```sh
ARENA=barn EXPORT=public/img/arena/bowl-barn.bin LM=1536 BAKE_SAMPLES=32 LM_SAMPLES=16 blender -b --factory-startup --python-exit-code 1 -P tools/court3d-arena/bowl.py -- . /tmp/barn
STYLE=barn EXPORT=public/img/arena/board-barn.bin LM=1024 BAKE_SAMPLES=64 blender -b --factory-startup --python-exit-code 1 -P tools/court3d-arena/scoreboard.py -- /tmp/barn
```

Keep the bowl BIN and WebP and the board BIN and PNG. Leave the common tone
table unchanged. The bowl's intermediate PNG can be left out. The game
selects the building for the built-in MIN school at its 14,625-seat default
or a School Info building of `barn`. Explicit school settings win. The
rotating pool and the NBA's `minnesota` are separate. School art and
paint normally arrive separately through the school's own data.

## What the sources establish

* [University facility history](https://gophersports.com/sports/2026/6/12/facilities-the-barn-blue-cross-blue-shield)
  and [June 12, 2026 announcement](https://gophersports.com/news/2026/6/12/athletics-blue-cross-and-blue-shield-of-minnesota-and-the-university-of-minnesota-announce-collaboration-to-advance-health-statewide)
  establish the new identity and describe the lofts and club. The historical
  count of lofts added does not establish the current bay spacing.
* [University ticket map](https://gophersports.com/sports/2025/3/27/minnesota-golden-gopher-mens-basketball-tickets)
  and `barn_plan.py` give the numbering, student end (109–113), media
  corner (203), and home bench on the left with benches across the court.
  The chart is schematic. In bowl.py the bench side is negative y.
* Row labels checked on December 28 at RateYourSeats. Replace the section
  number in [106](https://www.rateyourseats.com/the-barn-blue-cross-mn/seating/sections/106)
  or [116](https://www.rateyourseats.com/williams-arena-minnesota/seating/sections/116)
  for the other sections. Both URL forms were needed.

| Sections | Published labels |
| --- | --- |
| 101, 102, 120 | 1–30, 1–29, 2–29 respectively |
| 103, 119 | 8–29 |
| 104–107, 115–118 | 2–28 |
| 108, 114 | 2–30, 2–29 |
| 109, 113 | 24–34, 23–34 |
| 110–112 | 1–32 |
| 201, 202, 224 | 1–16 |
| 203, 223 | 4–15 |
| 204 | 1–13 |
| 205–210, 216–222 | 1–12 |
| 211–215 | 1–15 |

The 100-level side entrances are at 12 and 23, the student end's at 6.
The upper home end starts its entrances at 3 and the opposite end and
straight sides at 4. See [201](https://www.rateyourseats.com/the-barn-blue-cross-mn/seating/sections/201),
[207](https://www.rateyourseats.com/the-barn-blue-cross-mn/seating/sections/207)
and [211](https://www.rateyourseats.com/the-barn-blue-cross-mn/seating/sections/211).
The row limits come from [109](https://www.rateyourseats.com/the-barn-blue-cross-mn/seating/sections/109),
[111](https://www.rateyourseats.com/the-barn-blue-cross-mn/seating/sections/111)
and [113](https://www.rateyourseats.com/the-barn-blue-cross-mn/seating/sections/113).
 Chairbacks generally run through 23 below
and 3 above. The portal widths, stair runs and the transitions between
seating types are estimates. The model splits the backs of 110 and 112
for the student wedges. Only the outer halves continue past row 32.
The last two treads repeat the preceding rise and run, with estimated
widths. The model still lacks independent front landings, accessible platforms and full suite seating.
The generated spectator points exclude courtside people. Do not equate
their count to ticket capacity or fill the difference with extra rows.

* [University end view, July 21, 2025](https://gophersports.com/news/2025/7/21/gopher-mens-basketball-announces-2025-26-nonconference-schedule)
  shows the barrel vault across the short dimension, paired banner runs,
  truss lighting, support columns, continuous balcony ribbon and the
  squared-off gallery. [Golden Gopher Fund](https://goldengopherfund.com/tickets-and-parking/premium-seating/williams-arena/index.html)
  and the MPR sideline view in `barn_board.py` show the overhang and
  tapered scoreboard. The dated images are earlier-season references.
  Check the [December 20, 2026 game](https://www.youtube.com/watch?v=LbwtjBAp3mo)
  frame by frame before signing off current signs, colors and court art.
  The [December 16 Texas Southern highlights](https://www.youtube.com/watch?v=cY7QslnTEa8)
  are a second game reference. Neither video returned usable frames here.
  No measurements were taken from either video.
* The end photo at 768 × 433 gives about 194 px across the near baseline,
  104 across the far one, with y about 338 and 233. Extending the court
  edges gives a horizon near y=112. At center court the projected scale
  is roughly 2.7 px/ft. The bottom of the board near y=208 is about
  60–70 pixels above the projected floor center. The resulting 25 ft lift
  is provisional. Perspective, lens correction and the visible front
  being nearer than the center all affect it. Only screen dimensions are
  published. See `barn_board.py` for the housing trace. The game uses the
  same geometry with live main screens, name strip and upper and lower LEDs.
* The apron transition uses the 7.5 ft estimate from `barn_deck.py`.
  The renderer still puts the court surround and people on one plane.
  The two-foot drop must move together with benches, photographers and
  scorer positions. Baking a second floor under that plane would hide it.

## Limits on the reconstruction

The model's setback, rake, individual seat pitch, portal depth, suite
divisions, steel spacing, lamp distribution, roof curve and materials
are approximations. The roof, banks and aisle profiles in `barn.py` are
editable together. Check in-engine broadcast, baseline and spectator
views, including lowered courtside sightlines, before treating it as
finished. The live game supplies banner content and court graphics.
No sponsor artwork, retired numbers or current floor marks are inferred
from earlier seasons. A full browser game and the full Vitest suite
remain to be checked.

## Runtime check, December 28, 2026

Version 2 invalidates both cached bowl files after the student-end rebuild.
The game and seat chart agree on all 12,842 positions and orientations after
accounting for draw order. The scorer's table still spans y = −7.2 to −5 ft
(TABLE_Y and TABLE_D in geometry.ts), entirely on the court side of the
estimated −7.5 ft edge. BENCH_Y is −8.6 ft. Lowering everything past the
edge alone would leave the table on top. A bench-side game view must resolve
the table recess or setback before moving its collision box, people, screen
and reflection together. The [Wisconsin account](https://uwbadgers.com/news/2022/2/24/mens-basketball-lucas-jordans-turn)
confirms the two-foot height in 2022 but does not locate the edge.

## Sideline banks, version 3

The [Golden Gopher Fund balcony view](https://goldengopherfund.com/assets/media/pages/tickets-and-parking/premium-seating/williams-arena/balcony-club/balcony-club-2.webp)
and [refinish view](https://www.woodfloorbusiness.com/news/article/15133982/wood-floor-of-the-week-court-at-storied-university-of-minnesota-venue-gets-rustic-refinish)
show a continuous chair block behind midcourt. The two central ticket
sections share that block. In the 512 px square refinish crop the inner
stair edges at the front are near x=182 and 332, center line x=257,
chair pitch about 7 px. Model 21 chairs between these stairs and seven
accent rows over the plain front row. The opposing bank and exact
individual chair positions are approximations. The two flanking runs
simplify the outer stair breaks. The upper deck and student end are
unchanged. The two colors use the existing lower and dark seat channels.

The [Dec 16 game photo in the Dec 17 report](https://gophersports.com/news/2026/12/17/mens-basketball-crocker-johnson-scores-21-to-lead-gophers-to-win)
shows maroon seating and the live score ribbon. It does not establish
the chair pattern or table depth. The [school palette](https://brand.carlsonschool.umn.edu/look-like/colors)
supplies maroon and gold for Minnesota home games, not measured chair
reflectance. School Info and neutral games retain their own palettes.
Neither the cropped action shot nor the earlier empty-building images
verify 2026–27 floor signage or the platform edge beside the scorer.

## 2026–27 name and deck sightlines

The [June 12 university announcement](https://gophersports.com/news/2026/6/12/athletics-blue-cross-and-blue-shield-of-minnesota-and-the-university-of-minnesota-announce-collaboration-to-advance-health-statewide)
and [Dec 16 home game](https://gophersports.com/news/2026/12/17/mens-basketball-crocker-johnson-scores-21-to-lead-gophers-to-win)
establish the venue name. Use it for the 2027 season's opening card and
the existing live board name slot in otherwise unnamed built-in home games.
This follows the game's sign convention. Physical sponsor art and the exact
message rotation on the real board have not been established.

Run barn_views.py as described in its header. On version 3 all 13,032
tread-to-head segments cleared the panels. The gallery underside intercepted
37 rays to the center spot, 152 to the left rim center and 108 to the right.
Counts overlap. These are geometric checks using nearRows.ts head height,
not obstructed-ticket counts or a substitute for the browser camera.
Compare back-row photographs before changing the provisional overhang.

## Version 4 — lower deck sightlines

The [section 113 row 34 photograph](https://www.rateyourseats.com/shared/Williams-Arena-MN-Section-113-Row-34-on-11-15-2017f.jpg)
shows the far hoop and center mark under the overhang. A column sits
in front of the near basket. The filename dates this view to 2017.
Use it only as a constraint on the relationship between decks.
In v3 the gallery itself hid the far hoop from all eight modeled seats
on that row of 113. Center obstructions were elsewhere in the bowl.

Keep the first-order rise and reduce the quadratic contribution at
normalized depth 1 from 5 to 2 feet. This is a model fit, not a survey.
It keeps the row counts, first tread, student extensions and balcony
fixed in plan. Version 4 clears all 39,096 seat-to-target rays against
the deck panels. The test intentionally excludes columns, rails, fans
and board geometry. It cannot establish that every ticket has a clear
view. Nine additional panel rays cleared from camera.ts makeCamera
positions (main, replay and baseline rigs aimed separately at either
rim and the center spot, 1920 × 1080, shot width 60 ft).

Still pending actual browser playback, 2026–27 video frames for the
court and signs, and a coordinated raised platform, bench and table
placement check. The December 20 video again yielded no frames.

## Version 5 — gallery posts

[Section 211, row 7](https://www.rateyourseats.com/shared/Williams-Arena-MN-Section-211-Row-7-on-11-15-2017f.jpg)
shows the upper seating, overhead steel and opposite end from the
student end. The photo dates to November 15, 2017. It does not establish
column coordinates or the current seating manifest. The existing four
post locations and sizes remain estimates. The university ticket map
above gives section numbering, not post clearances.

The packed v4 asset fails the gallery clearance check in bowlData.test.ts.
Four bench centers were only 1.02–1.09 ft from post axes in the source.
Reserve the modeled radius (0.6 ft) plus half a bench pitch (1.55/2 ft).
This removes one placement at each post and moves no other seat.
13,028 simulated places remain. This is a collision fix, not a change
to Minnesota's reported capacity. Rechecked 39,084 deck rays and the
same nine camera rays as v4. Steel can still obscure a spectator's view.

The December game videos above still did not yield frames. The local
Chromium launcher lacked its browser executable, so actual game playback
and the platform and signage checks above remain open.

## Exhibition lookup

With master 362198a6, exhibitionLooks.ts can supply undefined capacity
from a missing season row. A Minnesota school with sid 3 and local tid 0
then loaded kirby. ArenaName.test.ts exercises both local and encoded
school IDs. A missing capacity now requires Minnesota region and MIN
abbreviation together, with no School Info override. Explicit capacities
retain the previous selection. The gallery and board remain the v5 bowl
and separately baked board. No mesh change was needed.

## Student section placement

The [2026 pricing chart](https://dxbhsrqyrr690.cloudfront.net/sidearm.nextgen.sites/gophersports.com/images/2026/3/2/MBB-SeasonTicketPriceMap-2026.jpg)
labels 109 through 113 as students. The [student ticket page](https://gophersports.com/sports/2026/6/4/minnesota-golden-gopher-student-tickets)
confirms the 2026–27 basketball program. Model those places as home
supporters when occupied. This is a crowd choice, not a measurement of
actual attendance, clothing or standing time. The straight lower end
facing left contains 1,103 simulated places, including the two wedges.
Keep the normal attendance logic and playoff color groups. If a group
has no home look, retain its original draw. Neutral events and School
Info overrides retain the normal crowd. No change to the v5 mesh.

## Raised perimeter fit, December 29, 2026

Run from the repository root with Blender 4.3.2 and Node 24.

```sh
blender -b --factory-startup --python-exit-code 1 -P tools/court3d-arena/barn_views.py
BARN_DECK_CHECK=1 ARENA=barn EXPORT=/tmp/bowl-barn.bin LM=1536 BAKE_SAMPLES=32 LM_SAMPLES=16 blender -b --factory-startup --python-exit-code 1 -P tools/court3d-arena/bowl.py -- . /tmp/barn
node tools/court3d-arena/barn_fit.mjs /tmp/bowl-barn.bin
```

Keep this export outside public. The option replaces the flat ring with
2,603 square feet of model floor at z = -2, wraps the wood in four
vertical faces and closes the eight bank fronts down to that floor.
The live wood remains a separate surface. The area is calculated from
the schematic front outline and the 7.5 ft apron estimate in barn_deck.py.
Neither December video yielded frames to refine that estimate.

The diagnostic bake has 30,592 vertices, 19,574 triangles and 13,028 seats.
The loader reads a far lip at y = -7.5. All 30 bench seat centers are
below the platform edge at y = -7.7, but all 30 standSpot centers are
on the wood at y = -6.4. This checks centers only, not chair footprints.
The flat table spans y = -5 to -7.2. Moving its front back 2.5 ft would
just clear the edge. Lowering the existing table would leave 0.7 ft of
its face above the wood. These are conflicts in the engine, not measurements
of the real furniture. Verify the table and transition geometry before
moving props, players and staff together and clipping the live surround
in both renderers. Retain the v5 public asset until then.

### Lower-floor furniture fit, diagnostic only

The standard sideline fails the mesh check by 2.58 ft. The padded rail
projects .08 beyond the nominal table front. Move the table, rear
counter and riser together. The study uses y = -7.58 for the front,
-8.94 for team chair centers and -7.74 for standing centers. The 1.44 ft
allowance comes from the existing seated shin proxy. Trim unused ends
of staff platforms at the bank corners. Keep towels and coolers with
the benches and omit court tape from lower-floor geometry.

These are engine offsets against the estimated deck above. Neither the
2026–27 ticket map nor the December game report establishes furniture
dimensions. Do not ship these files as replacements for shared assets.
Use a separate output directory with the diagnostic bowl already in it.
From tools/court3d-arena run

```sh
out=/tmp/barn
mkdir -p "$out"
BARN_DECK_CHECK=1 blender -b --factory-startup -t 2 --python-exit-code 1 -P barn_mesh_check.py
for s in sideline courtside; do
  BARN_DECK_CHECK=1 SET=$s EXPORT="$out/$s.bin" LM=1024 BAKE_SAMPLES=128 blender -b --factory-startup --python-exit-code 1 -P props.py
done
python barn_props.py "$out/sideline.bin" "$out/courtside.bin"
node barn_fit.mjs "$out/bowl-barn.bin" "$out/sideline.bin"
```

Blender 4.3.2 preflight includes variant meshes and 24,864 expanded
extras triangles. Packed sideline and courtside contain 17,454 and
26,898 expanded triangles with minimum horizontal deck clearances of
0 and .602 ft respectively. All 30 paired seated and standing centers
fit after alignment. This tests the deck and bank boundary only.
Mutual furniture clearance, moving bodies, access steps, table visibility
and shadows across the drop still need live verification. Both renderers
must move personnel, panels and props together and retain photo markings
on the upper surface. No changes to live assets or camera behavior.

### Basket contacts in the raised-floor variant

The Blender basket's four floor contacts span 5.1–11.5 ft behind
the line and 22.4–27.6 across the court. The 7.5 ft model apron left
4 ft of the kick strip unsupported at each end. In the diagnostic
courtside set only, continue the top through the existing riser cutout
to the nominal BASE_FOOT limits. Each top is 4.1 × 5.4 ft. Neither
the basket nor its rim moves. These are shared game mesh dimensions.
The university's [facility page](https://gophersports.com/sports/2026/6/12/facilities-the-barn-blue-cross-blue-shield)
and ticket chart do not establish actual anchoring. Both December
video links above remained inaccessible. Verify from baseline imagery
before enabling any platform in play.

After the courtside bake above, also run

```sh
BARN_DECK_CHECK=1 BARN_COURTSIDE="$out/courtside.bin" blender -b --factory-startup -t 2 --python-exit-code 1 -P barn_mesh_check.py
```

The previous file fails on the missing left support. The new 128-sample
export has 26,918 expanded triangles, touches the apron and provides
22.142 sq ft per end after packing. No previous courtside triangle's
bounding box intersected either open support footprint. This does not
test live rendering, stepping off the court or personnel clearance.

### Courtside layout parity

The game now uses a DOM-independent courtsideLayout.ts for the seats,
risers and fallback accessories. Pass the estimated deck only in the fit
check until both renderers load matching furniture and apply the lower
origin. Unchanged shared exports still require the default flat layout.

From tools/court3d-arena after baking both furniture sets run

```sh
node barn_fit.mjs "$out/bowl-barn.bin" "$out/sideline.bin" "$out/courtside.bin"
```

All 204 chair centers, local elevations and directions matched the packed
first instance group at file precision. Six fallback accessory centers
land over the lower floor. The original seat and step arrays were unchanged
for all 27 combinations of zero through two rows with either home bench.
These are export checks, not surveyed seat coordinates. The December
16 and 20 videos remained inaccessible. Verify the bench transition,
reporter, shadows and camera cuts before switching the live variant.

### Fallback risers and elevation

The fallback renderer formerly drew a single box across each basket.
It now uses the same two spans as props.py step_box, including the
0.1 ft modeled allowance around STANCHION_HALF. This correction applies
to the flat shared set too. The 54 standard row/bench combinations retain
the same seats.

The optional courtside deck input now includes a positive drop in feet.
Seats, risers and fallback accessories are returned in world coordinates.
The fit script converts heights back to local coordinates only when
comparing packed chair instances. For the two-foot diagnostic drop,
204 seat centers and six accessory centers land on the perimeter or
a single riser. The two basket continuations end at court height.

Do not set the deck on the live v5 bowl. The shared GPU furniture,
bench transitions, reporter and ground shadows still need matching
origins and the live floor must terminate at the fascia. No new
dimensions were inferred from the 2026–27 chart or the December game
report. Neither linked December video returned frames for verification.

### GPU furniture for the raised variant

Blender 4.3.2, 1024 square, 128 samples. Use the same raw directory
as the sideline and courtside fit export above. From tools/court3d-arena
run the following with meshoptimizer 1.3.0 installed in $lib.

```sh
BARN_DECK_CHECK=1 EXPORT="$out/extras.bin" LM=1024 BAKE_SAMPLES=128 blender -b --factory-startup --python-exit-code 1 -P extras.py
python barn_pack.py "$out" ../../public/img/arena "$lib"
node barn_gpu.mjs ../../public/img/arena
```

Fixed vertices and instance origins move down together before cutting.
Moving the repeated meshes as well would apply the drop twice. The
pre-cut expanded triangle checks covered 17,454 sideline, 26,918 courtside
and 24,864 accessory triangles. After cutting, the GPU parser read 204
courtside chairs, 30 bench chairs and 137 accessory instances. Chromium
decoded all three lightmaps and the live v5 bowl map. This was an isolated
loader check with WebGL2 available, not a game capture.

A deck layout now requests separate barn- assets and leaves baskets alone.
No live spec opts in. Keep v5 flat until the court surround, personnel,
reporter, table screens and contact shadows agree with the drop. Capture
the running game before approval. The December footage remains unverified.

### Court boundary in both renderers

The opt-in courtside layout supplies the wood rectangle to both renderers.
Canvas clips the apron and court together in camera space. WebGL clips
each textured quad in feet and derives UVs from the original extent,
including during the spectator stencil reset. Both bypass the old
flat-floor edge shading. The shared furniture shadow map would darken
empty wood at the old bench positions, so it stays off for this variant.
Replacement contact shadows remain outstanding.

In isolated Chromium tests at two pixels per foot, the 109 by 65 ft
estimated rectangle covered exactly 28,340 pixels in both Canvas and
WebGL2. The full 120 by 74 ft reference covered 35,520 before and after.
The GPU test used the floor shaders and an overhead test projection.
These checks establish agreement with the diagnostic mesh only.
The 2026–27 seating chart does not resolve transition steps and the
December video checks still did not establish their positions. The
reporter in crew.ts still uses reporterSeat() at court height and walks
past the table for interviews. Verify that route and bench traffic
before switching from v5. A complete game checkout remains necessary
for the broadcast, baseline and wide screenshots.

### Sideline personnel check, 2026–27 diagnostic deck

The reporter now follows the reserved first-row chair on either bench
orientation. Table officials follow the same translation as props.py
(rail front -5 to -7.58 ft, chair -8.1 to -10.68 ft, floor -2 ft).
These are model coordinates using the estimated apron. The existing
1.8 ft rise from the reporter chair ends at -7.54 ft. Blend the root
to court height during that motion and reverse it on return. This does
not model exact foot contacts. Minnesota's [Ryan Saunders account](https://gophersports.com/news/2004/12/29/best_friends_freshman_guard_ryan_saunders)
confirms steps historically. Neither it nor the 2026–27 price map
establishes current stair positions. Both December video links remained
inaccessible. Do not infer a stair location from this route.

Isolated reporterState check at 5 ms intervals over 42 seconds, both
bench orientations and floor variants, reached court height and returned
to seat height continuously (pose phase and facing stubbed). Layout tests
check the actual reserved seat and table coordinates. The Blender panel
rays and Chromium pack load still pass. Full game capture remains blocked
by checkout TLS failure. Keep v5 active until player and coach transitions,
table surfaces, shadows and full camera checks are resolved.

### Bench transition check

Canvas and WebGL now translate bench states and team staff at draw time
when the matched deck is supplied. Keep the replay and flat venues unchanged.
From props.py and geometry.ts the chair line shifts from -8.6 to -9.94 ft
and the seated root from -7.7 to -9.04 ft. Retain the existing standing
point at -6.4 ft. Recover the two feet of elevation by the estimated
-7.5 ft lip. This interpolation is a clearance test, not measured footwork.
The four layout tests passed under Node with Vitest assertions adapted,
including 101 samples per team. The Chromium loader read all three
furniture packs and the 13,028-seat bowl. Neither December clip could
be checked for individual foot contacts. Both Git endpoints again
failed certificate verification. Before enabling this variant check
substitution handoffs, distant sprites, chair and shoe contact, table
reflections and shadows in the actual game.

### Scorer's table registration

Apply the props.py rail translation to the two rows of media, their
equipment, fallback counter and riser, top and sign. The lowered front
would reflect from below the wood. Suppress the old full-height reflection
until a clipped one can be verified. The 2.58 ft setback and 2 ft drop
are model offsets from the existing estimate. The 2026–27 map does
not measure the table and the two December video links failed again.

An isolated Node check with appearance dependencies stubbed compared
21 media positions, including 9 front row, and 32 equipment positions
for the default seed. Four layout tests also passed. Chromium loaded
v5 and the furniture packs, and Blender panel checks reported no blocked
rays from 13,028 seats. These checks exclude actual gameplay. Both Git
hosts failed TLS verification on retry, leaving game capture, substitution
handoffs and final visual approval outstanding. Keep v5 active.

### Integrated preview, 29 December 2026

Load the game page with the query parameter `barnDeck=1` before
opening a Minnesota home game. Reload without it to return to v5.
The flag is sampled at module initialization to keep cached assets
consistent. It only selects the exact barn key. The paired
bowl-barn-deck.bin and bowl-barn-deck-light.webp are the existing
30,592-vertex diagnostic bake above. The building paint and crew now
receive the same selection as the asset loader. The 7.5 ft apron is
still estimated. This is a review build.

Chromium decoded both sets separately with the game loader. Each had
13,028 seats, the home bench on the left and a 1536 square lightmap.
With the flag, the Minnesota spec got the deck but Iowa and an
unspecified building did not. Eight adapted bowl checks, four layout
checks and the isolated media placement check passed. Blender panel
tests cleared nine camera rays and the seat checks. The official map
does not show step dimensions. The December videos remained unavailable.
Both Git checkout endpoints failed TLS verification. No full-game
render has been verified. Inspect the three cameras, substitutions,
shadow contact and fallback paths before making this the default.

### Court worker and camera check, 29 December 2026

The page's query is absent from the module worker URL by default. Pass
only barnDeck=1 to the court worker so the worker and page select the
same bake. Chromium module worker checks loaded the deck lightmap and
2 ft drop with this switch and v5 without it or with 0. Iowa remained
flat. The heads worker URL was unchanged. Fourteen targeted Vitest tests
passed across five suites using a local basketball test configuration.

A partial checkout through the GitHub connector now runs makeCourtLooks
and drawFrame in Chromium. Checked the 1100 x 620 Canvas path with the
WebGL bowl and Barn board after loading the lightmaps. Camera positions
in game feet were (47,120,62), (-15,18,12) and (0,88,16). The near
backboard partially obscures the lane at the low end view. The corner
view shows the scoreboard, trusses and student end. This empty-roster
test uses fallback hardwood and line paint without LiveCourt's SVG.
It does not validate the school art, gameplay, full GPU path or live
substitutions. Do not present these diagnostics as completed game
captures. Both Git endpoints still rejected the TLS chain and the
December videos did not provide verifiable frames.

### December 29, 2026 — simulated game preview

Chromium, barnDeck=1, 1100 × 620. In the isolated LiveGame renderer,
compileCourt with fakeGame("barn", 6), gid 123, season 2027, step and
homeLeft true, at beats[1].actionStart minus 700 ms produced ten shown
players. Wait for makeCourtLooks.paint.bowl and warm drawFrame twice.
The Barn deck binary and lightmap loaded. Camera positions in feet
were (47,120,62), (-23,9,17) and (0,88,16). The low view still has
near basket occlusion. The wide view exposed an InvalidStateError
when the Canvas center board cut strips after WebGL released the
ribbon canvas. The cache now borrows pixels on a miss and releases
them again. All three views rendered after the fix.

Preview limits: isolated SVG floor with default MIN lettering, supplied
clock and score, fallback Canvas center board and ad rotation, missing
head and fan assets and fonts. No full app or GPU board signoff.
[2026–27 guide](https://gophersports.com/documents/download/2026/10/27/245146_MBB_Media_Guide.pdf#page=5)
confirms venue naming. Neither December video yielded accessible frames
on retry. Keep the raised deck opt-in pending the measurements and
art checks above.

### December 29 — Canvas centerhung

Canvas used the generic style even when the selected Blender board was
barn. Mirror barn_board.py's eight profiles and four sloping video
panels, four cable anchors, name band, upper strip and lower score feed.
[University installation notice](https://gophersports.com/news/2012/5/24/Gophers_to_Improve_Sights_and_Sounds_at_Mariucci_Williams_Arena)
specifies 164 by 139 inches per active face. The 25 ft lift, equal
end faces and profile proportions remain model estimates. Canvas paints
flush screens without the Blender bezel offsets. The 2012 measurements
are historical. The 2026–27 ticket chart cannot confirm the mount and
both video links still failed to yield frames. No baked asset changed.

Ran Blender 4.3.2 barn_board.py dimension and normal assertions and
16 focused Vitest checks. Repeated the seeded Chromium preview above
on the merged sources. Wide view shows two adjacent faces with the score
below. Broadcast crops the crown and baseline retains basket occlusion.
Fallback art, game ads, missing auxiliary assets and lack of full-app
validation still apply. This is not a finished venue.

### December 29 — tracking camera and home photography

[December 20 home gallery against Alcorn State](https://gophersports.com/galleries/mens-basketball/mens-basketball-vs-alcorn-state/7529)
shows the maroon paint, lit fascia, narrow vertical gold banners with
maroon tails and the dark structure behind them in Tyson and
Crocker-Johnson basket views. These views do not resolve banner text,
spacing, center art or apron depth. Keep the SMU warmup photos out of
the Barn reference set. No new dimensions or sponsor graphics inferred.

At the 1100 × 620 broadcast framing above, the crown projected offscreen
but the lower score strip still passed the visibility test. The upright
tracking rig now omits the Barn centerhung throughout its pan. Perspective
angles retain their existing visibility rules. Verified failure before
and pass after in barnBoard.test.ts and checked three simulated views in
Chromium. The wide view retains the board. 17 focused checks passed.
The WebGL scene change transpiled but the full GPU game remains untested.
No static geometry changed. Raised deck and artwork limitations still apply.

### December 29 — WebGL preview and first wide cut

Reused the seeded possession above with gpuScene, gameSized, prepGpu and
gameShown in Chromium. The same raised bowl, board and three furniture
packs (ten files including lighting) matched the published blob IDs.
barn_gpu.mjs decoded 204 courtside, 30 sideline and 137 extras instances.
The raised and flat meshes share 13,028 identical seat positions, headings
and tiers, in 1/16 ft units. This checks export consistency only. The
[price map](https://dxbhsrqyrr690.cloudfront.net/sidearm.nextgen.sites/gophersports.com/images/2026/3/2/MBB-SeasonTicketPriceMap-2026.jpg)
does not give a seat inventory.

With the board out of sight for tracking, its first wide frame showed
black screens. Prime blank regions while hidden, preserving the normal
two full uploads per frame. After asset load, the observed counts were
2, 2, 1 then zero until the cut. Seven tracking frames followed by wide,
baseline and broadcast all returned true with zero WebGL errors. Both
video faces in the wide view showed the game ad. An immediate cold start
can still expose unpainted regions before enough frames have elapsed.

This isolated production renderer check predates the concurrent dribble
merge. It uses the default SVG, supplied score, fallback faces and fonts.
No full app or device performance signoff. The board dimensions and
deck assumptions above remain unchanged. Both December video URLs
still failed to provide frames. The 19 focused checks passed. Broader
local bowl checks require other buildings absent from this partial checkout.

## December 29 — 2026–27 retired jerseys

The December 20 basket views above support the narrow gold field and
maroon tail. Reuse the pipeline's existing swallow cloth (5.5 × 13.75 ft
in game). The notch, size, typography and positions are approximations.
No real dimensions or exact hanging order were recovered. Only style
existing league retirements in the 2027 season at the default Minnesota
school building. Keep custom sets, neutral sites and other eras intact.

For a renderer test only, the [school list](https://gophersports.com/sports/2020/3/17/retired-jerseys-numbers)
supplied Breuer 45, Brewer 52, Burton 34, Garmaker 53, Hudson 14,
McHale 44 and Mencel 30. Minnesota distinguishes jersey and number
retirements. These seven examples do not change league records.
The far run is title-only, so check the near run from across the floor.
The original wide camera is behind that run and culls its backs.

The deck fit and three courtside pack checks ran again. 21 focused tests
passed including schema, override and championship retention checks.
Two ten-frame GPU runs returned true without GL errors. The reverse
wide view from (18, -12, 6) toward (47, 25, 31), width 156, shows the
gold run partly occluded by the center board. Still an isolated game
with fallback faces and fonts, MIN floor text and preview deck.
No fresh Blender bake needed for the existing cloth. Video frames and
measured section layout remain outstanding.

## December 29 — Minnesota default center mark

The [2026–27 ticket chart](https://dxbhsrqyrr690.cloudfront.net/sidearm.nextgen.sites/gophersports.com/images/2026/3/2/MBB-SeasonTicketPriceMap-2026.jpg)
includes an illustration inside the seats. At 1500 px chart width,
crop x=880, y=315, w=260, h=160. At 3× enlargement the playing
rectangle spans approximately 596 × 317 px, the block M about
170 × 100 px, and MINNESOTA on the bench side about 132 px across.
Using 94 × 50 ft gives roughly 27 × 16 ft and 21 ft respectively.
This is scale from a diagram, not a measurement of the installed floor.
The illustration may predate the June naming change. The December 16
highlights page loaded without usable video frames. Do not infer
sponsor placements or typefaces from the diagram.

Use a simplified vector M in the standard center logo slot only for
the 2027 MIN school in Minnesota when both school imagery and floor
art are absent, outside trophy presentations. Keep custom floors and
team logos ahead of this fallback. Bench-side lettering uses the game
font only on a default court. No mesh or lightmap changes.

23 focused checks passed with two workers and 30 s timeout after
the worker test hit 5 s under concurrent rendering. All ten frames
in the isolated production GPU simulation returned true with no GL
errors. Reviewed baseline, broadcast and wide with the same test
retirements and fallback faces. Full app verification still pending.

## December 29 — press seating

The [men's season map](https://dxbhsrqyrr690.cloudfront.net/sidearm.nextgen.sites/gophersports.com/images/2026/3/2/MBB-SeasonTicketPriceMap-2026.jpg)
hatches 203 for media, leaving 204 in Zone 5. On both 13,028-seat
exports the upper diagonal facing 45 degrees has 231 positions. The
midpoint between the two blocks moves from (-39,-33) to (-71,-59) ft
in barn.py. Its home-end half contains 115 places on 12 rows. This
is model inventory, not a verified press capacity.

Previously these places could jump and clap like ticket holders.
On Minnesota home nights keep them seated and use unaffiliated adults
from the existing pool when available. Preserve the attendance draw.
This does not model desks or establish actual media turnout.

The regression failed on the original rise value 3649. After the fix
24 focused tests passed. The isolated game renderer returned 11 frames
without GL errors including the three normal checks and a view from
(6,14,18) toward (-57,-38,42), width 59. Existing geometry reused.
The December highlight pages still supplied no usable video frames.

## December 29 — substitution handoff

The [2026–27 seating chart](https://dxbhsrqyrr690.cloudfront.net/sidearm.nextgen.sites/gophersports.com/images/2026/3/2/MBB-SeasonTicketPriceMap-2026.jpg)
puts visitors to the right of the table viewed from across the floor.
The December 16 and 20 highlight URLs still yielded no frames.

Run barnTransitions.test.ts with the default deck. The stepped barn1
five-possession simulation sends 17 on for 15. At 43287.88 ms the outgoing
player transfers from evalPlayer to benchStates at y=-6.4 ft and z=0.
Sampled every 20 ms, the root descends once past the modeled lip and
settles at y=-9.04, z=-2 by 900 ms. The test checks a single visible
representation and continuity across the handoff. These are simulation
coordinates, not field measurements or a shoe contact test.

25 focused tests passed. In the isolated GPU renderer at 44187.88 ms
there were ten active players and 34 crew. Checked broadcast, baseline,
wide and the visiting bench from (49,12,9) toward (76,-8,2), width 36.
All 11 renders returned true without GL errors. Foreground players
partly occlude the close view. This exercises one substitution, not
every bench path or the full app. No changes to the bake.

## December 30 — built-in exhibition routing

The default school in collegeSchools.ts is Minneapolis Loons (MIN).
Without an arena capacity, gameBowlKey returned hammel instead of barn.
Use the roster's built-in abbreviation at the supplied sid to recognize
Minneapolis in this case. Keep the Minnesota alias for School Info.
An explicit capacity or custom building retains its previous behavior.

Verified the school tid and explicit sid paths, venue name, home bench,
different school, pro and alternate capacity in 26 focused tests.
In the isolated GPU game, sid 24 with no capacity loaded both raised
assets. The built-in /img/college/MIN.svg and LOONS remain intentional
for this fictional roster. Serve the SVG as image/svg+xml. The first
local run lacked that header and showed an empty center. The retry
showed the letter mark in baseline and broadcast, and the board and
rafters in wide. Ten frames returned true without WebGL errors.

The [school facility page](https://gophersports.com/sports/2026/6/12/facilities-the-barn-blue-cross-blue-shield)
and 2026–27 chart above remain the venue references. Neither December
video supplied frames. No new physical dimensions or Blender changes.

## Open Barn Lofts above the second deck

The [Golden Gopher Fund](https://www.goldengopherfund.com/tickets-and-parking/premium-seating/williams-arena/)
lists **19** spaces with 14, 18 and 24 person options under the new venue
name. The photos are undated and show older branding. Use them for the
structure only. [End view](https://www.goldengopherfund.com/assets/media/pages/tickets-and-parking/premium-seating/williams-arena/barn-lofts/barn-lofts-1.webp),
[along the bank](https://www.goldengopherfund.com/assets/media/pages/tickets-and-parking/premium-seating/williams-arena/barn-lofts/barn-lofts-2.webp)
and [from behind the seats](https://www.goldengopherfund.com/assets/media/pages/tickets-and-parking/premium-seating/williams-arena/barn-lofts/barn-lofts-3.webp)
show an open view over a low transparent guard, maroon handrails,
dark chair bases and a second row up concrete steps. Remove the tall
glazing in both bakes. The rear hospitality rooms, screens and small
chair marks remain unresolved.

No surveyed dimensions or suite-by-suite seating manifest. The existing
170 ft runs are divided into repeating 17 ft modeling units on both sides.
These do not assign leases or locate the 19 partitions. The 5 ft depth
remaining inside the existing wall gives two 2.5 ft treads. The 1.5 ft
step, 3 ft guard and seven chair silhouettes per row per module are
visual approximations for that envelope. No change to attendance, the
13,028 crowd anchors or the school's 14,625 capacity mapping.

Baked flat v6 and raised v2 in Blender 4.3.2 with LM=1536,
BAKE_SAMPLES=32 and LM_SAMPLES=16. Both pass the low guard and
stepped chair checks. All 27 focused tests passed. barn_views.py found
zero blocked panel rays (excludes railings, props and people). The
first elevated WebGL view exposed neutral gray trim. Corrected the MIN
home override and recaptured maroon seats, broadcast, baseline and wide
in the isolated game renderer. Missing head detail assets and full
application checkout remain limitations. The December videos still did
not yield frames for checking the season's installation and signage.

## Minnesota default lettering check, December 30, 2026

On the 1000 × 518 men's ticket chart linked above, the court spans
approximately 132 × 70 pixels. Both baseline inscriptions occupy 29–30
pixels and MINNESOTA spans 30 pixels. Scale by 50/70 to get about
21 feet each (roughly 0.7 ft per source pixel). This is a diagram
estimate. Limit the stock Minnesota 2027 end text to that width and
fit the bench text to 2 ft inside the game's 2.5 ft apron. That height
is a rendering compromise. Keep custom art and Minneapolis unchanged.

Verified with Minnesota / Golden Gophers, sid 24, no team image or
court overrides, in the isolated WebGL game. Broadcast and baseline
show the fallback M and gold lettering. Wide shows the existing board
and rafters. 27 focused tests passed and the Blender panel check again
cleared 13,028 anchors. Reused the unchanged raised v2 bake. Neither
December video returned frames on retry. The chart's conference and
sponsor art remains unverified for installation. The test roster and
ads are simulated and some head assets were unavailable.

## Passage continuity, December 30, 2026

Rechecked the university ticket plan and the row 4 entries for
[207](https://www.rateyourseats.com/the-barn-blue-cross-mn/seating/sections/207)
and [211](https://www.rateyourseats.com/williams-arena-minnesota/seating/sections/211).
The [lower](https://www.rateyourseats.com/shared/Williams-Arena-MN-Section-116-Row-14-on-11-15-2017f.jpg)
and [upper](https://www.rateyourseats.com/shared/Williams-Arena-MN-Section-207-Row-12-on-11-15-2017f.jpg)
angles date to November 2017. They support the presence of recessed
aisles and rails only. The December 16 highlights page returned an
iframe without footage and the other December link was inaccessible.
No new 2026–27 measurements. Portal locations, widths, run lengths
and rail heights remain the earlier estimates.

The previous model carried each row's fractional aisle width across
a widening bank and subtracted a mean rise from the lower rake.
This left zero complete matching floor edges at 174 internal joins
(rounded to six decimal places in feet). Use the actual preceding
tread elevation, recompute both sides at the rear edge, and connect
the tops of the side walls and handrails. The 58 four-panel strips
count modeled aisle halves, not real doors. No new seats.

Blender 4.3.2, LM=1536, BAKE_SAMPLES=32, LM_SAMPLES=16. The new
barn_views.py check fails on both earlier models and passes on flat v7
and raised v3, including 174 floor joins and 174 wall-top rail joins.
Both retain all 13,028 seat records unchanged. No blocked panel rays
(rails and people excluded). 27 focused tests passed. Isolated WebGL
loaded raised v3 and its lightmap for entry, wide, broadcast and
baseline captures. The full league client remains untested.

## Timeout chair handoff, December 30, 2026

The [Wisconsin road report](https://uwbadgers.com/news/2022/2/24/mens-basketball-lucas-jordans-turn)
supports the nominal 2 ft drop used by the current bake. The
[school venue page](https://gophersports.com/sports/2026/6/12/facilities-the-barn-blue-cross-blue-shield)
and ticket plan establish the venue and bench side. Neither December
highlights link yielded usable frames. The paths follow the game's
existing huddle choreography and are not observations of Minnesota's
staff or measurements of a particular timeout.

The default carried-chair origin y=-7.60 missed the baked chair
y=-8.94140625 by more than the 0.5 ft lookup radius. The GPU also
added court-relative lift to a base at z=-2. Translate the source to
the actual row. Keep lift relative to the moving floor through pickup
and return, then compensate for the baked origin only for GPU copies.
Canvas uses world heights. No mesh or lightmap edits.

All 30 sources matched individually in the packed sideline test and
each chair set on the wood decoded at z=0. Blender furniture preflight
passed and 28 focused tests passed after integrating master 9eaa87a.
Checked a simulated 2027 Minnesota timeout in isolated WebGL. The full
client and exact real-world chair routes remain unverified.

## Centerhung suspension, December 30, 2026

The [official loft view](https://www.goldengopherfund.com/tickets-and-parking/premium-seating/williams-arena/)
shows the housing and rafters under older branding. Neither the current ticket
chart nor the December game report supplies attachment details and the two
video links returned no usable frames. Retain the four existing lines without
inventing hoist hardware. These are model dimensions only.

The earlier WebGL cables stopped at 86 ft in open space. Canvas extended
them through the ceiling. At y=19 and 31 the model vault interpolates to
93.739 ft between the ridge and the next 15 ft sample. The packed check
failed on v1. All four v2 tips now meet the raised bowl ceiling within
packing precision. Blender 4.3.2 scoreboard.py STYLE=barn LM=1024
BAKE_SAMPLES=64, 480 points and 272 triangles. 29 focused tests passed.
Verified in isolated WebGL including broadcast, baseline, wide and a close
roof view. Full client and 2026–27 signage remain unverified.

## Barnyard crowd selection, December 30, 2026

For the 2026–27 student blocks 109–113 documented above, prefer adult
home models in each shirt group. This represents student ticket holders
with the available models. The map gives no ages or attendance mix.
If a group has no adult supporter, keep the previous home pool fallback.
The packed-seat regression previously selected child index 0 over adult
index 2. It exercises both shirt groups across the lower student bank.
The seat mesh, lighting, attendance draw and nonstudent assignments stay
unchanged. No new Blender bake is needed for this runtime selection.

## Full checkout checks, December 30, 2026

The production basketball build at 4a1fcca opened the Exhibition Game
screen in Chromium. Testing against the complete public directory resolved
the 13 missing-asset failures. The basketball project also exposed three
test environment issues hidden by the standalone runner. Its fetch shim
reads local files, so parse the embedded floor SVG as a data URL. Stub
OffscreenCanvas for the two drawing tests because the worker setup can
load the canvas module before module mocks take effect.

From the repository root after building, run
`pnpm exec vitest run --project basketball --maxWorkers=2 barn bowlData arenaSpec courtsideLayout scorersTable jumboSlice`.
All 50 checks passed across 11 files. No mesh or lighting changes.

The separate 1600 by 900 simulation fixture uses LiveCourt and the game
GPU scene, ten players, 2027 Minnesota vs Iowa and a supplied banner
roster. It covers broadcast, baseline, wide and roof angles. This does
not exercise league creation or launching a Minnesota game through the UI.
The [school announcement](https://gophersports.com/news/2026/6/12/athletics-blue-cross-and-blue-shield-of-minnesota-and-the-university-of-minnesota-announce-collaboration-to-advance-health-statewide)
confirms the name but does not establish painted sponsor placement.

Two cold starts reported GL_INVALID_OPERATION on a draw during warm-up
(texture and sampler mismatch). Both instrumented retries returned zero
GL errors across 11 frames each, including one serving the versioned
production workers with no missing requests. The failing draw remains
unidentified. Do not treat the clean retries as a confirmed fix.

## Exhibition and floor sampler checks, December 30, 2026

Created a college league in the production client and selected Philadelphia
at Minneapolis (school 24), College on both sides, neutral court off.
The 2026 exhibition requested board-barn v2, bowl-barn-deck v3 and the
Barn sideline, courtside and extras bundles. The opening camera showed
the raised court, but the board and title used “Minneapolis Arena”.
The [March 7, 2026 box score](https://gophersports.com/sports/mens-basketball/stats/2025/northwestern/boxscore/22588)
identifies Williams Arena. Use that name for season 2026 only. Retain
the June announcement's new name for season 2027 and respect custom
names and neutral sites. This does not date the installation of signage.

The separate 2027 renderer fixture reproduced error 1282 at the first
flatQuad of the raised apron. Unit 0 still held RGBA16I (36232) for
uPic, a floating-point sampler, while the apron had no image. WebGL
checks sampler formats even when uPicOn or uLit is zero. Explicitly
unbind unused maps and invalidate the player texture cache.

To stress the fix, omit arena.around and bind a complete 1 by 1 RGBA16I
texture with nearest filtering on units 0 and 1 immediately after
selecting the flat program through the scene's wrapped context, before
the floor sets its uniforms. Patching the raw prototype instead bypasses
the deferred state cache and changes the ordering. Both the normal
and forced runs returned zero errors in 11 frames each, including roof,
wide, baseline and upright broadcast views. This changes runtime state
only and reuses the existing Blender exports.

## 2025–26 floor check

In the [Golden Gopher Fund map](https://goldengopherfund.com/assets/media/pages/tickets-and-parking/ticket-info/2025-26-mbb-scholarship-seating-map.pdf)
the playing area spans approximately (1239,466) to (1510,611) at
2048 px page width. On a 94 by 50 ft court the 77 by 46 px M and
61 px Minnesota lettering agree with the later diagram. The two
Williams marks center near (1326,488) and (1429,590), about 11 ft
wide. Use approximate type only for the default real school in season
2026. Keep the fictional Minneapolis team distinct. Include season
in the memo dependencies so switching seasons removes the old name.

[Indiana highlights](https://www.youtube.com/watch?v=8yRpNdxHIFE)
could not be inspected frame by frame. The ticket illustration cannot
establish game-night ads or exact lettering. Conference and sponsor
art remain unresolved. Reuse existing baked geometry. The Minnesota
versus Iowa renderer fixture passed 11 WebGL draws at 1280 by 720
with simulated rosters and the three camera captures. 56 focused tests passed.

## Correction to 2025–26 floor check

The [school's March 13, 2026 image](https://images.sidearmdev.com/crop?height=579&type=webp&url=https%3A%2F%2Fdlyv80df02r89.cloudfront.net%2Fimages%2F2026%2F3%2F13%2Foverall_048_UIner.jpg&width=386)
supersedes the sales diagram for painted details. In the 386 by 579
baseline view the benches are on the right. Cambria panels center near
(234,264) and (86,310). The Barn and Williams Arena run along the
opposite apron. The near lane reads from right to left in the image,
with an outlined B. The [older Iowa sideline view](https://www.mprnews.org/story/2025/04/03/university-minnesota-naming-rights-williams-arena)
clarifies the lettering and confirms orientation. With the near lane
about 80 pixels across at the logo, the roughly 62 pixel mark spans
about 9–10 ft. Panel sizes and offsets are perspective estimates.

The same-season image is women's basketball. Applying this shared
floor to men is an assumption pending accessible men's video.
Use simplified type without the sponsor crest. No changes to 2027,
the fictional team, custom courts or the Blender exports. No measured
seat inventory was available to resolve the capacity discrepancy.

## Men's game confirmation, October 16, 2025

[University recap](https://gophersports.com/news/2025/10/16/mens-basketball-tyson-scores-28-in-exhibition-win-over-ndsu)
and [SI exhibition view](https://www.si.com/college/minnesota/gophers-basketball/5-takeaways-from-minnesota-s-exhibition-win-over-north-dakota-state)
resolve the shared-floor question for the North Dakota State game.
The 1000 px square photo shows Cambria Court near (496,783), outlined B
in the lane, Williams Arena across from the benches and Cub at the
corners, consistent with the four corner positions on the 2025–26
ticket chart. Rotate the two far marks for the bench-side audience.
The game's 2.5 ft apron constrains the type. The wordmark is approximate.

The Burton 34 panel near (121,273) measures roughly 41 by 72 px.
The end-wall panels have white names above portraits and outlined
maroon numbers below. Gold sideline pennants include postseason results,
not player numbers. Use the existing 6 by 12 ft tall mesh for the league's
2026 retirements, without invented portraits. Retain the existing hanging
positions pending wall measurements, so this does not duplicate the end
wall installation. Do not infer a 2027 layout change from this photograph.
No new mesh or lightmap required. The previous seating limitations remain.

## Player panel placement, December 30

The October 16 SI image above puts the player panels above the end
bleachers. The home bench is nearest the camera, with the opposite
student bank across the length of the floor on the men's ticket chart.
Use that end for the Barn's number panels in WebGL. Reserve the first
run for numbers so title cloth cannot push the panels back to the sides.
Overflow still uses the shared allocator.

In barn.py the end plane is x = 47 + 135 = 182 ft. The top tread
ends at x = 180 and z = 49.5. Place the run at x = 181, z = 70
(existing catwalk height plus 10), centered over 96 ft of wall.
The 12 ft panels end at 58 ft. These are model clearances and a
layout estimate. Neither the wall setback nor the span is surveyed.
The photo's flag gap and player portraits are absent. League retirements
supply the content. Keep the existing Blender bowl and banner mesh.

Verified the seven-number 2026 fixture at 1280 by 720 with an extra
camera at (83,25,31) aimed at (181,25,57), plus broadcast, baseline,
roof and wide. All 12 GPU draws succeeded with zero GL errors.
70 focused tests passed including mixed title and retirement ordering.

## 2025–26 vertical flag

In the [October 16 men's exhibition photo](https://images2.minutemediacdn.com/image/upload/c_fill%2Cw_1200%2Car_1%3A1%2Cf_auto%2Cq_auto%2Cg_auto/images/voltaxMediaLibrary/mmsport/all_gophers/01k7qsrrm16srxn52drt.jpg)
the vertical US flag at x 204–269 reaches roughly 125 px high versus
about 70 for the adjacent player panel. Their bottoms align. Use the
existing Blender tall cloth scaled by 1.75 (10.5 × 21 model ft), with
the pole 9 ft above the panel poles, in the 2026 Barn only. These are
perspective estimates. Preserve custom styles and league data. Split
the league's panels around the flag, so an odd count shifts its center.
The fixture with seven retirements shows three left and four right.
A league without retirements still gets the flag. There is no new bake.

71 tests passed. Checked 12 WebGL draws including the end, broadcast,
baseline and wide views. Portraits and seat inventory remain unresolved.

### Built-in Minneapolis home floor, 2025–26

MIN resolves to the Barn even when the region is Minneapolis. The old
Minnesota region check suppressed the venue art for the default Loons.
Use the selected home bowl for the 3D venue layer, retaining the school
check for the block M. Keep the flat view's fallback and respect custom
floors. Do not extend sponsor placement to 2026–27 without game evidence.

[North Dakota State exhibition photo](https://www.si.com/college/minnesota/gophers-basketball/5-takeaways-from-minnesota-s-exhibition-win-over-north-dakota-state)
shows the B1G lane, Cambria, Cub and near apron lettering. No dimensions
changed. Reused the baked Barn assets. 72 tests passed across 14 files.
Checked broadcast, baseline, wide and end views with the default MIN
identity. Loons lettering, center logo, game advertising and league
retirements are simulation content. The seat and portrait limits above remain.

### 2025–26 player images

The October 16 men's exhibition view above shows a portrait between
the white surname and the number. Fit a league player's own readable
picture within y=33..131 of the 200-unit tall face, between the
existing text rows. This is an estimated safe area on the same baked
cloth. A team crest is never evidence for a player's appearance.

New default MIN school game snapshots can carry the retired player's
photo URL separately from the season logo. No embedded or temporary
blob images are copied into replays. Missing images, older snapshots
and games without retirements cannot reconstruct the actual roster.
No historical portraits are distributed. Camera test only — passed
the same MIN image as a portrait on the left and as a team logo on
the right. Only the left image appeared beside the flag. Checked 90
tests and the WebGL end, roof, wide, baseline and broadcast views.
The seating chart still lacks per-row counts. Do not fill the gap
to announced capacity with unverified positions.

### Seat picker, December 30

Use the 2025–26 men's ticket plan linked above and the row ranges in
the table. Rechecked the split student banks at
[109](https://www.rateyourseats.com/the-barn-blue-cross-mn/seating/sections/109)
and [113](https://www.rateyourseats.com/the-barn-blue-cross-mn/seating/sections/113).
The listings are undated. They support rows 24–34 and 23–34 respectively.
The exact section boundary within a continuous sideline block is an
estimate at midcourt. Seat numbers within rows are game ordinals only.

Run python tools/court3d-arena/barn_sections.py after a geometry change.
The optional labels follow the same loops that place the Blender seats.
Sort by height, facing and coordinates because packed and loaded orders
can differ. A coordinate checksum guards against unrelated geometry.
The picker falls back to its automatic layout on a mismatch. No mesh,
lightmap or attendance change. Both exports cover sections 101–120 and
201–224, with 839 section/row combinations and 13,028 unique positions
excluding courtside. This cannot establish the venue's ticket inventory.
The Indiana video still could not be inspected frame by frame.

### Playable build acceptance, December 30, 2026

Rechecked the 2025–26 ticket plan and October 16 exhibition sources above.
[203](https://www.rateyourseats.com/the-barn-blue-cross-mn/seating/sections/203)
and [223](https://www.rateyourseats.com/the-barn-blue-cross-mn/seating/sections/223)
both list rows 4–15. The obstruction results below describe the model only.

Run BARN_ALL_SEATS=1 node_modules/.bin/vitest run --project basketball barnSight
for the full raised-deck sweep. Of 13,028 bowl anchors, 72 required eye
adjustment and two needed a nearby seat (one each in row 12 of 203 and
223). Both resolved within the selected row. The regular test samples
all 839 row midpoints and exhausts the two affected rows. This measures
the game's bowl sightline criterion, not freedom from foreground heads,
basket supports or partial views under the balcony.

17 WebGL draws without GL errors using the Minnesota school identity and
simulated Iowa game. Reviewed broadcast, baseline, wide, end, roof and
five direct seat cameras (109/34, 116/14, 207/12, 211/7, 101/1).
The overhang occupies the top of 109/34 and the basket support interrupts
101/1. Keep those structures. The render harness uses the game renderer
without the full league UI. No new bake needed. Exact ticket inventory,
individual historical portraits and frame-by-frame comparison to the
Indiana video remain unverified. Retain this playable build and revisit
those details if new evidence becomes available.
