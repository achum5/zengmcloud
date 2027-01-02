# Mackey Arena | Purdue men, 2025–26

West Lafayette (WLA) and its Purdue rename use college3 v4 in season
2026. Keep fictional branding until renamed. Neutral assignments and
user arenas retain priority. No second copy or new bake of the same bowl.

## Geometry and inventory

The MACKEY fit in arenas.py used two court-calibrated photographs.
These are estimates in feet from midcourt, not construction drawings.
Lower rear radius/elevation 88/18, tunnel rail elevation 29, upper rear
145/50, dome edge/apex 59/92 and light ring radius/elevation 45/67.
The bowl.py output has 18 lower and 25 upper nominal rows with local
exceptions in seatRows.ts. The game reads 15,375 positions. Do not
interpret that as attendance. [Purdue](https://purduesports.com/facilities/mackey-arena)
lists inconsistent figures of 14,876 seated and 14,804 total. The school
record uses 14,848. Retain the original assets pending a seat-level audit.

[Purdue student ticket information](https://app.purduesports.com/MBBStudentTicketInfo)
identifies general admission in 4–5, 13–14, 104–107 and 114–116.
[Seating chart](https://www.seatingcharthub.com/mackey-arena/?p=945)
corroborates those ends. The page is undated. Marking whole sections
selects 4,901 modeled positions, not a claim about memberships or
student turnout. Test samples a camera in each and two control sections.

## Visual checks and open work

[Wide view](https://seatgeek.com/blog/mackey-arena-complete-guide-to-events-and-visiting-purdues-iconic-arena)
and [earlier floor view](https://www.si.com/college/purdue/basketball/purdue-boilermakers-basketball-sells-out-every-home-game-in-2024-25-season-mackey-arena)
show the slanted P, black lanes, gold conference marks and dark apron.
The vector outlines, placement and lettering are approximations.
February 2026 Indiana and Michigan game photos show the board, upper
displays and banner groups from floor level. [NBC, Feb 17](https://www.youtube.com/watch?v=ulSpfNNxyEY)
was located but playback was not verified. Confirm artwork scale, Keady
inscription and baseline lettering against dated overhead footage.
The campus board, game-generated honors, light rig, access openings
and signage still need a season-specific comparison. No sponsor text
or banner years inferred. Renderer checks use a staged possession and
empty title history, not a saved league.

### Hardwood follow-up

[Section 108](https://aviewfrommyseat.com/venue/mackey%2Barena/108/)
shows dark lines on maple, light marks inside the black lanes and a
short inscription to the broadcast right of center, toward the near
sideline. Purdue confirms the Keady Court name. The lettering box
(x 53.5–63.5 ft from the left baseline, baseline y 45 ft from the far
sideline) is a visual estimate against the 94 × 50 ft rectangle.
The photograph's season and typeface remain uncertain. The GPU draws
its own lines after the SVG is rasterized, so use the same line style
for both paths. Leave custom courts and generic college3 games alone.
This change needs no rebake of the shared dome or seating.

### Men's national banners, 2025–26

[Sports Illustrated](https://www.si.com/college/purdue/basketball/look-purdue-boilermakers-update-men-final-four-banners-inside-mackey-arena-college-basketball)
documents the redesign before the November 4, 2024 unveiling.
[Purdue](https://purduesports.com/news/2024/04/17/purdue-celebrates-record-breaking-season-ending-in-final-four-run)
confirms the two title game appearances. The [unveiling still](https://sports.yahoo.com/watch-purdue-basketball-raise-2024-230627845.html)
shows the adjacent 1980 and 2024 black fields, gold date strips, the
orange 1980 emblem and the extra finalist line for 2024. The 1932
championship predates the NCAA tournament. Keep it separate.

The game uses the existing Blender rectangular cloth on the shared
far rail. The 1980 orange ball and numerals and the 2024 two-line shield follow
the November 2024 unveiling still. Both are simplified vector treatments.
Colors and lettering are visual estimates. The strip and cloth dimensions
are unchanged, so this uses the existing Blender bake. The 1932 and 1969 layouts,
rail position and sizes are approximations. February 2026 Indiana
game photos show groups high on the dome but do not resolve each
inscription. Full video playback and exact 2025–26 mounting order
remain unverified. Player and conference panels are outside this
group. User banner designs override it and simulated titles suppress
duplicate years. No change to neutral college3 geometry or seat count.

### Dedicated centerhung and attendance audit

[Daktronics](https://www.daktronics.com/news/Purdue-University-Upgrading-Fan-Experience-At-Mackey-Arena)
reports four curved 19 × 13 ft active faces and a 109 ft circumference,
3 ft high LED ring above them. [Project designer AJP](https://anthonyjamespartners.com/portfolio/purdue-university-mackey-arena/)
gives 13.5 ft height. Use the manufacturer's nominal active height.
Compare the [February 26, 2026 game photos](https://statenews.com/multimedia/msu-pulls-off-76-74-victory-at-mackey-arena-vs-purdue-for-first-time-in-12-years)
and [seating views](https://seatgeek.com/venues/mackey-arena/seating-chart)
for the tapered faces, dark corner panels, team name crown and rounded
lower band. [Highlights](https://www.youtube.com/watch?v=HxNABAY7K3s)
located, playback unverified. The four 11 × 20 ft corner displays
and four 3 × 47 ft fascia ribbons are separate from the centerhung.
Their exact alignment in the shared bowl remains unaudited.

The 0.55 ft bow, 2 ft setback at the foot, crown proportions and
housing depths are visual estimates. Retain the campus model's 39.2 ft
bottom elevation and approximate speaker arrays. Sign lettering, live
graphics and underside are simplified. Rebuild from repository root with

    STYLE=mackey EXPORT="$PWD/public/img/arena/board-mackey.bin" BAKE_SAMPLES=64 blender -b --factory-startup --python tools/court3d-arena/scoreboard.py -- /tmp/mboard

[Purdue's coaching record](https://purduesports.com/sports/mens-basketball/roster/season/2025-26/staff/matt-painter)
confirms average attendance of 14,876 through 2025–26. The 499 extra
modeled positions cannot be assigned to specific rows from that total.
Do not remove seats arbitrarily or alter other college3 schools.

### Upper displays, board v2

[Daktronics installation specification](https://www.daktronics.com/news/Purdue-University-Upgrading-Fan-Experience-At-Mackey-Arena)
gives four 20 × 11 ft corner pictures and four 47 × 3 ft fascia strips.
[Purdue's game production photographs](https://stories.purdue.edu/the-making-of-mackey-magic/)
show lit strips at the top of the stands and the larger displays under
the dome. These predate 2025–26. The [Indiana game gallery](https://www.idsnews.com/article/2026/02/indiana-purdue-basketball-hoosier-boilermakers-iu)
is a floor-level check only. The February 17 NBC video remains unverified.

The college3 mesh's diagonal trim starts at about radius 162 ft and
height 60 ft, above the dome edge. Fit separate cabinets just inside
the roof in the Purdue board asset. Retain the four diagonal bearings
from bowl.py. Radius 140 ft, corner center height 60.5 ft, strip height
to center 57 ft and paired offsets 12 degrees from each sideline normal
are model estimates. Each strip follows 12 chords with continuous UVs.
The game uses the main graphics and strip rotation. Actual sponsor
schedules and video feeds are unverified. The shared bowl is unchanged.

### Crown sightline, board v3

The [ESPN venue view](https://a.espncdn.com/i/venues/mens-college-basketball/day/399.jpg)
shows both lines of the top sign and the flanking marks from the stands.
This is undated stock photography, even where shown on a 2026 game page.
The v2 model put each sign 11.883 ft from the board axis, behind the
15 ft LED face. At the test eye (47, 87, 36) ft this hid the second line.
Fit the crown to the ring's axial and diagonal extents in scoreboard.py.
These are model measurements, not a survey. Retain the nominal 109 ft
ring perimeter and the existing 5 ft estimated sign housing height.

### 2025–26 crowd capacity

Use the 14,876 sellout figure in Purdue's coaching record and facility
page above for the men's home crowd. The shared Blender bowl has 15,375
positions. seatMap adds 183 spectator chairs (4 + 3 + 44 + 88 + 44)
outside that mesh, excluding staff and the reporter. That makes 15,558
modeled places, 682 above the reported gate. The section audit assigns
14,405 bowl positions to named rows and leaves 970 unmatched. Of those,
324 belong to section 110, where the map uses [rows 12–20](https://www.rateyourseats.com/mackey-arena/seating/sections/110).
Unmatched positions do not establish which physical seats to delete.

Apply the existing houseFill fraction to 14,876 and subtract the fixed
courtside spectators before computing the bowl fraction. At 50% this
targets 7,255 bowl fans plus 183 courtside, previously about 7,688 plus
183. Occupancy thresholds can tie. The existing no-show and early exit
rules still apply. This changes spectator density only. Physical row ends,
exact 2025–26 sign inventory and dated footage remain unverified.

### Near sideline

In the [SeatGeek wide photograph](https://seatgeek.com/blog/mackey-arena-complete-guide-to-events-and-visiting-purdues-iconic-arena)
the light MACKEY ARENA wordmark spans about 43 pixels of the 229 px
near edge in the 512 px preview. Scaling along that same line gives
94 × 43 / 229 ≈ 17.7 ft. Use an 18 ft maximum centered on midcourt.
The 2.5 ft apron is the game frame. Chromium measured the SVG text
box at 18 × 2.175 ft centered at (47, 51.25), inside the apron.
Use the engine block face and Purdue gold on near-black as approximations.
Checked the Purdue, fictional West Lafayette and custom court paths.
Only the first received the venue wordmark. This is a texture change,
using college3 v4 and Mackey board v3 without altering either mesh.

The [February Michigan gallery](https://purduesports.com/news/2026/02/19/purdue-vs-michigan-photo-gallery)
dates the matchup, not the SeatGeek image. The NBC video remained
inaccessible. Confirm the near text, baseline names and colors in a
dated full-court frame before treating this as a season-exact floor.

### Row inventory and spectator assignment

Checked the [Purdue section map](https://storage.googleapis.com/purduesports-com-prod/2025/05/16/phfP7rnQXhqhStEzpjDgp3rVuHEpbOU1zCWu7mzY.pdf)
and all 36 RateYourSeats listings under /mackey-arena/seating/sections/.
The [standard lower](https://www.rateyourseats.com/mackey-arena/seating/sections/1)
rows are 1–18 except [4–6 and 13–15](https://www.rateyourseats.com/mackey-arena/seating/sections/4)
at 6–18 and [8–11](https://www.rateyourseats.com/mackey-arena/seating/sections/8)
at A–M. Upper rows run [1–25](https://www.rateyourseats.com/mackey-arena/seating/sections/106)
except 110 as above. These listings agree with seatRows but are undated.

For the 2026 home crowd, prioritize positions in named rows before using
the shared mesh's unmatched positions. Preserve seeded preference order
within both groups. At sellout 14,876 − 183 − 14,405 = 288 overflow
spectators still need unmatched places. At half attendance none do.
This is a rendering compromise, not a measured distribution of tickets.
No change to camera indices, shared Blender geometry or physical capacity.

### Camera coverage after the renderer update

With master 46b98c0, check the middle seat of every mapped row in
36 numbered sections plus Floor, Home and Vis using the game's sitsUp
test. All returned a camera height. The numbered banks account for
13,947 distinct positions and the three other groups add 458, yielding
14,405. Check student eligibility for every one of those indices.
This verifies modeled sightlines at row centers only. It does not
establish real row lengths, end-seat views or exact banner placement.
The 183 separate courtside chairs are outside this camera sweep.

### Centerhung underside and lower fascia

The [State News floor view, February 26, 2026](https://statenews.com/multimedia/msu-pulls-off-76-74-victory-at-mackey-arena-vs-purdue-for-first-time-in-12-years)
shows a gray basketball on a black recessed field inside a gold rim,
with white BOILERMAKERS lettering below the main feed. Compare the
[opposite courtside angle](https://aviewfrommyseat.com/medium/anonymous-20250131171540-86.jpg)
for the underside only. That second image predates the target season.
In the 768 px game preview the disc spans roughly 104 px across a 165 px
base. Use 64% of the existing belly UV width, with a roughly 7% border
on each side. These are perspective estimates. Seam curvature, color,
type and rim width are approximate. The existing Blender v3 underside
already has a dedicated recessed surface. Paint it without changing
the mesh, lightmap, or live video regions. The lower strip repeats one
texture four times, so this models the visible face only and cannot
verify independent wording around the other sides.

### Board v4 — physical recess

[Purdue's February 25 preview](https://purduesports.com/news/2026/02/25/8-purdue-hosts-13-michigan-state-in-key-big-ten-clash)
places the Michigan State game in the 14,876-seat building on February 26.
In the [floor photograph](https://statenews.com/multimedia/msu-pulls-off-76-74-victory-at-mackey-arena-vs-purdue-for-first-time-in-12-years)
a gold perimeter surrounds a dark recess, with lighter seams across
the basketball. The earlier flat texture made the lip disappear at
oblique angles. Use a separate gold annulus and dark inner walls.
On the 1024 px view the left return is about 9 px on a roughly
230 px outer width. Model 0.85 ft per side on the 23.6 ft base,
leaving a 21.9 ft opening. The 1 ft setback from 39.2 to 40.2 ft
is a visual estimate. Preserve the disc diameter at about 15 ft.
No construction drawings or dated video frames established the depth.
The bake uses the existing scoreboard.py command above at 64 samples.
The shared college3 seating and its lighting stay unchanged.

### Corner display content, 2025–26

The February 26 State News floor view linked above shows a bright
table on a dark upper screen while the center screen shows action.
At 512 × 341 the panel near (213, 193) occupies about 28 × 15 pixels,
consistent with the 20 × 11 ft Daktronics face. This establishes a
display mode only. Exact headings, rotation and synchronization across
all four corners cannot be read. Use the game's existing two active
fives with jersey numbers, fouls and points as a simulation convention.
Keep the main feed when either lineup is incomplete. No mesh or UV
change requires a new bake. The existing v4 lightmap remains in use.

Capture fixture uses a staged possession and zeroed starter totals.
The shared college3 shell still limits row and entrance accuracy.
Same-season video confirmation and a surveyed seating plan remain open.

### Section 110 overflow audit

The May 2025 Purdue chart above locates 110 at midcourt. RateYourSeats
lists rows 12–20 but also captions a view as row 10. Treat the existing
row map as a modeling constraint, not proof of a press box or a closure.
The shipped mesh has 324 unmatched positions in 110. The other 646
unmatched positions cover the 288-person maximum overflow. Prefer these
before placing spectators outside the mapped depth of 110. A test that
gives every unmatched position in 110 first preference reproduced 288
occupants before the change and checks for zero after it. Keep the
shared college3 bake, row addresses and camera anchors unchanged.

### Lower Paint Crew apparel

Getty Images, Iowa State at Purdue, December 6, 2025, student reaction
views show a predominantly black bank with contrasting lettering.
The [Paint Crew rules](https://thepaintcrew.wordpress.com/need-to-know/general-rules/)
describe shirts, black jerseys and costume exceptions for lower seating.
These are historical rules, not proof of enforcement in 2025. Use the
Purdue ticket banks above, restricting the preference to 4, 5, 13 and 14.
Reuse adult home models in black without outer jackets when available.
This is a crowd approximation. No measured clothing ratio, costume or
shirt graphics are implied. Upper students, color-outs, neutral games
and fictional West Lafayette retain their existing wardrobe.

[NBC February 26 highlights](https://www.youtube.com/watch?v=nqtKyYU4iag)
were indexed but playback was unavailable. The older ESPN venue shot
has a different centerhung and cannot establish current baseline text.
No change to the baked entrances or court lettering on that evidence.

### Upper entrance and aisle camera audit

Purdue's May 2025 map above shows the 101–118 ring. The ESPN venue
photograph above shows repeated light-colored tunnel faces at aisle
bases. Its older scoreboard rules it out as a dated floor reference.
Neither the chart nor that photograph establishes clear opening sizes.

Measured from the shipped college3 v4 opaque triangles in court feet,
the 18 passages have floor z ≈ 19.2, soffit z ≈ 25.5 and jamb spacing
7.00–7.43 ft at the front of the covered portion. The design width
in arenas.py is 7 ft. The walls diverge with the bowl. The test uses
the three wall panels on each side from bowl.py to locate the jambs.
No seat center below the soffit lies in the central 7 ft of the
8 ft approach across four treads. This does not test rail clearance,
spectator bodies or the real building's circulation.

The camera sweep now checks both ends and the middle of every mapped
row, including Floor, Home and Vis. All pass sitsUp, which can accept
a standing view of midcourt. For visual review the additional camera
looks from (47, 30, 11) to (47, -78, 22) at a 60 ft framing width.
Keep the existing Blender bake pending stronger dimensional evidence.

### Keady Court lane graphics and baseline correction

[Purdue's February 17, 2026 recap](https://purduesports.com/news/2026/02/17/1-michigans-first-half-run-too-much-to-overcome-for-7-boilermakers)
dates the [Big Ten Plus Kaufman-Renn highlight still](https://www.bigtenplus.com/en-int/video/trey-kaufman-renn-highlights-vs-michigan-purdue-basketball-02172026/2111762).
In the 1529 px preview the right lane runs from approximately (440,516)
to (556,641) across the stripe. The B is on the far side and outlined
in gold on black. The gold 1 and G read toward the near sideline.
The artwork spans about four fifths of the 12 ft lane width. Keep
roughly 9.3 ft across and 4 ft deep. The clearance to the stripe
appears about a quarter of the mark depth. Model a 1 ft inset with
centers 16 ft from each baseline, replacing the old 9.5 ft centers.

The [SeatGeek wide image](https://seatgeek.com/blog/mackey-arena-complete-guide-to-events-and-visiting-purdues-iconic-arena)
shows the opposing orientation and BOILERMAKERS on the left apron.
The February still shows the start of the right lettering under the
video overlay. The matching full word on both ends is a reconstruction
supported by the earlier ESPN venue photo. The SeatGeek image is undated.
The lettering, path contours and 44 ft width limit are visual estimates.
Only the dated preview was readable, not continuous playback.
The floor SVG is rasterized at runtime, independent of the bowl and
centerhung lightmaps. Keep both v4 bakes and the existing WLA gate.

### Big Ten honors at the start of 2025–26

Use the men's row in [Purdue's championship table](https://purduesports.com/big-ten-championships)
for 26 regular-season titles from 1911 through 2024. The older headline
mentions 25. The [2023 tournament recap](https://purduesports.com/news/2023/03/12/5-purdue-wins-big-ten-tournament-title-for-first-time-since-2009)
supports two separate tournament honors through opening night, 2009 and
2023. Both 2023 wins belong on display. No postseason 2026 results apply.

The [WBAA photograph of the 2019 unveiling](https://www.wbaa.org/purdue-news/2019-11-06/purdue-men-defend-home-court-on-banner-night-79-57)
shows four black cloths over three, gold headers and dates, white titles
and a light tournament tab. The upper cloths are about 83 by 210 px
in the 1290 px image, consistent with the 2.6 aspect of the existing
Blender long cloth. The [Indiana game](https://purduesports.com/news/2026/02/21/7-purdue-rolls-past-in-state-rival-indiana-at-mackey-arena)
has a Getty Images Indiana v Purdue floor angle of Braden Smith driving
on February 20, 2026. It shows two tiers on either side of a corner
screen but does not resolve every date or the full sequence.

Use four groups of seven as a visual approximation. Mount the 6 ft
sleeve at 55% scale, 3.9 ft apart, at 68 and 58 ft on a 135 ft radius.
These are model fits, not surveyed coordinates. Fixed mounts use
banners.py cloth and the shipped banners.bin v4 without displacing
simulation honors or changing the shared bowl bake. Test the projected
clearance from both 21 ft cabinets, separation between cloths and the
28 distinct inscriptions. The rafter camera looks from (47,25,14)
toward (142,-70,59). Exact lettering, panel order and hardware remain
estimates. No additional video playback was available to resolve them.
