# Rupp Arena | Kentucky men, 2025–26

[March 7 box score](https://ukathletics.com/boxscore/florida-55/),
[venue](https://www.rupparena.com/), [UK charts](https://ukathletics.com/ticketing/seating-charts/),
[student entry](https://ukathletics.com/student-ticket-information/),
[lower 33](https://www.rateyourseats.com/rupp-arena/seating/sections/33),
[upper 238](https://www.rateyourseats.com/rupp-arena/seating/sections/238).
Keep LEX (sid 57) in the existing college1 v4 Blender bake even when the
capacity picker would choose another building. See arenas.py on dark seats
and bowl.py on end stands and wall screens. Preserve explicit school files.
No new bake or modification to other schools sharing this geometry.

Measured packed mesh bounds, in feet, are x −221.1875 to 315.1875,
y −178.1875 to 228.1875 and z −0.0625 to 109, including scenery.
These are model extents, not architectural survey measurements.
87,847 vertices, 64,069 triangles, 17,276 crowd positions and 65 mapped
groups. The game's capacity of 20,545 is separate. The five reserved
groups 33, 34, 238, 240 and 241 cover 1,668 model positions. The picker
has no separate 239. Do not assign a block of numbered seats to the
standing-only eRUPPtion Zone. Exact standing boundaries remain open.

[UK floor announcement](https://ukathletics.com/news/2023/11/07/new-rupp-arena-court-design-to-be-installed-later-this-season/)
and interior views from midcourt and behind the basket support blue lanes,
white Kentucky lettering and the interlock. The 22 × 20 ft fallback is a
visual estimate. Retain Lexington branding unless renamed Kentucky.
[Florida highlights](https://www.youtube.com/watch?v=U7MsGPFTjmo)
could not be reviewed frame by frame. Photos alone do not date every
mark. Verify sponsor and SEC art, banner sequence, rail type and exact
season lighting before visual signoff. Staged Kentucky–Michigan camera
checks use the production renderer with no uploaded artwork.

## 2025–26 historical banners

[UK's one-banner rule](https://ukathletics.com/news/2011/04/04/56d868aae4b0dd14b0f237d2-131468205719526562/)
and [tournament results](https://ncaab.co/history/kentucky-wildcats-final-fours)
give eight champions, four runners-up and five other semifinalists.
The [end view](https://dynamic-media-cdn.tripadvisor.com/media/photo-o/0b/f5/a8/a3/rupp-arena-kexington.jpg)
shows a continuous row of blue rectangles with white borders and three
vertical columns. Older pictures establish the lettering convention,
not precise 2025–26 locations. The [January 24 gallery](https://ukathletics.com/news/2026/01/24/kentucky-ole-miss-mens-basketball-photo-gallery-4/)
and Florida highlights did not resolve the current suspension coordinates.

Use the shipped Blender rectangular cloth (6 × 9 ft), arranged in year
order on the existing far run. The renderer places it at y = −100.1 ft
and z = 93 ft. With 42% spacing these 17 panels use 142.32 of 150 ft.
This is a model fit. Real end placement and spacing remain provisional.
Keep saved team titles for overlapping years, custom banners and neutral
games independent. These historical decorations do not change league
records. No shell or lighting change needed.

## Hardwood calibration

The [UK design](https://ukathletics.com/news/2023/11/07/new-rupp-arena-court-design-to-be-installed-later-this-season/)
shows a 1200 × 640 pixel playing rectangle from (164,109) to (1364,749)
in the 1529 × 860 reference. Scale to 94 × 50 ft. The lane emblems
center at about (344,432) and (1186,432), with 35 px radii (2.74 ft).
The wing graphics start near (539,634) and (866,167), each 116 px
wide (9.1 ft). The baseline words span approximately 352 px (27.5 ft).
The center graphic occupies about 352 × 289 px (27.6 × 22.6 ft).
This supersedes the earlier 22 × 20 ft estimate. The fallback paths
share a local frame with the scoreboard but scale separately on wood.

[Installation coverage](https://www.aseaofblue.com/2024/10/1/24258907/kentucky-basketball-new-rupp-arena-court)
and the [January 2025 Florida gallery](https://ukathletics.com/news/2025/01/04/kentucky-florida-mens-basketball-photo-gallery-5/)
show the diagonal marks, blue paint and center stain. These predate the
target season. The March 2026 box score confirms the venue only.
Unable to extract the 2026 highlight frames. The state border, stain
density, conference emblem and lettering are approximations. Tiny apron
marks are omitted. Uploaded courts remain authoritative. The existing
v4 bowl, board, seats and lightmap are unchanged.
