# Kohl Center, Madison • 2025–26 men

The built-in Madison school and Wisconsin alias use college2 v6. Only Wisconsin
gets the real floor and scoreboard branding. Preserve custom floors and arenas.
Blender 4.3.2 checked that ARENAS["school-MAD"] equals college2 with SEAT
overridden to #a5141f. Reuse the shipped bowl.py bake and set that uniform
at runtime. No new binary needed.

## Evidence and limits

* [UW seating chart](https://uwbadgers.com/documents/download/2023/6/27/MBB_Kohl_Center_Seating_Map_2024.pdf)
  predates this season. Home bench toward 124, visitor toward 120, students
  at the Regent Street end. Reserve 114, 116–117, 214–216 and 314–316.
  See mixed sections below for 313, 317 and 115.
  Chart gates are exterior access points, not measured bowl openings.
* [UW game notes](https://uwbadgers.com/documents/download/2025/12/5/Gm9_Notes_MARQ_120625.pdf#page=12)
  list 16,838. The mesh has 17,678 positions across 89 groups including
  courtside, 1,516 in full student banks. Keep league attendance independent.
* [UW game photos](https://uwbadgers.com/news/2026/1/29/mens-basketball-badgers-comes-back-to-overtake-minnesota-67-63)
  and [ESPN broadcast still](https://www.espn.com/mens-college-basketball/game/_/gameId/401825478/minnesota-wisconsin)
  show the sideline and left basket, red key, white conference mark and
  baseline, tinted arc and center W. Artwork and colors approximate.
  [BTN](https://www.youtube.com/watch?v=DkMolfwgUt8) and
  [UW](https://www.youtube.com/watch?v=rxrEsuhTmqY) highlight links located,
  full moving footage unavailable for independent verification.
* arenas.py tier 2 photo calibration estimates the first ribbon at 28 ft,
  second at 48 ft and upper back at 68 ft. Model rows 23/9/12, lower
  pitch 2.55 ft, five end floor rows at 2.85 ft pitch. These are model
  measurements. Exact entrance widths, 2025–26 banner inventory, roof
  fixtures, sponsors and curved board dimensions remain unverified.
  See the replacement board and rigging measurements below.

GPU check used LiveCourt and the production game renderer with a staged
ten-player possession at 16,838 attendance. Broadcast, baseline and wide
frames returned GL error zero. Generated face workers absent in harness.

## Attendance calibration

[UW January 3, 2026 game notes](https://uwbadgers.com/documents/download/2026/1/2/2025-26_Notes_14_PUR_010326.pdf#page=12)
confirm 16,838 for basketball. The 17,678 bowl positions exclude 183
courtside chairs. Of the bowl positions, 1,389 are spare in the section map.
At 100% input, seat 16,289 mapped spectators and 366 overflow spectators
in the bowl, plus the 183 chairs. Preserve seeded preferences within each
group. The usual game-night attendance and hype calculation still caps the
input at 97% to allow empty seats. This calibrates visible occupancy, leaving
the shared Blender mesh and ticket simulation intact. The surplus positions
are not individually identified as closed seats by UW.

The often quoted 9 × 14 ft video dimensions refer to the former 2004
installation. Do not apply them to the replacement center hang without
a current drawing or calibrated views.

## Center hang, replacing the campus approximation for Wisconsin

[UW's 2025–26 record book](https://s3.us-east-2.amazonaws.com/sidearm.nextgen.sites/uwbadgers.com/documents/2025/11/2/2025-26_MBB_record_book.pdf?timestamp=20251116115809#page=225)
describes the 2017 circular LED installation as almost 35 ft wide and
22 ft tall. Use 35 ft nominal diameter and 22 ft overall body height.
[January 19, 2026 oblique](https://uwbadgers.com/news/2026/1/19/mens-basketball-five-things-to-know-uw-at-penn-state)
and [October 7, 2025 sideline](https://uwbadgers.com/news/2025/10/7/mens-basketball-wisconsin-mens-basketball-reveals-tip-times-tv-info-for-2025-26-season)
show the round header and score strip over tapered, separate video faces.
The [December seat view](https://aviewfrommyseat.com/medium/anonymous-20251223083118-59.jpg)
shows the red venue lettering on black and the narrow corner panels.

Model estimates from those views put about two thirds of the body in the
video stage (14 ft), 5 ft in the score ring and 3 ft in the name header.
The screen stage tapers from 28 to 26 ft across flats. Preserve the old
39.2 ft clearance pending rigging data. The 48 chords carry four repeated
feeds centered on the court axes. In-game team graphics replace ads and
live arena video. Exact panel seams remain unresolved.

    STYLE=kohl EXPORT="$PWD/public/img/arena/board-kohl.bin" BAKE_SAMPLES=64 blender -b --factory-startup --python tools/court3d-arena/scoreboard.py -- /tmp/kboard

## Men's rafters

[January 3, 2026 UW notes, page 12](https://uwbadgers.com/documents/download/2026/1/2/2025-26_Notes_14_PUR_010326.pdf#page=12)
list exactly three retired men's jerseys hanging in the building. Use
Nicholas 8, Finley 24 and Kaminsky 44. [Kaminsky photo](https://www.badgernotes.com/p/frank-kaminsky-inducted-wisconsin-athletics-hall-of-fame-class-2025)
shows the horizontal red cloth with a white edge. Apply that treatment
to all three. [Bo Ryan ceremony](https://uwbadgers.com/news/2024/11/11/mens-basketball-stripe-out-the-kohl-center-on-friday)
and [UW's 2015 banner video page](https://uwbadgers.com/news/2015/11/14/MBB_1114150609)
document the coach and finalist honors. The [student-end view](https://aviewfrommyseat.com/medium/pmp1322-20220503212905.jpg)
shows the red 1941 and white Final Four cloths. Use simplified type for
the event logos. Earlier photos establish designs, not exact 2026 locations.
The UW views linked under Center hang show the US and Wisconsin flags
above the ring. Stars and the state arms use simplified distance graphics.

Reuse the Blender wide cloth in banners.bin. The model uses 14.96 ft
width at the existing 76 ft banner elevation, 17 ft centers, 61 ft from
midcourt. Flag widths are 11 ft with tops at 74 ft. These are layout
estimates for clearance, not surveyed rigging. The eight men's honors
are a subset of the shared arena displays. Exact order, suspension points,
other sports, state seal detail and season video walkthrough remain open.

## Floor review

[UW notes, p. 12](https://uwbadgers.com/documents/download/2026/1/2/2025-26_Notes_14_PUR_010326.pdf#page=12)
identify Ab Nicholas. The [Jan 28 Minnesota broadcast still](https://www.espn.com/mens-college-basketball/game/_/gameId/401825478/minnesota-wisconsin)
shows the light arc, bold white baseline type and near-side red dedication.
Use the [608today wide view](https://608today.6amcity.com/badgers-basketball-game-day-guide)
only for the opposing layout, as its season is uncertain. Relative to the
94 by 50 ft floor, estimate an 18 ft inscription centered 24 ft from the
left end and 4 ft inside the near sideline, rotated through center for
the second copy. Estimate baseline type at 44 ft along the 50 ft end.
Font, exact widths, uniform white ink across smaller markings and far
placement remain approximations. These are runtime markings over the
existing baked bowl. No geometry or light map changes.

## Mixed sections

The UW chart above colors the back of both upper corners red.
The guides for [313](https://www.rateyourseats.com/kohl-center/seating/sections/313)
and [317](https://www.rateyourseats.com/kohl-center/seating/sections/317)
specify G through L. On the shipped mesh these are G/H/J/K/L, with
95 and 90 positions respectively. These guides are undated and do
not establish the precise allocation at every 2025–26 game.

In [115](https://www.rateyourseats.com/kohl-center/seating/sections/115)
the chart shows band seating toward 114 and students toward 116.
Split at court center (y = 25 ft), treating only the 178 positions on
the 116 side as students. This conservatively leaves out the small red
area behind the band whose row boundary is unclear. Total student
mask is now 1,879 model positions, independent of tickets sold.
The bowl bake, seat coordinates and capacity are unchanged.

## Shared rafters

[UW February 2026 notes](https://uwbadgers.com/documents/download/2026/2/12/WK16_OhioState.pdf#page=2)
confirm the six men's hockey titles. [UW's unveiling account](https://uwbadgers.com/news/2006/10/13/Hockey_Unveils_2006_NCAA_Banner_Tonight)
places the 2006 banner beside the five earlier titles.
[Stadium Journey interior](https://www.stadiumjourney.com/stadiums/kohl-center-s1423)
shows a run of red, white-edged horizontal banners with centered W and year.
Reuse the existing Blender wide cloth at the basketball row's estimated
height and spacing, mirrored across midcourt. The side, order, typography
and exact offsets are reconstruction choices. The reference is a hockey
view and does not establish visibility at every 2025–26 basketball game.
These displays do not add to team records. No new mesh bake required.

## February 13, 2026 stripe-out

[UW preview](https://uwbadgers.com/news/2026/2/12/mens-basketball-five-things-to-know-wisconsin-hosts-no-10-michigan-state)
identifies the sold-out Michigan State game and its section-based
cardinal and white promotion. [Game photos](https://uwbadgers.com/news/2026/2/13/mens-basketball-badgers-power-past-no-10-michigan-state-92-71)
show contrasting banks and some spectators out of color. Use the
existing promotional shirt share and normal simulated attendance.
The game center now links to a rolling promotions page. Estimate the
section split from the matching [November 2024 diagram](https://uwbadgers.com/news/2024/11/13/mens-basketball-starting-five-uw-hosts-arizona-in-stripe-out-game)
and [December 2026 diagram](https://dxbhsrqyrr690.cloudfront.net/sidearm.nextgen.sites/uwbadgers.com/images/2026/12/5/mbb-purdue-120826.png).
Both put even sections in cardinal except 14 and 16 on each deck,
making the student end white. The exact February allocation remains
unconfirmed. Do not apply this to other opponents or playoff games.
Use the real-name regular season matchup as the event key since
simulated schedules need not reproduce the date. No new geometry.

## Roof, lights and suspension audit

The production college2 v6 binary agrees with the photo calibration
in arenas.py. Its roof is at 82 ft, upper tier at 66.744 ft, catwalk
at 60 ft. The 208 light-face vertices form 52 quads at 58.375 ft.
The left/right limits are −66.1875 and 160.1875 ft, and the cross-court
limits are −20.6875 and 70.6875 ft. All are model measurements in the
94 × 50 ft court frame. No structural survey or fixture schedule found.

The original board mesh reached 100 ft. Derive the cable tops from
school-MAD's roof instead of using the default arena hoist height.
The shared Blender banner model already includes poles and suspension
wires. Its shader stretched them to 66.4 ft in this bowl, below both
the 74 ft flags and 76 ft honors. Draw to the roof when the standard
batten would be below a pole. This models clearance, not attachment hardware.

Compare the January UW oblique above with the
[SeatGeek center view](https://seatgeek.com/blog/kohl-center-seatgeeks-complete-guide-to-live-sports-at-the-university-of-wisconsin)
and [fan views](https://aviewfrommyseat.com/venue/Kohl+Center/).
The oblique shows alternating national and state flags around the ring.
Model opposite pairs tangent to the ring at 12 ft offsets in both axes
(about 17 ft radius). Pole angles, symmetry and clearances are estimates.
The latter references are supplementary and do not independently date
the rigging to 2025–26.
