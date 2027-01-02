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
  Exclude mixed 313/317 and band/student 115 pending row boundaries.
  Chart gates are exterior access points, not measured bowl openings.
* [UW game notes](https://uwbadgers.com/documents/download/2025/12/5/Gm9_Notes_MARQ_120625.pdf#page=12)
  list 16,838. The mesh has 17,678 positions across 89 groups including
  courtside, 1,516 in selected banks. Keep league attendance independent.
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
  Campus board and shared overhead structure remain approximations.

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
