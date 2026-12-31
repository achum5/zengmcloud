# Marquette men at Fiserv Forum, 2025–26

The [venue listing](https://www.fiservforum.com/events/detail/marquette-mens-basketball-5)
and [Butler game](https://gomarquette.com/news/2026/2/7/mens-basketball-mubb-vs-butler)
anchor the season. The [ticket guide, page 4](https://gomarquette.com/documents/download/2025/6/19/PRINT_2025-26_Season_Ticket_Member_and_Donor_Guide.pdf#page=4)
assigns all rows of 101, 110–113 and 121–122 to students.
[Section 118](https://www.rateyourseats.com/fiserv-forum/seating/sections/118)
identifies the home bench side. To regenerate fiservStudents.ts, collect the
indices in those sections from the production seat map as in fiserv.test.ts,
sort numerically and combine consecutive indices into half-open ranges.
The 1,946 of 13,152 positions represent game crowd anchors, not ticket counts.

The February 2026 Butler preview photo shows the striped ends, center mark,
lane branding and overhead structure. For scale the [empty floor photo](https://gomarquette.com/news/2023/10/18/mens-basketball-mubb-hosts-open-practice-wednesday-night)
is older. On the 1650 px image the approximate court corners clockwise from
upper left are (378,327), (1264,327), (1405,576), (230,576).
Relative to 94 by 50 ft, the MU bounds (688,385) to (952,491) suggest
roughly 24 by 21 ft. Allow about 10 ft for the venue mark and 5 ft for AL.
These are perspective estimates assuming continuity, not surveyed dimensions.
Lettering and marks are stylized and the engine apron compresses the borders.
[Highlights](https://www.youtube.com/watch?v=Ehwy8_DQZMk) failed playback.
Exact banner inventory, ads and season-specific fixture changes remain unverified.

Use the shared Milwaukee v2 bowl and flare v1 board. Model parameters in
arenas.py and scoreboard.py include 22.5 degree corner facets, 122 ft roof,
94 ft catwalk and four 28.4 by 24.6 ft faces spanning 41.6–66.2 ft.
The isolated Blender check (4 samples, 1024 bowl and 512 board lightmaps)
produced 58,609 bowl and 2,284 board triangles. Current bowl.py emitted
13,054 anchors, 98 fewer than shipped. Investigate before replacing the shared
pro asset. Broadcast, baseline and wide checks used the shipped assets in
the game renderer with a simulated Marquette–Iowa fixture. The built-in
Milwaukee identity retains its own lettering. Custom team art takes priority.

## Rechecking a Blender export

Run the same fiserv.test.ts with the bowl read pointed at the candidate
binary in a temporary test copy. Keep the production board. Check equality
against the seven section IDs before accepting any new ranges. Fingerprint
the entire signed seat array in storage order, including facing, using the
rolling checksum in fiservStudents.ts.

The current 13,054-seat export has 1,862 student anchors. Replaying the
shipped index list there selects 661 wrong seats and misses 577. Comparing
packed XYZ sets, 1,388 shipped positions disappear and 1,290 appear, so
truncating the list cannot work. Both layouts pass the same section and
camera checks. Unknown layouts retain regular crowd assignments. The cause
of the geometry drift remains open. Keep the shared production asset.
