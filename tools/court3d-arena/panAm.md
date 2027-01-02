# Pan American Center, Las Cruces, 2025–26

Resume here for visual verification. The built-in Las Cruces and New Mexico State
aliases share LCR. Preserve custom courts and the game's existing center mark
loader. Without a logo pack, the real school now uses a simplified NM STATE text fallback. The fictional alias keeps LCR.

* [July ticket photo](https://nmstatesports.com/news/2025/7/15/mens-basketball-2025-26-season-tickets-now-on-sale.aspx)
  and [October oblique](https://nmstatesports.com/news/2025/10/3/mens-basketball-nm-state-announces-nonconference-schedule.aspx)
  show the pale wood inside both arcs, crimson border, white baseline lettering,
  divided sideline bank and open corners. Tint opacity is a visual estimate.
* [2025 seating map, p. 7](https://s3.us-east-2.amazonaws.com/sidearm.nextgen.sites/nmsu.sidearmsports.com/documents/2025/8/27/nmsu_ia_aac_brochure_7-25_chet.pdf#page=7)
  places 102 north, 109 west, 116 south and 123 east. Donation colors do
  not identify student assignments. Keep existing section anchors and left bench.
* [University history](https://nmstatesports.com/sports/2015/7/30/GEN_2014010158.aspx)
  lists 12,482, used for the capture. The [later page](https://nmstatesports.com/facilities/pan-american-center/10)
  lists 12,572. White Sands naming was announced November 13, 2026, after this season.

Blender 4.3.2 confirmed school-LCR equals college4 except seat #7a1a2a.
Reuse bowl.py output v5 and campusMid v2 with their light maps. No duplicate bowl bake.
The arenas.py photo solve estimates fixed rows at 2.75 ft run and 1.07 ft rise,
rear at 75 ft offset and 24 ft elevation, upper rail about 31 ft. Parsed roof
anchor 71 ft is a model value. Eight retractable rows, octagonal fixed bowl,
end suites, concrete and roof steel are inherited from the Pan Am model.

Captured five angles through the game WebGL renderer with a synthetic matchup.
The generated head and worker scripts were missing. Verify the real center
art pack, banner faces, end signage, bench orientation, student blocks and
individual row counts against dated footage before claiming visual parity.
[UTEP highlights](https://www.youtube.com/watch?v=etJ1a72i8MM) are a lead only.

## Ticket rows and remaining checks

The [university basketball manifest](https://arenanetwork.net/wp-content/uploads/2013/08/LasCruces-PanAmericanCenter-SeatingManifestBBallFloor.pdf)
is an older plan (2007 drawing, 12,564 places). Its numbering agrees with
the 2025 plan at the four cardinal sections. Treat row ranges as historical
estimates. Facing the court, seat 1 is on the left. For 102 and 116 the
drawing shows 112 front seats and 196 fixed, or 8 and 14 rows of 14.
For 109 the divided front has 80 seats, followed by 196. For 123 it has
64 followed by 208. Corner 104 starts at 9 and the infill reaches 29.
The picker maps those labels onto existing geometry for the shared college4
template. It does not add physical seats or change capacity. Unclear sections
retain automatic numbering. The 2025 chart omits the south pullouts, so
the older south configuration is particularly uncertain.

The ticket photo supports the NM STATE lettering. Full logo art still
requires a supplied team image. Neither chart establishes the current
student allocation. Video search located the February 21, 2026 highlights
but did not expose playable frames to verify banners or courtside placement.

## South bank and tournament cloths

[The university's 2016 seating change](https://nmstatesports.com/news/2016/9/2/aggies-look-to-enhance-atmosphere.aspx)
kept most of the south end for students, dropped 102, sold 119 separately
and extended into rows 1–8 of 110 and 111. The 2025 chart above groups
114–118 together in blue and prices 110/111 separately. Use only that
south bank as an estimate. Color alone cannot establish student eligibility.
[Stadium Journey's 2026 visit](https://www.stadiumjourney.com/stadiums/pan-american-center-s805)
confirms the Panamaniacs, NCAA rafters, retired numbers and central video
board, without enumerating seats or mounts.

[Sideline overview](https://abcnews.com/US/basketball-players-sue-new-mexico-state-university-former/story?id=99048743)
shows ten legible tournament panels from 1952 through 1987. Read the
physical display, including the change to white at 1987, independently
of record-book adjustments. [December 2024 reverse angle](https://nmstatesports.com/news/2024/12/18/mens-basketball-nm-state-set-to-host-northern-new-mexico.aspx)
also shows the early red panels. The ten are a subset. No assumption
about the sequence of remaining cloths or retired numbers. The shared
Blender tall cloth is 6 by 12 ft. The 53 ft pole height under the 54.5 ft
catwalk and 9/17 ft alternating centers are visual estimates. Reuse the
shipped banners.bin mesh and cables, with team-specific canvas lettering.
The [November 15, 2025 game](https://nmstatesports.com/news/2025/11/15/mens-basketball-aggies-silence-lobos-in-rivalry-win.aspx)
and [video report](https://www.youtube.com/watch?v=VziQY-n1Zfs) identify
a further comparison game. Playback was unavailable. Check exact banner
order and the south boundary against wide video before final signoff.

## Court registration

The July 15, 2025 ticket image above is 1416 × 797. In a 1000 px wide
copy cropped to 355 px high with its bottom 45 px above the original
bottom, the four approximate painted corners clockwise from upper left
are (211,78), (783,78), (880,194), (112,198). A perspective transform to
940 × 500 gives ten pixels per foot. In that plane the center art spans
roughly x=357–568, y=170–327. Round to a centered 22 × 16 ft image box
allowing about a foot of registration error. Supplied team logos take
precedence. Without one the black and white text represents just the
lower wordmark, centered for legibility. No mascot image is bundled.

CUSA occupies most of the lane width near x=16.8 ft. Both keys retain
the darker floor grain inside the light stain. The near White Sands mark
is about 12 ft across at (61,44), with the opposite mark rotated 180°.
Sponsor and conference typography and stain strength are approximations.
This is the ticket-photo configuration. The February 21 video listing
still supplied no playable frames to confirm any game-specific replacements.
No new evidence changes the south bank estimate or banner inventory.

## Center display, version 2

[NM State's installation announcement](https://nmstatesports.com/news/2021/9/2/general-nm-state-unveils-new-daktronics-video-board-inside-pan-american-center.aspx)
specifies four 18 × 11.5 ft displays. Both LED rings are 3 ft 3⅜ in
high. The upper width is 21 ft 10½ in and the lower width is 19 ft
8 5/16 in. Treat each width as the outside span, not the perimeter.
Use the 2021 installation for 2025–26 based on the continuing center
display in the venue review. No independent survey confirms the casing.
The former lower shell narrowed to 14.9 ft at its foot. Use constant
width at both edges now. The corner cuts, 31 ft suspension height,
speaker mounts and game-driven graphics remain approximations.

The shared college4 board uses this bake wherever campusMid is selected.
Rebuild from the repository root with
`STYLE=campusMid LM=512 EXPORT=public/img/arena/board-campusMid.bin blender -b --factory-startup -P tools/court3d-arena/scoreboard.py`.

## Retired numbers and capture setup

[NM State's media guide, Ring of Honor](https://s3.us-east-2.amazonaws.com/sidearm.nextgen.sites/nmsu.sidearmsports.com/documents/2022/11/30/2022-23_MBB_Media_Guide.pdf#page=48)
identifies two classes including Lacey and Price, then Collins and
Williamson. Cross-check the [number list](https://en.wikipedia.org/wiki/New_Mexico_State_Aggies_men%27s_basketball#Ring_of_Honor)
against the 2026 venue review above, which confirms retired numbers
overhead but does not identify their order. Only the four player numbers
are represented. No numbered panels for coaches Henson or Hines.
The reverse rail, paired positions, type and colors are approximations.
Reuse the baked 6 × 12 ft cloth at the same height as the NCAA row.
The February UTEP video remained inaccessible. Check mounting locations,
other honors and south student boundaries against dated wide footage.

For the isolated WebGL matchup, bundle src/heads/index.ts and
src/worker/index.ts with the same basketball production defines as
the renderer and serve the versioned ES modules under /gen/.
These are local test outputs. A full league UI run is a separate check.

## College game verification

Use a college gid (season × 100000 + game number). Earlier renderer probes
used 123, which selects pro director rules even on a college floor.
The 2026 simulation check uses seed 11, college rules, college options,
ordered synthetic rosters and gid 202600011. Check for gameOver and
a 20-minute second half with a 30-second shot clock. Stage the first
part with the learned director and verify reserved assistant seats.
The isolated camera fixture uses the opening 420 events of this simulation
with New Mexico State home metadata, ten visible players and the existing
college4 and campusMid assets. This checks gameplay independently of
league creation and does not verify historical player likenesses.
Both video links above still failed to expose frames for rail and
student-section verification. Retain the documented estimates.
