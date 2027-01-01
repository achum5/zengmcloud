# Georgetown men at Capital One Arena, 2026–27

[School schedule](https://guhoyas.com/news/2026/9/14/mens-basketball-georgetown-athletics-announces-2026-27-big-east-mens-basketball-schedule.aspx),
[venue listing](https://www.capitalonearena.com/events/detail/georgetown-vs-seton-hall)
and [December 19 game](https://guhoyas.com/news/2026/12/19/mens-basketball-hoyas-drop-close-69-66-decision-to-seton-hall.aspx).
Map the built-in Washington school (WAS, sid 72) and its Georgetown rename
for season 2027. Keep the Potomacs identity for the unedited school. Named
floor graphics require the rename. Team images supersede the drawn G.

[Section 105](https://www.rateyourseats.com/capital-one-arena/seating/sections/105),
[106](https://www.rateyourseats.com/capital-one-arena/seating/sections/106),
[116](https://www.rateyourseats.com/capital-one-arena/seating/sections/116) and
[117](https://www.rateyourseats.com/capital-one-arena/seating/sections/117)
identify student banks. Treat these as lower-level proxies only. Upper
overflow, individual rows and allocation changes were not established.
[121](https://www.rateyourseats.com/capital-one-arena/seating/sections/121)
supports the left bench. The engine keeps both benches on its far sideline.

[January 2025 overhead](https://guhoyas.com/news/2025/1/11/mens-basketball-hoyas-fall-to-no-9-10-uconn.aspx)
shows the outlined G and stepped dedication. In the 256 px crop the G spans
about 109 px and the dedication 126 px. Use the ratio as a visual guide only.
[January 2026 sideline](https://aviewfrommyseat.com/medium/PMGingrich-20260111001135.jpg)
shows dark lanes and the tiered display. Continuity is assumed. The
[conference video](https://www.youtube.com/watch?v=lA8KRNr2DfQ) and
[finish](https://www.youtube.com/watch?v=8d8M_ykzBJc) could not be played.
Typography, floor colors, mark scale and apron are estimates. Secondary art,
kente detail, ads and banner inventory remain unverified.

Reuse the Washington production assets. arenas.py uses December 2026 seat
views, 15 degree turns, 19 lower rows, corner passages, black seating and
Lexus Vaults. The upper rake starts at 61.33 ft with 2.75 ft run and 2 ft
rise. scoreboard.py fits the 2019 tiers assembly to seven views.
The isolated ARENA=washington check with LM=1024 and four samples produced
123,877 vertices, 86,499 triangles and 18,469 crowd positions versus 18,808
shipped. Keep the shared asset. For each layout sort unique student indices
from houseSections into half-open runs. Production maps 1,025 distinct
positions and the rebuild 993. Ticket references can share crowd anchors.
Run capital.test.ts with CAPITAL_BOWL pointing to the candidate bin to
check the second layout. Unknown seat orders get regular spectators.

## 2025–26 East Regional

[Capital One Arena](https://www.capitalonearena.com/events/detail/2026-ncaa-mens-basketball-tournament-east-regional)
lists the March 27 and 29 regional. [UConn's Duke game](https://uconnhuskies.com/gameday/men-s-basketball-vs-duke/mbball/254/)
corroborates the Sunday session. Scope the building to this built-in
regional only. Keep the rotating Washington entry and School Info sites
independent. Reuse the Washington Blender shell and tiers board described
above, with neutral crowd and floor rules instead of Georgetown students,
colors and honors. The pool's 20,300 is a simulation input, not a March
seat count. The [finish video](https://www.youtube.com/watch?v=vHOJ4Gsk7oE)
returned a player page without frames. Tournament-specific seat kills,
sponsor boards and floor graphics remain unverified. The camera harness
stages a possession, without recreating either game's lineups.
