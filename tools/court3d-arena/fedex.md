# Memphis men, FedExForum, 2025–26

[Memphis Athletics](https://gotigersgo.com/facilities/fedexforum/6) describes
the 2017 board and its two underside screens. Its court history ends in 2022.
Use the [2025 redesign report](https://sports.yahoo.com/article/memphis-basketball-shows-off-redesigned-183643955.html)
for the removal of claw marks, updated baseline words and blue venue type.
[Season ticket announcement](https://gotigersgo.com/news/2025/4/1/mens-basketball-memphis-athletics-announces-season-tickets-for-2025-26)
and [December game notes](https://gotigersgo.com/documents/download/2025/12/19/11_Mississippi_State.pdf)
identify the season. The baseline and overhead photos used for context predate
the redesign. Same-season multi-angle video and the exact graphics remain
unverified. Type, placement and colors approximate the floor. The fixture
uses the game's MEM.svg and the Tigers name. Built-in Bluesmen keep their
name, imported teams keep their art. No historical banner or ad set is claimed.

[Seating chart](https://www.tickpick.com/venues/fedex-forum%2C/seating-chart/)
places students at the west end around 101. Use 101, 102, 117 and 118 as
a lower-end approximation from student accounts, not a verified 2025–26
allocation. Upper limits unknown. Section 104 is on the right of the table
from broadcast. The game uses its existing right home bench assignment.
The model in arenas.py uses 235 seat views, twelve flats, 15.2 ft side and
25.05 ft end setbacks, 2.777 ft low row pitch and 58.67 ft upper start.
scoreboard.py cushion models a 156 ft perimeter, 16.5 ft high display,
underboards and 20 by 37.5 ft corner displays.

Keep the shared production bowl (17,105 crowd anchors). The Blender check
with ARENA=memphis, LM=1024, BAKE_SAMPLES=4 and LM_SAMPLES=4 produced
113,159 vertices, 74,966 triangles and 16,973 anchors. Set FEDEX_BOWL to
the candidate bin path when running fedex.test.ts. Both masks use the sorted
unique union of section row indices (704 anchors for 1,094 references),
encoded in half-open runs and checked against packed seat order. Treat
neither count as ticket capacity. Unknown layouts retain the standard crowd.
