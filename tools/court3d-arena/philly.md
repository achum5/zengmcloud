# Villanova at Xfinity Mobile Arena, 2026–27

The [school schedule](https://villanova.com/sports/mens-basketball/schedule/2026-27)
places Michigan (Nov 21), Wisconsin (Dec 12), St. John's (Feb 6) and
Connecticut (Feb 14) here. Snapshot the home matchup for replays. Skip
the separate Big Five Classic against Saint Joseph's, explicit sites
and custom buildings. Opponent identity cannot resolve repeat visits.
The [venue](https://www.xfinitymobilearena.com/) listed Michigan on Nov 21.
The [promotions release](https://villanova.com/news/2026/11/5/villanova-announces-mens-basketball-promotions-and-gameday-enhancements-for-2026-27-season.aspx)
specifies a whiteout for that game. Participation uses the existing
crowd distribution, not measured attendance.

## Geometry and checks

Reuse the Philadelphia v2 Blender bake and bow board. See arenas.py,
PHILADELPHIA and bowl.py. The repository's Dec 23 seat-view fit uses
a 200 × 85 ft rink envelope, 28 sideline rows, two end club rows and
15 upper rows. Its reported horizontal agreement is about 2 ft in 100.
The seating model places 107 and 119 at opposite ends. Check 101, 107
and 201 against seatSections.ts and seatRows.ts with philly.test.ts.
The home bench inherits the left side of the basketball configuration.

## Visual evidence and limits

Getty Michigan v Villanova, Nov 21, floor-level view toward the basket
shows pale wood, dark markings and blue support padding. Getty Wisconsin
v Villanova, Dec 12, upward end view shows the curved screen, V graphics,
red banners and ribbon tiers. The drawn V is an approximation of the
school mark. Its 22 × 19 ft center placement is provisional. Preserve
uploaded courts. The [FOX highlights](https://www.youtube.com/watch?v=deGCGEDRzMI)
listing was available but playback was blocked. Verify center dimensions,
bench orientation, exact student allocation, house banner order, board
content and event sponsors before final visual signoff. No dedicated
student section is assumed. The broadcast, baseline and wide checks use
a staged possession in the production renderer.

## Curved scoreboard

The low baseline Getty Images Wisconsin v Villanova photograph (Dec 12,
2026, white No. 4 at the rim) shows white outlined V graphics on navy
below the stats. Reuse the court artwork on team identification slides
when no custom crest is supplied. This preserves the live clock and the
existing sponsor rotation. Exact stats layout and placement of each mark
during the broadcast are unresolved. In scoreboard.py the BOW model
spans 56 ft, with a 9.6 ft inward curve and screens from 42 to 70.5 ft
above the court. These are inherited Blender dimensions.

## House banners

The upward Wisconsin game photo above shows white 76ers cloth at the
near edge and red lettering panels behind the board. The earlier
[section 207 view](https://aviewfrommyseat.com/venue/Xfinity%2BMobile%2BArena/207/)
shows the player number sequence. The [angled rafters photo](https://boards.sportslogos.net/topic/58350-arena-rafters-banners/page/58/)
shows blue NBA championships between red conference groups. Use those
older photos only for details unresolved in December's view. Cross-check
the ten player numbers with the [NBA list](https://www.nba.com/team/1610612755/philadelphia-76ers)
and titles with [team history](https://www.nba.com/sixers/history/76ers-team-history).
The unnumbered broadcaster tribute and other tenants are omitted.
The current order across the full width is uncertain. The lettering
and 76 emblem are approximations for the cloth atlas.

Use the two existing 108 ft runs at Blender x = −75 and −14 ft,
both 103.5 ft up. The renderer spaces the cloth using the production
rectangular mesh width. Keep each number flagged for the inner run.
Append game honors separately and skip house artwork for custom styles,
neutral sites and campus dates. No change to the shared NBA bake.

## March 2026 neutral configuration

UConn lists Xfinity Mobile Arena for both [Furman, March 20](https://uconnhuskies.com/game-center/25472)
and [UCLA, March 22](https://uconnhuskies.com/game-center/25474).
The [local tournament coverage](https://www.youtube.com/watch?v=ZkfiFqiqP1w)
identifies the building too. Video frames and tournament-specific seat
closures remain unverified. Use the existing v2 shell and bow board above
only on the 2026 first-weekend entry. Preserve the city-only naming rule,
the supplied site overrides and the shared rotation pool. The 20,500
figure is the game's site estimate. It does not measure sellable seats.
Keep the neutral renderer's split crowd, tournament hardwood and house
banner suppression. Neither the floor graphics nor sponsor inventory
are an exact March reconstruction. Camera checks use a staged matchup.
