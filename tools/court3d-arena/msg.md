# Queens at Madison Square Garden, 2026–27

Playable shared venue, visual verification open. Resume here before a new build.

[St. John's ticket release](https://redstormsports.com/news/2026/11/5/mens-basketball-big-east-single-game-tickets-on-sale-now)
identifies all ten Big East home games. [MSG's DePaul listing](https://msg.com/events-tickets/st-johns-red-storm-mens-basketball-depaul-blue-demons-mens-basketball-madison-square-garden-december-2026/3B006530DFD9A7FE)
is for Dec 19. Use same-conference opponents as a proxy when recording
a home game. Custom buildings and neutral sites win. No inference for
older snapshots without a venue flag. The official
[schedule](https://redstormsports.com/sports/mens-basketball/schedule/2026-27)
puts Iona (Nov 8) and Syracuse (Nov 15) at MSG. Match these by built-in
school ID and abbreviation. Leave Arizona to the Hall of Fame Series event.
Conference realignment can affect reconstructed games.

[Student tickets](https://redstormsports.com/sports/2026/5/18/studenttix-info)
specify GA 1–3, excluding any game-specific overflow. Use the game's
seatSections and seatRows for newyork. In msg.test.ts the shipped v3 has
590 of 14,581 crowd anchors in those sections and a local bowl.py bake
(ARENA=newyork LM=1024 LM_SAMPLES=4 BAKE_SAMPLES=4) has 570 of 14,574.
These are renderer counts, not ticket capacity. Test either via MSG_BOWL.
Keep the published mesh and lightmap together. The arenas.py NEW_YORK
photo fit puts lower/upper tread depth at 2.6/2.5 ft and rise at
1.124/1.333 ft. The oval, bridges, suites, portals, radial ceiling,
house lighting, drum and left bench follow that shared basketball model.

Checked broadcast, baseline and court-level wide in the live GPU renderer
with a synthetic possession and St. John's display name. No full season
simulation. [Game gallery](https://redstormsports.com/galleries/mens-basketball/mbb-vs-depaul/4401)
and [highlights](https://www.youtube.com/watch?v=ehaARX_cVoQ) did not yield
inspectable game frames here. Older photos show differing center marks.
Verify the event floor, bench orientation, portal coverage, signage, banners
and light cues against dated multi-angle footage before matching them.
Retain the configured school court and in-game branding pending that check.

Getty Images, Syracuse v St. John's, November 15 2026, Ryan Moesch layup
against Ruben Prey and Amarri Monroe dunk, low baseline views show dark
blue paint and red accents on the radial ceiling. Use the existing
New York trim blue as an approximation for the lane on the default
court. Custom floor paint still wins. The Gavin Doty dribbling view
shows only part of the center mark. No complete overhead view verified.
