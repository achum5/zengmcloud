# Queens at Madison Square Garden, 2026–27

Playable shared venue. Still-photo checks below. Video verification remains open.

[St. John's ticket release](https://redstormsports.com/news/2026/11/5/mens-basketball-big-east-single-game-tickets-on-sale-now)
identifies all ten Big East home games. [MSG's DePaul listing](https://msg.com/events-tickets/st-johns-red-storm-mens-basketball-depaul-blue-demons-mens-basketball-madison-square-garden-december-2026/3B006530DFD9A7FE)
is for Dec 19. Use the opponent list below when recording home games.
Custom buildings and neutral sites win. No inference for
older snapshots without a venue flag. The official
[schedule](https://redstormsports.com/sports/mens-basketball/schedule/2026-27)
puts Iona (Nov 8) and Syracuse (Nov 15) at MSG. Match these by built-in
school ID and abbreviation. Leave Arizona to the Hall of Fame Series event.
The league home opponents in schedule order are DePaul (CHI),
Georgetown (WAS), Providence (PRV), Seton Hall (SOR), Connecticut (STO),
Creighton (OMA), Xavier (QCY), Marquette (MIL), Villanova (MLN) and
Butler (IND). Match those schools even after conference changes. Only
custom opponents use conference membership as a proxy. This cannot
distinguish repeat visits by the same team. Ignore the default Carnesecca
Arena name for Garden dates so the board and lighting follow the bowl.
An explicit game venue still takes precedence for displayed metadata.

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

## Center court

The [Nov 15 Syracuse game](https://redstormsports.com/sports/mens-basketball/schedule/2026-27)
has a useful low end-on view in Getty Images, Syracuse v St. John's,
Quinn Ellis dribbling against Ryan Moesch. The floor shows white keylines
around red letters on a dark field. The shorts show the interlock.
The [Feb 6 2026 front view](https://aviewfrommyseat.com/medium/manny2143-20260206193026-35.jpg)
is from the prior season. Use it only for the estimated silhouette and
relative scale. The dark oval projects to about 245 pixels across in the
600-pixel image. The model uses a 23 ft disk under a 25 ft lettering frame,
both visual estimates. This is a hand redraw, not a measured stencil.
Only the real display name receives the fallback mark. Queens, custom
courts and supplied logos keep their identities. No verified same-season
overhead or readable complete banner sequence. The DePaul highlight
player remained unavailable. Do not infer current sponsors from February.

## Home basket signage

[St. John's sponsor announcement](https://redstormsports.com/news/2025/2/22/general-sullivan-papain-joins-st-johns-red-storm-as-official-sponsor)
confirms the spelling. The Getty Images Nov 15 2026 Syracuse v St. John's
frame of Quinn Ellis facing Ryan Moesch shows the white flame and Sullivan
Papain on the red support at left. The lettering and flame are approximations.
The small line below is indistinct and omitted. The default paired baskets
share one front texture, so the other end repeats this panel without independent
confirmation. Keep the arm and any explicitly configured sponsor separate.
The overhead banner order remains unresolved. The DePaul highlights again
failed to load, and earlier season views cannot establish 2026–27 assignments.

## Rafter and lower screen verification

Two enlarged baseline frames from Getty Images, Syracuse v St. John's,
November 15 2026 (Ryan Moesch layup and Amarri Monroe dunk), resolve
the two outer groups. Viewed from the baseline with the benches to the
right, nine white Knicks cloths are on the left and six red interlocks
on the right. Compare [Knicks retired numbers](https://www.nba.com/team/1610612752)
including the two 15s and coach 613. Do not treat house numbers as
school retirements. The Garden mounts are independent of saved honors.
The small captions below the interlocks
are not readable and have been left out. The groups use the production
Blender rect cloth (6 × 9 ft) and fan banner height (73.5 ft). The 110 ft
radius and 7 ft pitch are estimates within the 104–115 ft roof annulus.
The image does not survey placement or establish a matching opposite bank.

The blue lower nameplate reads Madison Square Garden above the venue
slogan. The November 15 Moesch photo shows simultaneous flank pictures.
The shared Blender drum (scoreboard.py build_drum) has four repeated
runs of one 1242 × 79 lower atlas region. Its lower skirt rises from
33.2 to 35.6 ft, with 4.385 ft active slant in the shipped asset.
For Garden college games the GPU now samples the 569 × 312 mainLong
picture on the sideline-facing panels and keeps the end signs fixed.
This mirrors the game's changing main display, including ads. It cannot
show a separate live camera stream. Corner seams follow the original
mesh normals. The exact rotation schedule remains unknown.
Retain the existing 15.7 × 28 ft main screens and
6 × 29 ft upper band (scoreboard.py). The court-side angle also shows
the pad sponsor across the floor. These stills do not verify every ad
rotation or the text on each cloth. The DePaul video remained inaccessible.

## Home board identity

The [Nov 15 Syracuse box score](https://redstormsports.com/documents/download/2026/11/22/6Oregon.pdf#page=38)
uses SYR and SJU. Use SJU on the board only for the 2026–27 St. John's
display name here. Keep QNS for the league and the fictional Queens team.
Reuse the cloth interlock when no crest was supplied. This is a graphic
fallback. The sheet verifies the code, not the house video typography.
The [ACC highlight listing](https://www.youtube.com/watch?v=cRlS8bdDe6c)
could not be played here. Do not use it as evidence of screen timing.

## Knicks end, 2026–27

The [court-facing row](https://www.flickr.com/photo.gne?id=54908018179)
shows surnames above the retired numbers and KNICKS below, then the blue
championship banners. Read from Frazier toward Holzman. Compare the
[reverse close-up](https://www.si.com/nba/new-york-knicks-championship-wins-nba-finals-history-01jtrdp4m5e2)
for the first two world titles and [NBA opening night video listing](https://www.nba.com/watch/video/knicks-watch-the-banner-raise-to-the-rafters)
and Getty Philadelphia at New York, October 20 2026, for the third.
Use November 15 Syracuse for the college configuration. The historic
photo alone cannot establish the 2026 layout. Grouping the third title
beside the first two is an estimate. Leave one interval open after
1971–72 for the flag seen in the row photo. The end of the row is documented below. Exact modern order,
flag dimensions and small college captions remain unverified.
The orange ball and type simplify the different era marks.

Reuse the baked cloth and existing radius, with 33 positions at 7 ft
pitch (224 ft along the arc between outer centers). These are model
dimensions. No change to the shared Knicks bowl or lightmap.

## Opposite baseline, Rangers end

The [St. John's anthem photo](https://dxbhsrqyrr690.cloudfront.net/sidearm.nextgen.sites/redstormsports.com/images/2026/3/1/0Y9A5691.JPG)
shows the opposite run above the suites, with the retired sweaters at
viewer left followed by blue championship cloths. This March 1 2026
image is from the prior season. Use only for the permanent house display.
Compare [Rangers history](https://www.nhl.com/rangers/team/history/),
[Messier ceremony retrospective](https://www.nhl.com/rangers/news/a-celebration-of-the-captain)
and the [NHL awards guide, p. 51](https://media.nhl.com/site/asset/public/ext/2023-24/2024AwardsGuide.pdf#page=51).
The Ottawa at New York Getty retired jersey photograph resolves the
red numerals with blue shadows, doubled 9 and 11, and striped hems.
Keep 11 sweaters and 18 team honors including four Stanley Cups.
The November Syracuse angle verifies the other end only. Exact 2026–27
spacing, changes since March, neighboring concert signs, and rotation
of the display for individual games remain unverified. The shield is
simplified. The 29 mounts span 196 model feet at the same 110 ft radius
and 73.5 ft pole elevation as the opposite bank. Reuse the Blender cloth
and the shipped New York bowl. These are model fits, not survey values.

## End of the Knicks row

[December 17 2025 reporting](https://sports.yahoo.com/articles/sources-knicks-not-raise-2025-163005510.html)
identifies the 1998–99 Eastern Conference and 2012–13 Atlantic Division
banners in sequence. It also rules out adding a 2025 Cup banner.
Compare Getty Images, Syracuse v St. John's, November 15 2026, Amarri
Monroe dunk. At a reference width of 1300 pixels, the last discernible
blue panel centers project near x=775, 805 and 835, with the first
red interlock near x=955 (approximate, glare on the boundary).
Use four pitches from the last modeled title to the first interlock
as a projected fit. The intervening space is unresolved. This is
a screen-space comparison, not a measurement of suspension points.
The photo verifies the color groups, not the fine print. Neither the
Syracuse nor DePaul video player returned inspectable footage on retry.

## Event roof light, 2026–27

In the November 15 Syracuse baseline photo above (Monroe dunk), at
500 px image width successive red spots on the left fall near (40,19),
(65,35), (87,51) and (110,66), with matching spots on the right.
They illuminate the wood between dark ribs, inside a dotted white ring.
Model this as additive spill on the existing FAN woodLight surface.
The 48 divisions and 104 ft joint are from the New York Blender model.
In the 750 px wide November 15 Getty view of the Moesch layup,
the five white points in the upper right bay are near x=675, 682,
690, 698 and 706 px. The Monroe photo shows the same pattern at
the next rib. The red spots touch the inner row of dark battens,
with a long unlit panel between them and the dotted ring. This rules
out placing red immediately beside white as in the earlier model.

Use a red peak at 80 ft just beyond the 75 ft joint and place the
white row at 105 ft beside the 104 ft joint. The modeled pitch there
is 2π × 105 / (48 × 5) ≈ 2.75 ft. These are model coordinates,
not survey measurements. Full circumference repetition, attenuation
of the wood under game lighting, beam width and brightness are estimates.
Filter the white points by projected pixel footprint so distant views
retain the ring. The actual floodlight boxes remain at 115–130 ft in
the shared Blender bake. Only the 2027 St. John's home configuration
enables the light treatment. Neither linked video returned playable
frames on retry. Lighting transitions, small signage and exact mounts
remain unverified.
