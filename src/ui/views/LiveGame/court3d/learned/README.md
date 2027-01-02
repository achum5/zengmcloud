# The learned possession engine

A shot's half-court possession played by nets fitted to NBA player tracking
(SportVU, 2015-16: 631 games, 76,645 half-court possessions ending in a shot),
in place of the director's script. Global Settings, "3D Plays": "From NBA
tracking". Nothing in it is set by hand: every number in `engine.bin` was
fitted, and no tracking data ships, only the fitted weights.

Four nets (`nets.ts`):

- **The mover.** Every man picks his next 0.4 s from 1024 real moves (in his own
  frame, x the way he is going), from what he sees: himself, the other nine,
  the ball, the floor's lines, the shot clock. The offense also knows the
  game's word - who shoots, from where, when, off whose pass - and where the
  five will be at the next catch (a hint, not an order). The offense decides
  every 0.4 s, the defense every 0.2 s (a real defender's reaction), each on
  his own beat.
- **The planner.** At each catch: who catches it next, when and where - or
  nobody, he keeps it and shoots.
- **The formation.** Where the other offensive men will be at that next catch,
  laid one at a time on a 2 ft grid of the half court.
- **The screen plan.** At each catch, and just after each ball screen: the
  next ball screen set for the man with it before the ball moves on - which
  mate sets it and when - or none. The screener and the man it is for are told
  (who, how long till it, where the man to be screened is now), the rest see
  only that one is coming.

**The action planner** (`a.*` in `engine.bin`, `actionsApply` in `nets.ts`,
`planAction` in `engine.ts`; where the blob has it, in place of the screen
plan). At each catch, and just after each action starts, before the ball
moves on: what the offense runs next - a ball screen, a handoff, a screen
off the ball, a cut, a drive, a post-up, an isolation, or nothing - who is
in it, when it starts, the defense's coverage of a ball screen or handoff
(switch, trap, show, drop, level), and where each man in it (the two on
offense and the defender nearest each) is 1.5 s after it starts. It sees
what the ball plan sees (the sim's word included), the screen plan's extras,
what has been run so far, and each pair of mates' geometry. Fitted on every
half-court trip of the 631 games, labelled by geometry alone
(/mnt/project-files/possession-structure/actions). In the game a screen in
it is set the screen plan's way, at the pace getting there asks; every man
in it is set off, as it starts, to his place at the pace it asks, kept to it
as a catch spot is (`gsig`).

**What came before, and each team's system** (`a.c1.ws`, `a.m1.ws`,
`settings.sets`; `systems.ts`). The action planner also sees the action
before the last and how long since the last began, and each mate's part in
both (main man or partner): a set's actions follow on from one another, the
same men in them. Only these rows were fitted, on the same trips, the planner
before them left as it was (a planner without them runs as before). On top,
each team runs one of the 30 NBA teams' systems of 2015-16: how much more or
less than the league it runs each kind of action, and plays each ball-screen
coverage, fitted so that over everybody's states pooled the planner runs that
team's own mix. Tools and fits: `/mnt/project-files/threads/team-systems`.

**A team's own way in the rest of it** (rows `.wt`, `sets.f`, `sets.p`,
`sets.m`; `systems.ts`). The formation, the ball plan and the mover see a few
numbers of the offense's beside the rest, every other weight as it was: where
its five stand, who the ball goes to next, when and where, and how they move.
The formation's and the ball plan's are fitted as the tilts were, so that over
everybody's states pooled a team's five are laid, and its ball goes, as its own
did (`team_tot.py`; against the half of the games left out, corr 0.8 to 0.9).
Fitted to each state as it is they carry a tenth of that: an NBA team's men are
on their way to its spots already as they cross half court, and ours start
where any team's do. `SYS_LEAN` is how strongly each of it pulls, such that
what is played differs from team to team as much as the NBA's. The same 221
half-court plays with each of the 30 systems, how much they differ of how much
the 30 teams do (without all this): ball screens 84% (49), screens off the ball
106 (53), handoffs 86 (5), post-ups 86 (24), passes 95 (4); from the same
starting spots, how far out the five stand 91 (3), how wide 61 (3), men on the
wings 113 (8), in the corners 53 (9). What is left: as the half court begins
ours all stand alike (the director's way up the floor knows no team), so the
first 2 s differ less; drives 48 (21), as who drives is the game's. Tools and
fits: `/mnt/project-files/threads/team-offense`.

**A handoff called is the next pass** (`handoff.ts`; `byHand`, `notHands`,
`handWhere` in `engine.ts`). The action planner said when the man with it hands
it to the man the ball plan has it go to next, but where that man caught it was
drawn before, knowing nothing of it: 41 in 100 called were ever hand to hand,
and as many came about uncalled. Now, one called, the catch and where the
passer is then are where an NBA handoff had them (631 games, by how far apart
the two were and how long before), and the man coming for it goes to where the
passer will be; none called, he catches it past an arm's length. (The shooter's
never so far off his spot that he can't get to it in the time left.) Called
ones handed over 42 -> 66 in 100, uncalled ones 19 -> 12 per 100 plays.
`handoffs` 0 is without.

**The man coming for it comes as NBA men do** (`handUse.ts`; `handAsk`,
`handWait` in `engine.ts`). Which passes are one goes by how soon the pass is,
how far off its man is, whether the two are coming together, and who they are: big
men hand it over, guards come for it. It is asked from the catch till the ball
goes, one draw a pass held against the odds as they are by then, and as soon as
the two are as near as NBA men hand it over, it is. He waits, then bursts at the place he is to have it (his ground and his
way by how long till he has it and how far off it he is, at his own place among
NBA men), his man comes with him, and the giver holds it till he is there. So
more of them are a ball screen by the giver the next moment. `handUse` 0 is
without.

**The coverage called, played** (`coverage.ts`, `covers` in `engine.ts`).
Every ball screen and handoff on the man with the ball has a call: the plan's,
or, for a mate nobody planned one for, one drawn as he comes, by the same head
and the defense's system. Its two men play it: the screener's defender, and on
a switch or a trap the man on the ball too, are kept (`COVER_W`, like the man
on the ball) to where NBA men playing that coverage were at that tenth, from
1 s before the screen is set to 2.6 s after, by where the handler and the
screener are and how they are going (`COVER_TAB`, 162 SportVU games); on a
switch the two trade men in the matchup as well. Without it the rooms fitted
over every coverage together pulled both men back to the league's middle: the
call was played on 39 of 100 ball screens, no more than chance. Now 65 are
(the ball goes early on many of the others). The odds of a call make up for
the rest (`COVER_CALL`, `COVER_LEAN`), so that what is played is each team's
own mix. The same moments with every defense on the Nets' system and on the
Blazers': drops on 38 and 69 of 100 ball screens (the real teams 45 and 76),
55 and 55 without; the league 59 (61), 56 without. `coverW` 0 is without.
Tools and fits: `/mnt/project-files/threads/called-coverages`.

**As deep off the ball as NBA defenders** (`depth.ts`, `scoreDepth` in
`engine.ts`). The mover was fitted a decision at a time, and playing on from its
own it sinks: defenders off the ball crowded 8 to 12 ft from the rim, 0.4 ft
deeper than NBA ones with the men and the ball where they were, 0.8 with the
ball past the arc, and that much farther off their men. `place.ts` holds how far
out of his place he is, not which way. So each foot a move takes him toward the
rim counts so much against it, by where the ball is - less for the last man
back, and the other way about while the ball comes in at the rim, when NBA
defenders sank and ours less. Fitted by replaying 4 games' half courts till they
stood as 81 SportVU games' did. On 4 others, off his own man against NBA men so
placed: 0.44 ft too far before, 0.10 after; no more ground covered, and as many
of them by the rim on a drive. `depthW` 0 is without. Tools:
`/mnt/project-files/threads/off-ball-guard`.

**The screen played out** (`r.*` in `engine.bin`, `screenOut` in `nets.ts`,
`screenSet` in `engine.ts`). Every ball screen, planned or not, is seen as
it is set - the action labeller's test, by the tenth: a mate off the ball on
the defender nearest the man with it, near him and slow, 0.3 s running. From
what the screener sees then (in his own frame to the rim: where he is and how
he is going, the man with it, the defender on him, his own defender, who the
two are, the time left), one mixture draws how long he stands on it, where he
is 2 s on (or at the shot) and where the man it is for has taken the ball when
it leaves his hands. Fitted on every such screen in 189 SportVU games (26,440,
mirrored; `/mnt/project-files/possession-structure/step6`). In the game he is
planted on the spot it is set on for as long as he holds it - the floor draws
the set pose then - and then goes to his place at the pace it asks, as an
action's men go to theirs; the man with it goes to his off the screen till
the ball leaves his hands (not the shooter: his spot is the game's). Neither
is pushed apart from the other by the pair room's tables while it plays out,
nor the screener sent back out by mateRoom.ts, nor the handler's late drive
held back.

**A ball screen come to and used** (`screenUse.ts`, `screenCome.ts`). The man
with it covers as much ground each 0.4 s as NBA men did where he is in it: by
how long till a screen planned for him and how far off the screener he is, by
how near a mate closing on his man is with none planned, and by how long since
it was set, how far off the screener he is and whether he is coming to him or
has left him. Whether he is the quickest of them there or the slowest is his
own place (`screenZ`), begun from how he is going as one comes and going on 0.2 s
at a time as theirs did, so he waits on it and then hits it; and he may turn as
far as that asks (`GO_ON_MORE`). He goes at the screener as straight as they did
till he is by him (`wayTo`), then in at the rim as straight as NBA men as quick
(`wayAfter`). The screener comes as much nearer his spot as NBA screeners with
as long left and as far to go. A planned screen whose screener is
farther off than NBA ones were with as little left waits for him (`waitFor` in
`engine.ts`, `dueIn`), not the next pass with it; the
shooter sets them too, till the last 1.5 s before his shot. Quantile tables
from 60 SportVU games, 21 more held out. `settings.useW`, `useToW`, `useInW` and
`walkW` 0 turn them off.

**Over the screen or under it** (`screenRoute.ts`). The man it is set on is
drawn over it or under it by the handler's three-point rating and where he is
as it comes, then goes as far past the screener each 0.4 s as his own draw
among NBA men going his way from there (`sideNext`), till 1.1 s after it is set
or he is under it. `settings.screenSideW` 0 turns it off.

**A screen off the ball run off** (`offScreen.ts`, `offWhere` in
`engine.ts`). A pin-down, flare or back screen the plan has is set on the way
of the man it is for, drawn where NBA ones were (1.5 s before it starts), and
stays there: the screener comes to it as NBA screeners came to theirs by how
long was left and how far off it he is, and goes no more ground from then than
they did, and the defender it is on is brought by it where theirs came. The
man it is for comes to his place beside the screener as they did, each 0.4 s as
much nearer it as his own draw among NBA men with as long left and as far to go
(`offRunIn`; his own man too, `offManIn`), and for 1.5 s after covers as much ground as
his draw then. One who can't be there by then is let go (`OFF_LATE`) and may be
called again.
Quantile tables fitted on the 28,938 in 190 SportVU games (the action
labeller's), 21 more held out. `settings.offScreen` 0 turns it off. And any
man off the ball slows as a running mate's defender comes near him, as NBA men
did (`meetGo`, 60 of those games): most of the screens nobody planned are that
one. `settings.meetW` 0 turns it off.

**In behind the help** (`behindHelp.ts`, `IN BEHIND THE HELP` in
`engine.ts`). A mate off the ball whose man has gone to the man with it, or
who sees the ball driven in, is as much nearer the spot beside the rim on his
side 0.4 s on as NBA mates in his place were: by how far his man is from the
ball, how far in the drive is, how far out he is and how fast he is going in,
at his own draw among them - in a straight line (`IN_ACROSS`), and no nearer
the ball than most of them came (`inRoom`, `IN_LOW`; `mateRoom.ts` is every
mate's, and keeps him out). He looks
again the moment it happens, and once his man has left him goes in over where
the plan had him. So does a screener
off his screen as the ball is driven in. Not the man the ball is going to, one
with a screen to set or a run to make, or the shooter near his shot. Fitted on
SportVU mates who did not set off in at the rim (below).
`settings.behindW` 0 turns it off. From just before
the shot on, `../glassGoes.ts` takes over: a small network of its own, how NBA men
went as one goes up and after it (`tools/court3d-glass`).

**In at the rim, all of it** (`cutRuns.ts`, `IN AT THE RIM, ALL OF IT` in
`engine.ts`). An NBA mate who goes in off the ball sets off once and goes. So
does ours: each time he looks, as the ball is driven or his man goes to help,
he is as likely to set off as NBA mates placed and going as he is, and from
there he is on the whole way one of 500 of them went, round the man with it
and never on top of him, up at the rim whatever comes of the ball. And the man
who sets a ball screen is, from when it is set, on the whole way one of 420 NBA
screeners placed like him went, roll, pop or slip, for as long as that one held
it. Everybody else is where the tables above have him. `cutRuns.test.ts` holds
how often a drive has a mate in behind it: any 8 whole games are +-2 of 100, so
measure three sets or more. `settings.cutRuns` 0 turns it off.

**Off his screen** (`screenWay.ts`, `OFF HIS SCREEN` in `engine.ts`). From just
before he is off a ball screen till 2 s after he set it the screener is, every
0.4 s, as far on his way to the place drawn for him as NBA screeners who stayed
as long and went as far: on the move before he is off it, quickest half way.
Fitted on 60 SportVU games, 21 more held out. `settings.scrWayW` 0 turns it
off.

**Round the rim as the ball comes** (`roundRim.ts`, `ROUND THE RIM AS THE BALL
COMES` in `engine.ts`). The other half of where a mate off the ball is: how far
along the arc he goes in 0.4 s, by how fast the man with the ball goes in and
whether it is round toward him or off him, where he is himself, the degrees
between them and how he is going already, at his own draw among NBA mates. So a
corner man lets a drive come and lifts behind it, and does not run on ahead of
it. `mateRoom.ts` sends him no farther off than that. Once his man has left him
or the ball is driven in his key lets him go and he is held close to it
(`ROUND_BAND`); till then only loosely (`ROUND_LOOSE`), his key saying where. Fitted on 55 SportVU games,
21 more held out. `settings.roundW` 0 turns it off.

**One way at a time** (`oneWay.ts`; `keysFrom`, `placesNow` in `engine.ts`). A
man in an action has a place to be 1.5 s after it starts and a key by the next
catch, and drawn apart they sent him one way and then straight back. His key is
laid from his place, for him alone; his place is drawn as the action starts,
from where he is and how he is going then, and goes with his catch or shot if
he has one; he is due there by the smoothest way from how he is going. A
screener off the ball sets it only where he can be by then, and stays the less
the farther he goes after. `settings.oneWay` 0 turns it off. A mate with
nothing else to do is kept to the smoothest way to his key (`KEY_W`,
`KEY_NEAR`; `settings.keyW` 0 turns that off), which is laid on from the way he
is going (`FORM_WAY`), and laid again as he sets off in behind the help
(`keyIn` in `engine.ts`).

**Where the five stand** (`spacing.ts`, `../setUps.ts`). Laid again at every
catch, each pick a shade in, the five ended a step nearer the rim than NBA
ones; each place counts for what brings ours to theirs at the next catch and
at the shot (`FORM_PLACE`, fitted a round at a time on plays played on from
NBA starts). A trip comes up into one of 160 NBA set-ups (`pickSetUp`), the one
its men suit, each as five men stood set at one moment: nobody in one is moved. The nets are of 2015-16: a man stands out at the arc as much more
than then as his league's sim has him shoot more threes than a man of his
ratings did (`outMore`), and the men out there as much farther back
(`deeper`), by the league's own three-point tendency. `settings.formPlace`
all 0 turns the first off.

**Both sides of the floor kept** (`balance.ts`). What the five are worth by how
many are on each side of the floor (past 6 ft off the middle): nobody on one,
or four or more on one, costs. Each man counts where he is headed (his catch, his
shot, his place in what is run). It is in where each is laid for the next catch or
shot, one after another, and in which way across the floor each leans as he
moves. `settings.balance` all 0 turns it off.

**Where a pass is caught** (`catchWhere.ts`, `placeOdds` in `engine.ts`). The
planner has men who won't shoot it catch the next pass in by the rim twice as
often as NBA ones, and its places spread past where a man can be by then. Each
place counts for as often as NBA men caught theirs that far out, and that far
off their way that long on; who, when and where are picked by it together. The
way there being open picks among places about as far out, not how far out. An
action still to start is let go, all in it with it, when the ball is to go to a
man in it, or before it (`dropNext`, `ballMoved`). `settings.catchWhere`,
`catchReach`, `dropPlans`: 0 off.

**Where a shooter catches it for his jumper** (`shotCatch.ts`). As above for the
man who will shoot it: each of the planner's places counts for how much likelier
NBA shooters were to catch it that far off the spot, that long before the shot.
He runs through the catch: told to be able to stop there, he was early and
stood on it. Fitted on 2,449 passes in 81 SportVU games.

**He goes on the way he is going** (`goOn.ts`). What the men are told says where
to be 0.4 s on, most of it whichever way they are running now, and that turned
them harder than NBA men ever turn. Every man ends each 0.4 s no farther from
where going on as he was would have had him than his own draw among NBA men at
his pace (on the ball or off it, on offense or defense); due at a catch or a
shot, his own or his man's, no farther than any of them.
The man with the ball is told the most, and is held to it hardest
(`GO_ON_BALL_W`): what a screen asks of him is asked as he can do it
(`goOnGround`), and he is kept where he can still turn to his shot, any man to
his catch (`SHOT_TURN`, `CATCH_TURN`).
Quantile tables from 21 SportVU games. `settings.goOnW` 0 turns it off. Anything
new a man is told goes on top of this: it need not know how he is moving.

**His next step** (`nextStep.ts`, `stW` in `engine.ts`). With no screen coming
for the man with it, and once he is by the last one. A crossover, a brake, a
burst and a step back are one thing: 0.2 s at a time NBA men with it went on as
they were, and on with nearly three quarters of the change they were making. So
how far and which way he goes next is his own draw among NBA men going and
changing as he is, he may turn as far as that asks (`goOn.ts` held him to the way
he had been going, and a hard cut died in the brake), and the nearest move he
knows is put right to it. Hard cuts across his man, 3 ft/s each way: 1.7 -> 5.3 a
minute, NBA men 5.3. `settings.stepW` 0 turns it off.

**The steps of a whole defense** (`guardStep.ts`, `helpStep.ts`, `driveStep.ts`,
`stepNet.ts`, `roundHim.ts`; `guardFor` in `engine.ts`). With the ball within
34 ft of the rim each defender's next 0.2 s is that of an NBA man standing as he
does to the ball, the rim, his man and his mates: a small net, one for the man
on the ball and one for the other four. They were not fitted a step at a time.
All five were run on from their own steps for 3 s against 171,000 stretches of
NBA offenses, and put right by where the real five were and by how far off the
ball, off the way to the rim and off the shooter they were in all - so what
they do adds up to an NBA defense and does not drift from one. Nothing else
says where they are meanwhile, but a screen on the man on the ball, a
coverage, a closeout (`closeRuns.ts`) and a pass in the air they stay out of the
way of. Half the stretches they learn from are our own offenses: nets that had
only seen NBA ones left the way in open twice as often against ours. A driver's
last steps to a shot close in are learned the same way (`driveStep.ts`), and
what a man in his way does to a dribbler's likeliest step is `roundHim.ts`.
Whole games, before and after, nobody between the ball and the rim 6-15, 15-22
and 22-30 ft out: 20/13/9% -> 14/10/7 -> 10/6/5 (NBA 5.5/3.9/3.2). `settings.guardW`,
`helpStepW`, `driveStepW` 0 turn them off. To learn them again: README in
/mnt/project-files/threads/open-lanes/ (and guard-jumpers/ beside it).

**The ball in his hands** (`inHand.ts`, `withIt` in `engine.ts`). A man who has
caught it and not bounced it stands on his pivot foot with it; on his dribble he
goes. The engine knows which he is at each tenth, and says so (`dribbles` in its
frames). He puts it down as NBA men did, most of all when where he lets it go is
farther off than he can get to standing there. One law for both had men drifting
about with it in their hands, so having to bounce it, and others bouncing it on
one spot. Of a touch of 3 s and more it is in his hands 32% of the time (it was
15%; NBA men 34%). What he looks like stood there: `heldStance` in
`../evaluate.ts`.
And he is on his way to where he lets it go: his shot, or the place he was laid
at his catch to throw it from (`throwFrom.ts`), his for all of the hold. The
less time he has left the harder he makes for it (`STEP_GO_TO`, `STEP_NEED`),
and with a while to go he brakes short of the rim (`IN_KEPT`). That is what a
drive and kick is: caught, driven and thrown out again in 1 to 2 s. A shot is
taken from its spot, a pass thrown from about it (`THROW_NEAR`), in his stride.
Far out he strays less from the likeliest (`STRAY`), and once over half court
he does not go back over it (`OVER_HALF` in `../rules.ts`).
On 2,102 of their own trips played on, a man 3 s into a hold is 28.3 ft out
(24.8 before; theirs 29.5), and 66 ball screens come per 100 trips (71; theirs
64), 10.5 per 100 s of the ball held outside 12 ft (11.5; theirs 10.4). (All of
this before he knew where he was going.)

**The look to him** (`offLook.ts`, `lookOff` in `engine.ts`). Who has it next
is planned at the holder's catch. As a mate comes off a screen away from the
ball it is asked again, once a touch for each: the odds he is the next to have
it are read off how he runs, how open he and the way to him are, how far he is
and what is left of the time (5,381 NBA screens, 81 SportVU games), and he is
looked to for as much as the plan gave him less than that, and thrown to as
soon as NBA men were. Such a screen is set on the man his own defender is by
the matchup, not on whoever is nearest. `OFF_LEAN` weighs the planner's kinds
of screen off the ball so they are for the next catcher as often as theirs.
`settings.offLook` 0 turns the look off, `settings.offLean` sets the weights.

**Two whose ways cross are in a screen** (`offWays.ts`, `planAction` in
`engine.ts`). The planner's odds for a screen of one mate for another go by the
ways the two were just laid too - how near they come, how far he goes, how far
apart they are - fitted on top of its own over 40,393 NBA states.
`settings.offWays` 0 turns it off. (`OFF_LEAN` is fitted with it on.)

**Room off the ball** (`offRoom.ts`, `ROOM OFF THE BALL` in `engine.ts`). Two
mates off the ball and not in a screen together come no nearer each other in
0.4 s than NBA pairs as far apart and closing as fast did, at the draw of the
two of them; ours ran by one another with nothing called near twice as often.
Not while the drive is in at either's man (`behindHelp.ts`). 81 SportVU games.
`settings.offRoomW` 0 turns it off.

**Room between two defenders** (`defRoom.ts`). How near two of them come as
each moves, fitted again (the first fit, `pairRoom.dd` in `engine.bin`, is from
before they were held to their men, places and coverages, each pulled on by
himself): pairs within 3.5 ft of each other 24 -> 11 in 1,000, NBA 12.
`settings.defRoom` takes another table.

**The mover follows the plan** (`m.e1.wa`, `m.t1.wa` in `engine.bin`,
`settings.act`, `State.act` in `engine.ts`). Beside what each man sees: the
action he is in - or, in none, the team's - his place in it (the offense's
main man, his partner, the defender on each), its type, the defense's
coverage, how long till it starts and where he is to be 1.5 s after it
starts, and each other man's place in his (a mate's place to be too). The
offense knows its own plan from when it is made; a defender sees one once it
is a second from starting. Fitted on every tenth of the 631 games with the
plan the game would have made there (the planner's queries and targets,
`/mnt/project-files/possession-structure/step3`), only these rows learning, so
with no plan a man plays exactly as before.

Each man's ratings ride with him into all four (`settings.rt`,
`../rated/inputs.ts`): his own beside what the mover sees of himself, each of
the other nine's beside that man, the man with the ball's beside the plans'
context and each mate's beside that mate. They were fitted with each tracked
player's real BBGM ratings for that season (446 of them), on top of the nets
above, which stayed as they were: only the new inputs learned, so a man with
no ratings (all zeros) plays exactly as before. A star keeps it, attacks and
gets deeper about as much more than a bench man as real ones did.

The sim's word is kept as a constraint, not a rule (`engine.ts`): moves after
which the shooter could no longer make his spot by the shot at a real top pace
are dropped, and so are moves off the floor. A planned screen is kept the same
way: the screener's moves have to leave him able to be on the man he screens
(3 ft, the real median) as it starts, and he holds it about as long as real
screens last (drawn from them). Made or missed is seen only for how long the
shooter has it (below), never by the nets.

**Room for the man with it** (`mateRoom.ts`). A mate off the ball ends each
0.4 s no nearer the man with it than NBA mates did from where they stood
(`ROOM_MOVE`: by how the two of them stand - he is still, moving, coming in;
the mate is the next to have it, or just threw it - his distance from the rim
and the mate's from him), turned no harder than they turned for it
(`ROOM_TURN`). While a pass is in the air it is the man it goes to they make
room for. The five are laid at the next catch or shot with NBA room round him
as well (`FORM_ROOM`), and as mates no longer drift into his man, the ball
screens are called for (`ACT_ODDS` in `engine.ts`). Fitted on 98 SportVU
games, 19 held out. `settings.mateW` 0 turns the rule off.

**One at a time round him** (`oneNear.ts`). And with another mate already by the
man with it, a mate ends each 0.4 s no nearer him than NBA mates did with one as
near him (`oneFloor`), whatever else he is at but a screen. Before it nobody knew
of the other: two were within 12 ft of him 12% of the time, NBA 3.5, now 9.
`settings.oneW` 0 turns it off.

**Not back up the floor** (`upCourt.ts`). All that room said how far, not which
way, and mates backed away from the ball toward half court; and a man running out
ran on too far. Now a mate is no farther up the floor 0.4 s on than NBA mates as
far out and going as he is, and a run out ends where one of theirs did.
`settings.upW` 0 turns it off. The man with the ball the same, and past 18 ft he
comes in no faster than theirs either (`HIS_W`, `settings.hisW` 0 off); where he
throws it from is laid no farther out of where he got it than theirs was
(`throwOutOf`, `throwFrom.ts`).

**Room where it is going** (`clearOut.ts`). They made it before the catch, not
after it: a mate ends each 0.4 s no nearer the place it is to be caught next
than NBA mates who stood as far from that, that long before (`clearFloor`,
290,000 looks at a mate before a catch); a place to catch it is as likely as the
mates' distance from it makes it (`caughtRoom`); and a screen or a cut that ends
beside that place is called as seldom as theirs (`actRoom`, a refit of
`ACT_ODDS` going with it). `settings.clearW`, `caughtRoom` and `actRoom` at 0
turn them off.

**The post-up** (`postUp.ts`). A play all ten know of before the pass goes in.
Whether a shot is one is drawn as its trip begins, by the shot and the two men
(`postOdds`), and the ball plan is then made for it: thrown to him 1.2-9.5 s
before he shoots it (`postHold`), where NBA men caught theirs (`postCatch`), by a
man 14 ft off (`postFeed`), the other three and the help laid as the 645 NBA
ones had them (`POST_FLOOR`), his man on his back and no nearer the rim than he
can back him in from by then (`postDone`). As he catches it the mates on his
side clear it by a way an NBA mate took (`postClearWays.ts`, 482 of them). The
director's `postGame.ts` lays the back-down itself over that; the trips are
handed to it on `CourtTimeline.posts` and it backs down few others.
`settings.postFloor` is the table.

**The ball in the air** (`airReal` in `engine.ts`). How near a pass comes to a
man, for the lane it is thrown down and for the men who keep out of its way,
is worked out for when it is really in the air (`passAir.ts`: 20 ft in 0.44
s, let go that long before it is caught), not from the tenth the engine has
it leave him. Which hand it leaves, and whether it goes up over them after
all, is picked once all ten are placed: `../passHands.ts`.

**Who a man is, and who screens.** The nets were fitted with the NBA's listed
positions, so each man's is read as the NBA's for a man as tall among his five
(`asListed` in `inGame.ts`): by the game's own positions 59 in 100 fives had a
big man, NBA ones 85. The planner's ball screens are weighed by how many of
his mates are taller than the man setting it (`SCR_WHO`), and off it he is
kept to getting to the place drawn for him on time (`SCR_OFF_W`): before, a
third of the rolls drawn for him stopped short.

**The shooter's own touch** (`ownTouch.ts`). A shot the box score credits no
pass with - a basket a man made himself, or a miss - the shooter has the ball
for as long as NBA shooters had it for that word, as long a trip (21 SportVU
games with their play-by-play: 447 unassisted baskets, 1,624 misses): kept
from the start of the trip, or his last catch that long before the release,
drawn from their quantiles. The odds that the man who has it as the half court
starts keeps it to his own shot - and, for a basket off a pass, that the man
credited with the pass who has it then gives it straight to the shooter - are
NBA's for the man who started those trips with it, as long a trip
(`assistFirst`, `settings.assistFirst`). Every pass the planner picks is weighed by how
much of its own timing falls between the soonest and the latest it can be
caught (`settings.planFit`), so with little time the ball goes where the time
is.

**Each defender goes by what he has seen so far** (`reads.ts`,
`settings.reads`, 0 off). The steps of the five are an ordinary NBA man's for
what is in front of him, so ratings came nowhere into it: with every defender's
IQ at 80 and at 35 the same games were guarded alike. Now a man who reads the
game sees the others a little ahead of time and one who does not a little late
(`ownLate`), by how much real defenders and drivers differ. And on a basket at
the rim somebody does not see it (`readsOf`): the man of the one it is thrown to
watches the ball and loses him, the man on a drive is a beat late, or the help
never comes - a weak defender more often and for longer; on a miss there the
help sees it early. Who and when comes back as `reads`, and his body is told of
a man lost (`lost`, ../aims.ts). Eight whole games, NBA | before | now: nobody in
the way of a basket at the rim off a catch 55 | 37 | 43 in 100 and of a miss 30 |
30 | 29, on his own way in 43 | 32 | 34 and 26 | 31 | 24; beaten off the dribble
57 | 66 | 62, with nobody in the way at the end of it 15 | 31 | 21. Left: the
passer has beaten his man half as often as the NBA's as he finds the man at the
rim; threes, passes and boards.

**The man who is to shoot a three** (`TO_SPOT_UP`, `DRIFT_W` in `oneWay.ts`,
`MATE_HAS` in `shotKey.ts`, `helpsOff` in `reads.ts`; `SHOOTS`, `COMES` in
`../setUps.ts`). The game says who takes it and from where, and till a mate threw
it to him he was only told to be able to get there still: he wandered off, 21 ft
from it 5 s before the shot (NBA 14), and ran for it at the last with his own man
beside him - no help, and so no closeout to see. NBA men drift to it for as long
as it is coming, making up the same small share of what is left however far off
they are (a man far off is at a run, and keeps a little more of it up, `RUN_FT`):
so does he, a screen of his or an action apart (`settings.driftW`, 0
off), and to the catch he takes it off he eases in as theirs did
(`settings.spotUp`, 0 off). The five come up the floor and set up with him nearer
to it, and out at the arc (`../runFives.ts`, `../setUps.ts`), and his mates catch
it meanwhile on the other side of the floor from it as often as theirs
(`settings.mateHas`). His own man helps farther off him, by his ratings and the
shooter's (`settings.helpsOff`, 0 off). A basket and a miss are told apart by none of it:
nor are the NBA's, 7.0 and 6.7 ft to the nearest man. Eight whole games it was
not fitted on, NBA | before | now: 2, 1.5, 1 and .5 s before a catch-and-shoot
three and as it goes his man is 13.1, 14.5, 14.7, 12.7, 9.6 | 8.3, 10.6, 12.0,
11.2, 8.5 | 10.2, 12.4, 13.1, 11.5, 8.4 ft off him, and comes at him 4.7 | 2.8 |
4.2 ft/s; the nearest is 7.0 made, 6.7 missed | 6.7, 7.0 | 7.0, 7.3 ft off as it
goes; the shooter is 10.7, 7.5, 2.9 | 18.8, 14.8, 6.0 | 13.6, 10.1, 4.3 ft from his
spot 3, 2 and 1 s before. Where the ball and the men are the same as in the NBA
his man is too: what is left is where the ball is (the pass goes 1.1 s before
the shot, theirs 1.3).

**Passes go to open men** (`helpsOff` in `reads.ts`, `CLEAR_W`, `LINGER_OUT`,
`DEF_ROOM`, `SPOT_SOONER`). As a pass left for a three the nearest defender was
10.8 ft from the man it went to, NBA 13.9 - and it was hardly the choice of him:
NBA passers would have found men half a foot more open among ours. In the NBA
whoever gets it has been left for the ball over the last 1.5 s, whatever comes of
the pass; ours had their own men by them, who came back to a shooter before it
was thrown. A mate, and the mate's man, stood by him twice as often as by theirs,
he was 3 ft farther from his spot, and further in. All that now goes by the NBA's:
his man is off him till he takes the pass in, his mates clear the place, he is
there sooner. Eight games' 1,494 possessions played again, NBA | before | now: the
nearest 13.9 | 10.8 | 11.8 ft, his own man 14.9 | 12.8 | 14.2; two mates off the
ball out at the arc within 8 ft of each other 2.5 | 5.8 | 3.5% of the time, two
defenders within 3 ft 5.6 | 7.2 | 6.0. Left: the ball is farther out as it is
thrown (20.9 ft from the rim, NBA 18.6), and one in seven of them is still inside
20 ft then (NBA 6 in 100).

**Who he is says how long he keeps it** (`patience.ts`, `settings.patience`).
NBA men who run a team keep the ball far longer than the men who play off them,
whatever they do with it next. One number a man says how much: what he is rated
(handling, passing and quickness for it; height, a three and rebounding
against) less what his four mates are, fitted on 36,000 touches of 81 SportVU
games by the rate he lets it go. It tilts the ball plan's time to his pass, his
own touch before his shot and how often he keeps it all the way to it; over a
five it adds up to nothing. The man who starts a trip is mostly the one who runs
the team, and the plan's times from there are already such a man's, so he is
next to the usual starter (`nextToStarters`). On 2,102 trips of 21 SportVU games played on from
the same starts by the men who played them, a touch goes up .149 s for every 10
overall (one height), those NBA men's .119, before .015-.039; half of it was in
the ball plan's own ratings inputs, none in the shooter's own touch. Whoever
changes how long the average man holds it leaves this be: it is only the
difference between men.

**Who he is says how hard he goes off the ball** (`../legs.ts`, `settings.legsW`).
Next to the men beside him at the same job at the same moment, an NBA man ten
points of overall better runs about 3% less when the play does not need him,
and just as hard on the man with the ball. `legsOf` says how much more or less
of his pace, from all his ratings, next to the four with him; each engine that
decides how hard men go takes it: here, so much a foot for or against each
move of a defender off the ball; up the floor and back (`director.ts` among),
where among NBA men he falls; the glass, how much of the way there he goes.
Measured with `jobs.py` (threads/save-legs): the strengths are such that our
men, on whole games, differ as much as NBA men do. Zero with no ratings.

**The man throwing it comes to where NBA men threw it from.** He is laid first
of the four at the next catch, by where it is to be caught and how long a pass
that makes it, how far out he throws it from and how far that is from where he
got it, all three together (`throwFrom.ts`), the rest round the two of them; he
goes there as NBA men did (`toThrow` in `oneWay.ts`, `settings.toThrowW`) and
does not let it go from far short of it (`nearEnough`). His pace after his catch (`catchPace.ts`) is at the least what
the way there asks (`paceToGo`). And on a trip with no pass credited, a mate
far from the shooter is given it less, the less time there is to the shooter's
own touch (`ownWay` in `ownTouch.ts`, `settings.ownWay`). Fitted on 2,102 trips
of 21 SportVU games, checked by playing the same trips on from the same starts.
Asked again with the ball in his hands, the planner takes no man across the floor
to have it at once (`soonFar.ts`, `settings.soonFar`). And the man who threw it
runs on, and seldom has it straight back (`gaveIt.ts`). Before these a pass of 30
ft or more was thrown 35 times in 100 trips, NBA 17.

**Ball screens are set out top.** One in four was set inside 18 ft of the rim
(NBA 4 in 100), where nobody rolls. A man to hold the ball a while is laid out
where NBA men threw it from (`throwFrom.ts`); and as he
goes in without the one on its way, it stays
on only as often as one is set for a man that far in; else it is called off
(`screenOff.ts`, `settings.screenOff`). Whether one comes in the first second
after a catch, whose and when, is settled as the pass is thrown, so its
screener is on his way by then (`passScreen.ts`, `settings.passScreen`). Fitted
on 48 SportVU games, checked against 21 others (`throwFrom.ts` on the 21). Those
for the man to shoot it go by how long he will have it (`passScreenShot`), and one
that comes with the pass is not called off: they are as many as the NBA's already.

**Off a screen with somewhere to be.** A screener whose shot or catch is still
`SLIP_DUE` tenths off or more rolls or pops like any other, on an NBA way off it
that has him there in time (`offFrom`'s `to`, `cutRuns.ts`).

**A pass is let go as NBA ones were.** Due to throw it, a man waits for the way
to open by how open NBA ways were from there: by the rim they are tight, and
men threw through them (`LANE_WAIT.from`, `WAY_FROM`). Still shut, he looks for
a mate who can have it now (`LANE_WAIT.look`).
The planner's time to the next catch is the NBA's from one man's hands to the
next's, those waits in it, so he looks to throw it that much sooner (`READY`,
`settings.readyW`), and a late screener doesn't put the pass back. 2,102 NBA
trips played on from their own starts by the men who played them, twice: the
first pass is caught 3.4 s in (NBA 3.3; 3.7 before) and 18 touches in 100 trips
last over 6 s (15; 21). And the shooter is one of the
five till his shot: he may be given the ball sooner, play it on and have it
back, as often as NBA shooters did (`playedOn`, `settings.earlyTouch`).

In the game (`inGame.ts`, `../floor/inGame.ts`): each shot's window runs from
as soon as the half court can be had (the ball in the offense's hands on its
end, all ten up) to the release. The engine starts from where the director
has the ten and how each got there (the last 2 s), and plays to the game's
word; if it misses it (three tries), the director's play stays. Its frames go
in by the floor's splice. Turnovers stay the director's.

The same game on every device: the sums are float32, every product and sum
rounded the same way, by the SIMD kernel (`lin.wat`) or the plain version
beside it, which agree to the bit (see `nets.test.ts`, `../sameMath.ts`). So are
the sums each man's thousand moves are scored by (`score.wat`, `scoreSums.ts`).

The weights come as one float16 blob, `public/img/possessions/engine.bin`: a
u32 length, a JSON manifest (each array's name, shape and offset, and the
settings the engine plays with), then the arrays. `nets.fixture.json` holds
each net's outputs on real held-out states, from where they were fitted, and
`engine.fixture.json` real held-out starts and results.

## The whole possession

(`whole.ts`, `public/img/possessions/whole.bin`; what the game plays by since
2027-01-01: `WHOLE_ON` in `load.ts`, off, goes back to the engine above.) One network
in place of the four above and all that has been laid round them: it lays the whole of a possession at once, all ten
men's ways and who has the ball, from the moment they have it to the shot the game
has, so what comes last is in it from the first. A man's step is not picked, then the
next man's to go with it: they are made out together.

**It begins as ten men with nothing in mind.** Each of the five goes on as he goes,
his pace wearing off, drifting to where his kind stand; the man who guards him is
drawn to between him and the rim, and goes with him; and pushes at random on all ten
(`prior.py`, fitted so that they are as far from where they began, and from each
other, as the NBA's after any time from 0.2 to 14 s). What the network lays is what
men do beyond that. It does it in four passes over the whole possession: each sees
the ten as the last left them, with less noise on them each time. Who has the ball is
settled by the second, and the men are laid round it after.

**Told**, the first pass on: who shoots, from where, what kind, made or not, off whose
pass, who guards him, who gets the board, the shot clock, how they came by the ball,
each man's position and ratings, and the last second of all ten. The shooter ends on his
spot by the least more push all along his way (`pin` in `whole.c`).

**Who has the ball is the game's to say**, where it does: the realistic sim decides
every pass, each man who had it and when (`touches` on the line, `saidTouches.ts`). The
first pass is shown that, so that the men are laid for it from the start, and the
second deals the ball in that order (`told` in `ball.h`): each pass as the men and the
way to him are best for it, a second sooner or later than the game has it. Told
only by the second, men stood where nobody was to throw to them, and one pass in five
went 24 ft or more.

**Two of the defense trade men** (`trade.ts`): where the game has a switch, the two
cross to each other's as they are nearest each other about then, each round the other.
To the network a man has the same man all the way.

**A dunk.** It was never told which shots at the rim are dunks, and a man who dunks it
comes in farther out, harder, and with nobody by him. Nothing is taught for that: of the
ways it still has open at each pass, those are made the likelier, by so much a foot, and
the more the less is settled yet (`comes` in `whole.c`, `DUNKS` in `whole.ts`). The rest
is laid to it: his mates, the pass, the help.

**A floater, a hook, a fadeaway, a layup.** Nor was it told which of those a shot is, so
each came as the average of all of them: one floater in four off a standstill (NBA one in
thirty), men who fall away still coming at the rim. The same again for each (`COMES` in
`whole.ts`): how much farther from the rim he was 1 s and .6 s before, and that squared,
so that they come as many ways as the NBA's do, neither all one way nor any way at all.
Fitted as the least tilt of our own shots from there that gives the NBA's middle and
spread (81 SportVU games, 2,600 shots), then by staging eight games. In the last second,
feet nearer the rim, middle (half of them between): floaters 9.4 (7-11), NBA 9.4 (7-11),
were 7.2 (3-10); hooks 2 (0-4), NBA 1.6 (0-4), were 4; fadeaways -0.5 (-2-2), NBA -0.3
(-2-2), were 3.6; layups from 4-9 ft 11 (9-14), NBA 11 (8-13), were 6.6.

**Two men about to meet step round each other.** The passes lay a man only about as
near as the noise of the last lets them see, so as many men went past each other as in
the NBA, but those who should miss by a step went straight through, three times too
often. So after the last pass each two who come within 6 ft on their way past each
other go aside, as far, as long and as evenly between them as a small network of its
own says (`aside` in `whole.c`, fitted in `fitaside.py`): a tenth of a foot on average,
half a foot where two would have met.

**On past the shot, all the way up the floor.** It does not end as the ball leaves
his hand. The same network lays what comes then: all ten from how they stand and go as
he lets it go, till the man the game has gets it - off the glass, out of the net, or
loose after a block, a tip or a ball thrown away (`afterWhole`). Told who that is, where
and when, and when the ball is at the rim, nobody has it till then. And from the moment
he has it, with all ten as they are, the next possession is laid: the break, the
bring-up, or out of the net with it, out behind the line and the throw-in
(`takesOut`). A dead ball is taken up as much as 4 s before it is caught, from when he
is out there with it, and thrown from where it was given to him (`throwsFromOut` in
rules.ts). When it can be caught is part of how the ball goes round (`lo`, `hi` in
`ball.h`): as the clock starts again, or after a basket once he has had the time to get
behind the line and before five seconds are up. Till then it is his, and the men are
laid round that. So one
possession runs into the next with no seam, and nobody is sent up the floor by a rule.
What the game does not play by it: the jump ball, free throws, the last moments before a
cut, and what the network can't lay within the rules - then the floor's own ways, as
before, and the shot before it is staged again not to lead into it (`withFloor`'s
`back`).

**Taught** on 631 NBA games of tracking (2015-16, 185,000 stretches of play): first to
get a play back out of the noise put on it, then to lay one in four passes, by a
second network taught at the same time to tell its plays from the NBA's, and by what
the NBA's come to in all: how near mates and guards stand, how they go, who fills the
corners, every two seconds of a play (`tools/court3d-whole`). Nothing of it is a
table, and no tracking ships.

**What is the game's own about it** (`whole.ts`, `inGame.ts`): a touch at a time out
of how much the network has each man having the ball; a pass in the air as long as the
game's passes are; a last pass caught too late for the shot thrown up to 0.6 s sooner;
whom each man has, by who is nearest over the whole of it. A play whose last pass is
another man's than the game has, or which a guard is nowhere near at the shot, is laid
again from other noise, four times at the most (one begun with a throw-in, twice);
then the director's stays.

**What the NBA's men do and the game doesn't allow.** They stand in the lane past the
count in one play in four, and no whistle blows; the game has no such call in its
play-by-play. So a man about to overstay takes a step out, or to a man of theirs, a
while before (`clearCounts` in `rules.ts`), and nobody runs on over a line
(`keepOnFloor`). The ball once over half court stays over (`keepOver`), and whoever throws
it in has both feet behind the line as he does (`throwsFromOut`). Whoever would have to
run faster than men run is laid again.

The same sums on every device: all of it is WebAssembly's own single-precision sums,
which are the same to the bit everywhere, its program in the file with the weights. A
browser without four sums at once (Safari before 16.4) has the same program one at a
time, `whole-plain.wasm`, to the same bits (`bits.mjs` in `tools/court3d-whole`).
