# The mover (`public/img/moves/mover.bin`)

A small network that has learned from real men's film how a man
moves: told where the game has him go, which way he means to face, where the
ball and the hoop are, whether he is the one guarding the ball, and how he stood
just before, it makes his whole body, his feet planted. He is told as well where
a hand of his is to be and at what moment (a shot to contest): the run, the leap,
the reach and the landing are his own. With the ball he is told that he has it, on
his dribble or in both hands, how it goes, and - the same way - where his hand has
it at the top of the bounce nearest each moment; on his dribble the ball itself, and
the hand while it is on it, stay the game's (`evaluate.ts` `handsHeld`). In both
hands it is his: he is told when a pass gets to him and when he throws one, and where
real men's hands are then (`plays.ts`, `handsFilm.ts`: a hundred of each off NBA
film, most like his: where it goes, how quick he runs, over his head or on the
bounce); stood with it, where the NBA's tracking has the ball (`ballWay.ts`); of the
rest of it nothing. The ball goes wherever his two hands are (`holdsHimself`, `poses.ts`
`holdBetween`), and its flights start and end there. Nothing of it is a clip: every
stride is made there and then.
`court3d/mover/` runs it; who moves by himself and when is `men.ts`.

UP AGAINST ANOTHER MAN (set for a screen, getting by one, boxing out, the man boxed out:
`upAgainst.ts`) he is told seventeen numbers more a frame: that he is, where the other man
is from him, which of the four he is, how long till they are nearest, and how the real man
he does it like has himself then: his wrists, his feet, his hips, his chest (`mover.ts`
Contact). The game picks that man out of 199 (`meetsFilm.ts`) by the way he goes, how he
turns and where the other man is; not told which, a network learns the mean of them all.
Only a network with `meets` in its head is told any of it.

With nothing in his hands he is told whose ARMS he has (`mover/arms.ts`): one real man at a
time, out of 395 stretches of NBA film, picked by the way he goes, where the ball is and
whether he guards it, going on from how he has them. Told is how that man's arms point
moment by moment, less what goes with the steps; the network has his own legs and swings
them in time. Left out of what he is told, his arms wear down to the mean of all men's (a
quarter of the movement) a little more with each thing the network is taught after. The
stretches are in mover.bin, after the network's numbers, and only a network with `arms` in
its head is told of them.

His arms go round himself after that, not through (`mover/roundHimself.ts`): the man drawn has
a shorter trunk and wider hips than the network's men, so his hands hang by his thighs where
theirs hang over them. Each window's frames are looked at on the drawn man's bones, half
frames too, and a hand that is in him goes round over the four frames either side of it.

A man goes on by himself for as long as he is free (`men.ts` `goesOn`): a stretch is as long as
anybody has looked ahead for him, and is made longer before its last window.

What is in here is what the game is built from:

- `mover.c`, `build.sh`: its sums, as WebAssembly, written into
  `court3d/mover/mover.wasm.ts`. Run `build.sh` after changing `mover.c`
  (clang and wasm-ld).
- `export.py`: a taught network (`.pt`) as `mover.bin`, ungzipped: a four-byte
  length, the head as JSON (its size, what its numbers are measured in, how long
  each part is), then the parts, a byte a number times the part's `one`, or four
  bytes where that is 0. The head's `guards`, `reaches`, `handles`, `passes`, `leaps`,
  `finishes` and `meets` say it has learned the man on the ball, the hand up at a shot,
  the man with the ball, catching, holding and throwing it, leaving the floor, laying
  it in and throwing it down, and being up against another man (screens, box-outs)
  (`export.py NET.pt OUT.bin guards reaches handles passes asMen leaps finishes meets feet arms=FILE`):
  without them the game keeps its own men there. `leaps`: he is told each leap (`Says.leaps`) in numbers
  91-93 of what he is told, a field's hands' - how high gravity has him now, how high at
  the top, how long till then. `feet`: between its two looks it is told which foot comes
  down next (`footfalls.ts`), and was taught to go with it. `asMen` says that its lessons were men as they are, not as the reader
  of film has them (see below): the game shows them as they come (`carriage.ts`). Gzip
  it, and raise the `v` in `load.ts`.

The film's joints, the teaching and the tests are in the project's files,
`threads/learned-movement/` (README there). In order:

1. `clean.py`: men read off film, their places on the floor steadied until they
   speed up, brake and turn as NBA tracking has it (`tools/court3d-tape/nba`).
2. `t3.py`: the big one, 2.7 million numbers, taught to take the noise out of a
   stretch of 3.2 s, told more or less of it: far too slow for a phone.
3. `pairs6.py`, `pairs_g.py`: what the big one makes of film's ways and of our own
   games' (`dump.ts`).
4. `dis2.py`, `fin.py`, `fin2.py`: the small one (`small.py`), taught to come to the same in
   two looks, then once more with a judge beside it that knows real men.
5. `judgew.py`, `trkw.py`, `rough.py`: can it be told from real men, on the
   game's own body; are its ways the NBA's; how its feet go.

What film and the game tell it has to mean the same in both, or its men are not
the men it was taught: the ball is told at the hips of whoever has it, always as
high; what comes next (a shot to get a hand up at, a catch, a throw), or the last there
was, is told at every frame, but on his dribble (its tops) and in a hold with nothing
due within 10 frames (`mover.ts` begin, `t6.py` tellc); guarding it is being within 11 ft of him and in front of him, less than 80
degrees off his line to the basket (`men.ts` onBallIn).

**Football's** (`public/img/moves/moverFootball.bin`, `field3d/nflMover.ts`) is
the same small one, taught on from basketball's by the same big one, on ways out
of the NFL's own tracking and our own plays'. Its lessons are in
`threads/fbgm-3d/learned-movement/` (README there). One thing in them the big one
does not know by itself: a defender playing the pass backs off, slides and waits
bent low, as measured on NFL film. He is told apart by the last number of what a
man is told (`Game.guards`).

Nor does it know blocking: nobody in its film does. Men up against each other on
the line are told so by `Game.hands` (4 blocking, 5 being blocked: basketball has
no use for those), and the lessons for it are the big one's makes brought to what
linemen do on NFL film: ankles about three feet apart, knees bent, trunk 20 to 40
degrees into the man - a rusher's more, his feet behind him - and hands up at his
chest. What film shows is how a man stands; where he goes is the play's. Where the
play has him is where his shoulder pads are, as in the league's tracking: blocking,
his hips are nearly a foot behind that (`nflMover.ts` spotOf).

Catches, handoffs, spins, jukes and leaps are the network's too. A ball on its way
to him is a reach with both hands (`Reach.both`, told as side 0: the middle of his
wrists is to be there then; `nflMover.ts` reachesOf says where, high, low or out
ahead of him), and his palms are put on it over the last inches (onIt). Going
round or cutting, and as a ball gets to him, he is told where he is and faces every
2 frames, not 9 (`Says.close`). A high one he is short of by himself, he leaves the
ground for (hopOf). The big one knows both from about 450 reaches and 110 spins and
hard cuts on film; what it does not do all the way - the hands to the very place,
up off the ground for a high one, all the way round in a spin - the lessons'
answers are brought to (`threads/fbgm-3d/catches/`, README there). The arm with the
ball in it, and one out at a man or up for the ball, are the play's own on his
shoulders (armsBy).

Tackles - the man who makes it and the one brought down, till both are up and have
walked it off - and a quarterback's throw off his own feet are the network's as
well. What they are told stands where a man with a basket is told of it (`Floor` in
`mover.ts`): who has hold of whom and where that man is, how far down he is, on his
front or his back, and that he is getting up; on his feet, the last of those says
he is throwing it, and a reach says where his hand is as it goes and when
(`field3d/nflFalls.ts`, `field3d/nflThrows.ts`). Nobody films tackles joint by
joint: the lessons are two men of the right weights run into each other, falling
as weight and momentum have it, and real men getting up; the throw is one read
off slow motion film (`threads/fbgm-3d/tackles-learned/`, README there). His body is
not quite the one it was learned on, so down on the turf he is kept out of it
(`nflMover.ts` offTurf). Still the play's own men: stances, dives for the ball or
the line, throws on the run, being pulled up by the hand, and the kickers.

Twenty-two men all begin at the snap: they are made while they line up
(`Game.lead`, 6 s). A page that cuts to a play less than that before its snap has
some of them the play's own men for the first second or two.

A change to what a man is told (`NC`, `NX`) leaves every other sport's network
behind: teach it on, or put in nothing (0) for the new numbers in its first matrix.
`readNet` won't take a file that doesn't fit, and `mover.test.ts` reads them all.

No man's name, and no film, is in any of it.

## How he carries himself (`carriage.ts`)

The film he learned from was read off a broadcast picture, and that reader has a lean to
it, the same for everybody: men bent forward who stand up straight, knees bent that are
straight, elbows out, arms not in time with the legs. Made small, the network has made
more of it. Straight on at a walk (2 to 5.5 ft/s), film's reading | the network | men with
markers on them (the court's own library) | as he is shown now:

|                                          | film | network | markers | shown |
| ---------------------------------------- | ---- | ------- | ------- | ----- |
| trunk forward, degrees                   | 11   | 17      | -6      | 3     |
| knee he stands on                        | 140  | 130     | 159     | 141   |
| feet apart to the side, ft               | 1.0  | 1.5     | .3      | .9    |
| arms with the opposite legs (-1: always) | -.5  | -.4     | -.9     | -.8   |

So what the network makes is put right as it is SHOWN (`Stretch.X`), never as it is told
him to go on from (`Stretch.raw`, the last frames of it): told, he drifts off what he was
taught. A judge that has only seen that film will call this worse. Don't believe it:
look at him beside real film, and at the markers' numbers.

- Told where a hand has to be (a catch, a throw, a hand up), it gets there: `off`.
- Thrown, the ball leaves his hands with his arms out after it, as high as the NBA's
  tracked ball (`handsFilm.ts`: film's own heights were a foot too low), and they go on
  after it a moment (`AFTER` in `mover.ts`).
- A field's men are shown as they are made: nothing of this is on for football.
- The jump shots are off the same reader: `read_right` in
  `tools/court3d-film/shotform.py`.
- What the reader has wrong is said once, in `court3d/moves/reader.ts`. The game's own men
  (a crossover, a drive, a slide, anybody the network isn't on: near half of all time on
  the floor) are put right by it too, in `putRight` (`evaluate.ts`), and the finishes read
  whole in `readRight` (`moves/finish.ts`), on the floor only.

## Rebounds

- Who goes up with the man who gets it, when and how high: `upForIt.ts` (drawn as
  the game is staged). His act carries `handTo` (where the ball is, and when), told
  him as a reach with one hand (`ballReach` in `men.ts`).
- The man who takes it in is a play of the kind `board` (`plays.ts`): both hands,
  where the ball is as he gets to it (`boardAt`).
- `Reach.gets`: how high his wrists have to be at a ball in the air. What the
  network leaves short of that he jumps higher by, on gravity (`leapt` in
  `mover.ts`). The network's own hands top out at about 8 ft.

## Passes and catches

- Learned from 179 real ones (NBA film's men, a clinic's arms: `mover/handsFilm.ts` says
  where the hands are, tens of a foot off his hips, and which way it goes off him), written
  on from where the network's own men are in our games and held to what the floor can hold.
  A throw: ball in at the chest, foot stepped out, both arms (or the one) out in under
  .2 s, held there. The last third of the throws in that table are the ones over his head.
- `placeOf` (`plays.ts`) picks the row that goes his way at his pace. The table and the
  lessons are made together: he is told in games the very places he was taught.
- When it leaves and when it lands is the game's. Moved by the network, he takes it in and
  sends it off in his own fingers (`ownAt` in `ballTrue.ts`): nobody's hands are pulled to
  the ball and back over those tenths of a second.
