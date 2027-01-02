# The 3D bug finder

Finds everything that goes wrong in 3D games by itself, as it is drawn, and
ranks it by how often a viewer sees it and how bad it looks. A tool, no part of
the game: nothing here is loaded by a player's device.

```
pip install pillow numpy          # once
node tools/court3d-bugs/find.ts --out /tmp/bugs
```

4 games from today's sim, every third stretch of each (about 1.3 games of
clock): 13 minutes on 4 cores, 20 s of it the ranking. Started again with the
same `--out` it goes on from what is there; after a change of the code use a new
folder (or `--fresh`).

It writes to `--out`:

- `list.md`: the ranked list, the worst moments (where many things go wrong in
  one second: one cause often sets off ten checks), then the flow of the game
  beside the NBA's
- `moments.tsv`: every moment of every fault (part, ms, game clock, men)
- `pics/FAULT.png`: the five worst of the top of the list, as stick figures
- `bugs.json`, `games/`, `rec/` (the recordings, 12 MB a stretch)

## Did my fix help?

```
# the eight stretches with the most of it, 2 minutes
node tools/court3d-bugs/find.ts --base /tmp/bugs --out /tmp/after --parts walks_with_ball:8
# all of them, 13 minutes: did it break something else?
node tools/court3d-bugs/find.ts --base /tmp/bugs --out /tmp/after
```

`--base` plays the same games and sets both side by side over the same
stretches; **better** and **WORSE** are changes beyond luck. (The stretches with
the most of a fault, staged anew by any change, have less of it by luck alone:
the last word is the whole run.)

What each of several pushes changed, a column a run (each run with the first as
its `--base`):

```
python3 tools/court3d-bugs/steps.py "before=/tmp/bugs" "c234a1f=/tmp/run2" ...
```

College games: `--seed 9001 --games 2` (seeds from 9000 on are played by the
college rules, by lesser men, on a college floor). The NBA's column is still the
NBA's.

Only the ranking again, after changing a detector: `python3
tools/court3d-bugs/bugs.py --out /tmp/bugs` (10 s). More of one fault, drawn:
`python3 tools/court3d-bugs/draw.py --out /tmp/bugs --bug NAME --n 8 --every 1`
(`--every 1`: spread over all of them, not the worst), or one moment: `--at
1201_30:4560650 --men 14`, `--mp4` for a clip.

## Only where everybody is

`paths.ts` (bundled as the others are, see `bundle.ts`): the middle of every
man's weight ten times a second, a second or two a part. For how hard men of each
weight start, stop and turn beside the NBA's; each man's weight is among his
ratings in the games from `simGames.test.ts`.

## Only the game clock

A tenth of the time: nobody is drawn, only the clocks are read (play the games with
`simGames.test.ts` first). How often a game the clock creeps or hurries with the
ball live, and between which lines. Take the last parts of a game with the others:
most of what is left is there.

```
node -e "import('./tools/court3d-bugs/bundle.ts').then((b) => b.bundle('tools/court3d-bugs/clocks.ts', '/tmp/clocks.mjs'))"
node /tmp/clocks.mjs /tmp/bugs/games/real_1201.json /tmp/clk/1201.jsonl 1,9,17,25,33,43
python3 tools/court3d-bugs/clocks.py /tmp/clk
```

## What it looks at

- `detect.py`: moments that could not happen, or would not, on every joint and
  the ball 60 times a second: jumps, the ball, sense, bodies, contact, whistles,
  rules, the clock.
- `around.py`: the three officials, the broadcast's camera on a computer
  and on a phone (is the ball in the picture, does it lurch), free throws, throw-ins, and whether what is seen is
  what the play-by-play says.
- `beside.py`: the benches, the coaches, the officials' bodies and those working
  the game, 20 times a second: snaps, whips round, gone in a frame, on the floor
  in play, floating, two in one place, players running through them.
- `sense.py`: decisions, asked of real tracking too: open at the rim and no
  shot, a man nobody guards, running in circles, long heaves with time left.
- `loose.py`: the ball loose and down on the floor: who runs at it, how long nobody
  does, and how many NBA men would have from where ours stand.
- `../court3d-tape/scan/scan.py`: its detectors that real tracking can be asked
  too; only what ours do more often than the NBA counts.
- `nba.py`: every possession by how it began (after a make, a defensive board, a
  steal, a throw-in): seconds to half court and to the shot, speeds, spacing, how
  close the defense is, passes, how long a man keeps the ball, how hard he pushes
  off with it. Averages over everything hide what is off.

Real ones to hold against: `nba.json` (21 SportVU games; `nba.py --real DIR`
makes it anew when a measure changes) and `real.json` (33 minutes of men read
off film; `film.py DATA.pkl`).

`backward_sprint` in there is not that film's: two of them in 33 minutes said
nothing (39 a game). A whole game's broadcast, hips read 24,494 times
(`../court3d-facing`), says what part of their time over 13 ft/s men go with their
hips more than 75 degrees off it: 3.6% at our mix of paces, the misread ones taken
off, ours 2.1%. So 140 a game: put it back after a new `film.py`.

## The ranking

Score = a game, in the viewer's eye (near the ball 1, farther less, in a sped-up
stretch 0), beyond what real men and games do, times how bad it looks (1 to 5:
.3, 1, 3, 9, 20). `owners.json` in the project's files says who is on what.

## Adding a detector

A function with `@bug(...)` over it in `detect.py`, yielding `(frame, [men],
note, how bad this one is)`. Then **look at what it flags** (`draw.py --every
1`): half of the first 46 flagged something real men do too. What fooled them:

- the referee holds the ball at free throws; nobody's hands are on it
- a runner's foot is down at .11 ft, on the ball of his foot, not at 0
- `referee.ts` looks at the planned feet; a learned man's steps are his own
- a man over on his side has one hip above the other: which way they face turns
  round in a frame, he does not
- a man going down onto his hands is bent double, as he should be
- a blocked shot never gets to a rim: he did jump at something
- the first frames after a cut are the recorder's own start, not the game's
- the sides change ends at half time: whatever is asked of the engine outside
  `withEndsAt` has every second half back to front (the officials at the wrong
  basket, the camera off the ball)
- a look round the building is a picture of its own: the officials change places
  while nobody sees it (left out of the recording since)
- a board at his own end, or a throw-in after a make, is not a layup passed up:
  ask which rim his team goes at
- a ball out of bounds may be called the wrong way on purpose (a coach's
  challenge turns it round): go by the line, not the whistle; and the man who
  has it first after it is often of the other side, tossing it to the official
- running on after the whistle: at 57 stops of the clock in real tracking 2 men
  a stop still go 12 ft/s 2.2 s later, ours .8 (the check is gone)
- the man who takes a make out of the net may walk with it, the clock running on
- an average by seconds into the possession mixes throw-ins and breaks: split by
  how it began
- feet, crossed shins and quick turns read off film are noisier than ours: film
  clears a detector of gliding, sprinting backward and snapping, not of those
