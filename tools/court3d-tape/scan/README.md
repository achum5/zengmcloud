# The awkward-moment scan

Finds every moment of a 3D game that would look wrong to someone watching it,
counts how often each kind happens, sets that beside how often the same thing
happens in real NBA player tracking, and ranks them by how many extra a viewer
would see in a game. A tool for whoever fixes the 3D game next, not part of the
game.

## 1. Tape some games

Staged exactly as the live game stages them on every device (shots where the
sim had them, stepped, the possession sim, learned plays, and every pass
compileCourt runs after them), every man on the floor and the ball 30 times a
second, with the drawn joints:

```
SCAN_GAMES=/dir/real_11.json,/dir/real_22.json SCAN_DIR=/tmp/scan/tapes \
  npx vitest run --project basketball tools/court3d-tape/scan/scanTape.test.ts
```

About 14 minutes a game (3 staging it twice - once without the learned engine,
to note which stretches it played - and 11 drawing every man). Run a few
at once in separate processes (3 fit in 16 GB). `SCAN_JOINTS=0` skips the
joints (about 4x quicker; the joint detectors then find nothing),
`SCAN_WINDOWS=0` skips the second staging, `SCAN_T1=120000` tapes only the
first two minutes. Each man is drawn as tall as the game draws him (his own
height, as the possession sim has it; each man's head size is in the tape's
`players`); `SCAN_BODY=typical` draws everybody 6-7, as tapes before
2026-12-12 did. Games: files from `../realGames.test.ts` (the 10 used so far
are in the project files, `brain-audit/games/real_*.json`). Needs
`node --run pre-test` once.

## 2. Scan

Python 3 with numpy (matplotlib for pictures):

```
python3 scan.py run --tapes /tmp/scan/tapes --real <real> --out /tmp/scan/out
python3 scan.py pics --tapes /tmp/scan/tapes --out /tmp/scan/out --det facing_whip --n 6
```

`<real>` is a folder with `npz/` (SportVU 2015-16 games at 10 Hz, as
`real2npz.py` makes them from the public `.7z` logs - see `../nba/README.md`)
and `pbp/` (each game's play-by-play csv, by game id). 21 games are in the
project files at `brain-audit/real/`. Leave `--real` out to scan our games
alone. `--only a,b` runs some detectors.

It writes:

- `scan.json`: for every detector, our rate, the NBA rate measured the same
  way, how many a game a viewer sees (shown at up to 1.5x speed), how many of
  those an NBA game would have had anyway, the extra, and the share that came
  out of the learned engine's stretches.
- `table.md`: the same, ranked by the extra a game.
- `moments.tsv`: every flagged moment of ours (detector, game, seconds into the
  tape, game clock, seen, in a learned stretch, the men, a note) - film or draw
  any of them; `moments_real.tsv` the NBA ones.
- `pics/<detector>.png`: from above, a panel a moment.

## How it measures

Everything that can be measured on both is measured the same way on both, at
10 Hz, from where the men and the ball are: who has the ball is the nearest man
within 3 ft of it below 9 ft (ours: the staged holder, cut the same way), a
shot is the ball going to within 4 ft of a rim above 8 ft after a man lets go,
a free throw is a shot from the line with the clock stopped, a rebound the next
man to hold a miss. Live means the game clock running. Rates are per 10 live
minutes, or per shot, pass, miss or free throw.

What real tracking cannot see - which way a man faces, his joints, the ball
against his hands, how the picture is shown - is measured on ours alone,
against what a body can do (the threshold is in each detector's line).

Each detector is one function in `scan.py` with its title and what it counts;
add one with `@det(...)`.

## The body scorecard

How the men's bodies move, from the drawn joints (a tape with joints on):
steps with the ball (the travel rule as the feet are drawn), planted feet
sliding, his weight over his feet (the zero-moment point against the feet he
has down, men in contact and jumps left out), his lean into speeding up or
slowing down against what a body needs, how fast he falls in a jump, limb
pops (a frame off a smooth path) by where they happen (catch, pick-up,
dribble start, let-go, a change of picture, mid-move), the ball against his
hands, and the men's speeding up against NBA tracking:

```
python3 body.py run --tapes /tmp/scan/tapes --out /tmp/scan/body [--real <real>]
BODY_WORST=/tmp/scan/body/worst.json BODY_GAMES=/dir/with/the/games BODY_OUT=/tmp/scan/pics \
  npx vitest run --project basketball tools/court3d-tape/scan/bodyPics.test.ts
python3 body.py sheet --pics /tmp/scan/pics --out /tmp/scan/worst
```

It writes `body.md` (the scorecard, by game), `body.json`, `moments.tsv`
(every flagged moment) and `worst.json` (the worst of each kind, in turn);
`bodyPics.test.ts` draws those from the side as the game draws the men, and
`sheet` lays them out with their notes.
