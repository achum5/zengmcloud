# The mover (`public/img/moves/mover.bin`)

A small network that has learned from real men's film how a man
moves: told where the game has him go, which way he means to face, where the
ball and the hoop are, whether he is the one guarding the ball, and how he stood
just before, it makes his whole body, his feet planted. He is told as well where
a hand of his is to be and at what moment (a shot to contest): the run, the leap,
the reach and the landing are his own. With the ball he is told that he has it, on
his dribble or in both hands, how it goes, and - the same way - where his hand has
it at the top of the bounce nearest each moment; the ball itself, and the hand
while it is on it, stay the game's (`evaluate.ts` `handsHeld`). Nothing of it is a clip: every stride is
made there and then.
`court3d/mover/` runs it; who moves by himself and when is `men.ts`.

What is in here is what the game is built from:

- `mover.c`, `build.sh`: its sums, as WebAssembly, written into
  `court3d/mover/mover.wasm.ts`. Run `build.sh` after changing `mover.c`
  (clang and wasm-ld).
- `export.py`: a taught network (`.pt`) as `mover.bin`, ungzipped: a four-byte
  length, the head as JSON (its size, what its numbers are measured in, how long
  each part is), then the parts, a byte a number times the part's `one`, or four
  bytes where that is 0. The head's `guards`, `reaches` and `handles` say it has
  learned the man on the ball, the hand up at a shot and the man with the ball
  (`export.py NET.pt OUT.bin guards reaches handles`): without them the game keeps
  its own men there. Gzip it, and raise the `v` in `load.ts`.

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
high; guarding it is being within 11 ft of him and in front of him, less than 80
degrees off his line to the basket (`men.ts` onBallIn).

**Football's** (`public/img/moves/moverFootball.bin`, `field3d/nflMover.ts`) is
the same small one, taught on from basketball's by the same big one, on ways out
of the NFL's own tracking and our own plays'. Its lessons are in
`threads/fbgm-3d/learned-movement/` (README there). One thing in them the big one
does not know by itself: a defender playing the pass backs off, slides and waits
bent low, as measured on NFL film. He is told apart by the last number of what a
man is told (`Game.guards`).

No man's name, and no film, is in any of it.
