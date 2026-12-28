# Football 3D game tape

Football's version of `tools/court3d-tape`: look through whole games the way
the 3D field plays them, instead of watching them. Three steps, all from the
repo root:

1. **Games.** Play some with the sim (the tests' own games, see
   `src/ui/views/LiveGame/field3d/testGames.ts`):

   ```
   GEN_DIR=/tmp/games GEN_SEEDS=7,23,24 npx vitest run --project football \
     tools/field3d-tape/realGames.football.test.ts
   ```

2. **Tape.** Every man's spot, facing and move and the ball, every 0.1 s,
   play by play, plus a list of what looks unnatural at real speed (jumping
   from spot to spot, a pace changing in one step, cornering at speed,
   spinning on the spot, running backward, sliding without stepping, walking
   or jogging too fast, standing stock still):

   ```
   TAPE_GAMES=/tmp/games/real_7.json,/tmp/games/real_23.json TAPE_DIR=/tmp/tape \
     npx vitest run --project football tools/field3d-tape/gameTape.football.test.ts
   ```

   `/tmp/tape/tape_real_7.txt` has the counts and every flag (play, time from
   the snap, what); `tape_real_7.json` is the whole tape. A seed (`23`) works
   as a game too. `TAPE_SPAN=pre|after|all` looks at the rest of each play
   instead of snap to whistle. `TAPE_NFL=1`: on the NFL's time, as the new 3D
   plays them (`field3d/nflTime.ts`), not as today's field does.

3. **Look.** Needs Python with Pillow.

   ```
   python3 tools/field3d-tape/sheet.py lurch /tmp/lurch.png /tmp/tape/tape_real_*.json
   python3 tools/field3d-tape/view.py /tmp/tape/tape_real_7.json 40 /tmp/p40.png
   ```

   `sheet.py` draws a small panel for every flag of one kind; `view.py` draws a
   whole play (or a stretch of it, times from the snap, and a man to follow)
   in 1.5 s panels.

4. **Variety.** How many different ways one kind of play comes out on the
   field, from the parts it is put together from - a run: the formation,
   the exchange, the hole, a cutback or not, a move to make a man miss,
   how it ended and how many brought him down; a catch: the drop, where
   the throw went and how high, how it was caught and how open he was,
   and the same ending - overall, every combination, and for each player
   how often he did it a way he had before:

   ```
   VARIETY_GAMES=/tmp/games/real_7.json,/tmp/games/real_23.json \
   VARIETY_LINE=run VARIETY_OUT=/tmp/variety_run.txt \
     npx vitest run --project football tools/field3d-tape/variety.football.test.ts
   ```

   `VARIETY_LINE=catch` for completed passes; `VARIETY_BY=throw,catch` also
   counts just how those parts go together.

5. **Beside the NFL.** The tapes against the NFL's own player tracking, both
   measured by the same lines: 320 numbers a list, worst first (how fast,
   how hard they start and stop, how soon off the ball, where each position
   is after 1, 2 and 3 s, spacing, the throw, the run). Needs pandas and
   pyarrow, and the tracking (see `../court3d-football/nfl-movement-targets.md`):

   ```
   python nflCompare.py NFL_DIR /tmp/compare.md /tmp/tape/tape_*.json
   ```

   Six games' tapes and a week of the NFL's: a minute and a half in all. The
   average at the top of it is the one number to bring down.

6. **Loose balls beside the NFL's.** Every fumble of some games (made to
   fumble 25 times as often) against the 31 of the NFL's week that somebody
   picks up: how long it is loose, how many men are how near when he has it
   and a second after, how quick they come. Six games: a minute.

   ```
   LOOSE_OUT=/tmp/loose.json LOOSE_SEEDS=301,302,303,304,305,306 \
     npx vitest run --project football tools/field3d-tape/looseBalls.football.test.ts
   python looseBalls.py NFL_DIR /tmp/loose.json
   ```

7. **Tackles beside the NFL's.** How long the men who bring him down are on
   him before he goes, how he slows, which side of him they are:

   ```
   TACKLES_OUT=/tmp/tackles.json TACKLES_SEEDS=7,23 \
     npx vitest run --project football tools/field3d-tape/tackles.football.test.ts
   python tackles.py NFL_DIR /tmp/tackles.json
   ```

   `TACKLES_KICKS=1`: those of kick and punt returns instead (the NFL's are
   still those of its runs and passes, all its tracking has).

8. **Which way they face.** `facing/teach.py` teaches the way a man faces as he
   goes from the same tracking (`field3d/nflFacing.data.ts`), and says how far
   off real men it is on plays kept back. Needs torch too:

   ```
   python facing/teach.py NFL_DIR ../../src/ui/views/LiveGame/field3d/nflFacing.data.ts
   ```

`PLAYS.md` takes the lines one at a time: their parts, how many ways each
comes out today, and what is next.
