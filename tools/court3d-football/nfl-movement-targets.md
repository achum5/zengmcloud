# NFL movement targets

The real numbers football movement is graded against, so "3D averages out to NFL
level" has a yardstick for football the way the NBA numbers give one for
basketball. Measured from real NFL player tracking (the league's Big Data Bowl
release): all 22 players and the ball at 10 Hz, 1,952 plays, week 1 of 2022.
The tracking itself and how to read it: `/mnt/project-files/threads/fbgm-3d/nfl-tracking/`.

Engine units are **feet** (`geometry.ts`: `YD = 3 ft`); tracking is in yards, so
every figure here is already converted to ft and ft/s to compare against
`action.ts` directly.

## Top running speed, ft/s (peak per player per play)

| Role |  p50 |  p90 |  p99 | fastest |           `action.ts` TOP |
| ---- | ---: | ---: | ---: | ------: | ------------------------: |
| WR   | 19.5 | 25.1 | 28.9 |    35.4 |                 30 (X, Z) |
| CB   | 16.1 | 23.1 | 27.8 |    38.4 |                        30 |
| RB   | 17.0 | 22.8 | 27.2 |    31.0 |                        29 |
| TE   | 15.9 | 22.1 | 26.0 |    29.2 |                      26.5 |
| QB   | 11.0 | 17.8 | 26.3 |    30.1 |                      24.5 |
| DL   | 12.0 | 17.6 | 22.5 |    28.2 | DE 25 / DT 22.5 / NT 21.5 |
| OL   |  9.6 | 14.2 | 19.3 |    24.0 |      (none -> default 20) |

`TOP` is a role's base; `Actor` scales it by the player's speed rating
(`this.top = topOf(role) * speed`), so a fast player passes the base and the
burners' 35-38 ft/s are reachable. The table holds up: no role's base is more
than a step off the real p90-p99, and OL at the 20 ft/s default matches the
NFL OL p99 (a pulling guard) with room to spare.

## Acceleration, ft/s^2

Real peak per play: p50 ~12, p90 ~18, p99 ~24 (ignoring tracking spikes).
Engine: `RAMP_ACCEL = 18` (= NFL p90), `STOP_ACCEL = 20`, `CUT_LAT`/`BEND_LAT = 50`
(lateral, in a plant). Inside the real range as limits - but every man goes at
his limit every time, and harder (`RELEASE_ACCEL`, `RAMP_HARD`, `STOP_HARD`):
see below for what the plays come to.

## Get-off: snap to moving (> 1 yd/s), seconds, median

|   OL |   DL |   WR |   RB |   CB |
| ---: | ---: | ---: | ---: | ---: |
| 0.40 | 0.40 | 0.50 | 0.60 | 0.80 |

**Gap.** The men front vs back get off in a clear order (linemen fire first,
corners read then react). The engine ramps every man's first stretch the same
way (`pace.ts` FIRST_MS/FIRST_MOST); the order has to come from the director's
timeline, not one constant. This is a learned-movement target, not a knob.

## Turning, deg/s

- Travel direction, while moving: p50 18, p90 62, p99 151, p99.9 **271**.
  So the way a man is _going_ almost never swings faster than ~270 deg/s.
- Facing (where the body points): p50 14, p99 224, p99.9 **804** (a whip of the
  shoulders off the snap).

`evaluate.ts` eases facing over `TURN_MS` for the shared engine, but a football
man's facing can be forced through `st.faces` (`gridiron.ts` gridironState),
which is where the old "linemen spinning 500 deg/s after the throw" came from:
500 deg/s is far past the real travel-direction limit of ~270. A learned mover
should keep travel-direction turns under ~270 deg/s and reserve the faster
swings for facing alone.

## Spacing at the snap

Nearest neighbour among the 22 men: mean 3.2 yd (9.5 ft), including the tight
offensive-line cluster. A grading check for formations and alignment.

## Our plays beside theirs (2026-12-27)

729 of our plays (six test games) and 1,860 of the NFL's, measured alike by
`../field3d-tape/nflCompare.py`. `off`: 0 the same spread of numbers, 1 nothing in
common. The average of 321 numbers: 0.41 off as the plays are laid out (today's
live field), **0.18 off on the NFL's time** (`field3d/nflTime.ts`, the new 3D
only; line-ups from `nflSpots.ts`); one half of the NFL's plays against the other: 0.04. Medians:

| What                                              |       NFL | As laid out | On its time |
| ------------------------------------------------- | --------: | ----------: | ----------: |
| Pass rusher's hardest start / stop, ft/s^2        |    12 / 8 |     26 / 27 |     16 / 13 |
| Receiver's hardest start, ft/s^2                  |        17 |          24 |          18 |
| Run blocker's hardest start / stop, ft/s^2        |     9 / 6 |     17 / 18 |     13 / 12 |
| Cornerback a foot off his spot, on a run, s       |       0.8 |         0.4 |         0.7 |
| Receiver up the field a second in, pass / run, ft | 4.6 / 3.0 |   8.2 / 7.3 |   3.7 / 3.5 |
| Corner's running sideways on, pass, %             |        32 | almost none |          23 |
| Safety's running sideways on, pass, %             |        24 | almost none |          20 |
| Ball carrier over the line, s                     |       2.6 |         2.0 |         2.6 |
| Ball carrier's top speed, ft/s                    |      17.5 |        23.6 |        18.7 |
| Snap to the end of a run / a pass, s              | 4.3 / 5.0 |   2.9 / 4.1 |   4.0 / 4.8 |
| Snap to throw, s                                  |       2.6 |         2.2 |         2.5 |
| Quarterback's depth at the throw, ft              |      21.7 |        17.9 |        20.8 |

Since 2026-12-28 which way a man faces as he goes is learned from their tracking
(`field3d/nflFacing.ts`), and the men in the open move by themselves
(`field3d/nflMover.ts`, `../court3d-mover/README.md`). What is left: men stop
harder on passes than theirs (a corner's hardest 14 ft/s^2, theirs 9), a back on a
run never goes sideways on (12% of his running), blockers dropping back do it too
square - and men a little too near each other: three seconds into a run the
nearest man is 5.4 ft off (4.4 before 2026-12-28; the NFL's 6.1), into a pass 7.4
(6.8; 8.3).

On passes since 2026-12-28 (NFL / before /
now): quarterback under center 17 / 48 / 26%, tackles back after 2.5 s 16.5 /
10.7 / 14.7 ft, linebackers' depth after 2 s 16.7 / 21.9 / 16.8 ft, a back kept
in to block 14 / 31 / 20%, rushers still on a blocker a second after the throw
1 / 3 / 1, safeties back from where they lined up at the throw 11.9 / 6.6 /
11.9 ft.
