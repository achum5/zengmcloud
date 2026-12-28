# Which way a man without the ball faces (`court3d/facing.ts`)

Watching the ball or turned to go, how far off it, and how likely each: a small
network, learned from a whole championship game's broadcast. This folder makes its
numbers, `facing.data.ts`.

1. The film, read into rows: a man at a moment (3.75 a second), feet and ft/s, the
   middle of the floor (0, 0), x to a rim, y to the left of that. No film and no
   rows go into the repo; how it was read is in the project's own folder.
2. `learn.py ROWS.npy 60 24 NET.pt` (a minute on two cores): prints how unlikely the
   rows it was taught are to it, and those of the plays kept out of it.
3. `export.py NET.pt ../../src/ui/views/LiveGame/court3d/facing.data.ts`, then
   `npx oxfmt` on it.

A row:

|        |                                                                     |
| ------ | ------------------------------------------------------------------- |
| 0      | 1 of the ball's side, 0 a defender                                  |
| 1      | 1 has the ball (left out)                                           |
| 2, 3   | where he is                                                         |
| 4, 5   | how he goes, over .27 s before and after                            |
| 6, 7   | the ball (a shot's: on the line to the rim, and the rim after that) |
| 8, 9   | his man, or who has him (nan: nobody seen)                          |
| 10     | the ball held 0, passed 1, shot 2, off the rim and nobody's yet 3   |
| 11     | how long since it was shot, s (-1)                                  |
| 12     | which way his hips are, radians                                     |
| 13     | the rim's x, 41.75 or -41.75                                        |
| 14, 15 | how he goes over the next .8 s                                      |
| 16     | which play                                                          |

A broadcast loses the floor when it swings with a fast break, so plays on the run
are fewer in the rows than in a game. To tell whether ours face right, don't compare
shares by pace with the film's: put the network on tracked games
(`../court3d-tape/nba/README.md`) and compare in the same spots. There, a defender
going 9 to 11 ft/s goes backward .34 of the time, on that film .14.

What he sees is worked out in `learn.py` (`sees`) and again, in the same order, in
`facing.ts`: change both. numpy, torch.
