# The whole possession at once (`public/img/possessions/whole.bin`)

One small network (3 million weights, a byte each) lays a whole possession: where all
ten men go and who has the ball, together, from where they are to the shot the game
has. How it plays is in `court3d/learned/README.md`, "The whole possession"; how the
game runs it, `learned/whole.ts`. Here is what its file is made from:

- `whole.c`, `build.sh`: its sums, as WebAssembly. They go into the file, before the
  weights: a change here is a new file, never a new program for old weights.
- `wm.py`: the network, what it is told, what it is taught by at first (a play blurred
  by some noise, and out of it the play again).
- `prior.py`: the plainest men there are, whose random ways are that noise.
- `adv.py`, `sums.py`: how it learns to do it in three passes: by a judge that is
  taught at the same time to tell its plays from the NBA's, and by what the NBA's come
  to in all, two seconds by two seconds.
- `export.py`: the weights as `whole.c` wants them, and the file.
- `tell.py`: the test. A program sees 2 s of ten dots and says whose they are, the
  NBA's or ours, from the same starts to the same shots (50 in 100: it can't tell).

The tracking it is taught on (SportVU, 2015-16: 631 games, 185,000 stretches of play)
never goes into the repo; how it is read, and the program that teaches on it (`trunk`,
its own sums, for a machine with no graphics card):
`/mnt/project-files/threads/pbp-to-3d/build`.
