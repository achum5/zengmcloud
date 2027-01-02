# The whole possession at once (`public/img/possessions/whole.bin`)

One small network (3 million weights, a byte each) lays a whole possession: where all
ten men go and who has the ball, together, from where they are to the shot the game
has. How it plays is in `court3d/learned/README.md`, "The whole possession"; how the
game runs it, `learned/whole.ts`. Here is what its file is made from:

- `whole.c`, `build.sh`: its sums, as WebAssembly. They go into the file, before the
  weights: a change here is a new file, never a new program for old weights. With
  `plain.h` the same sums one at a time, for browsers without four at once
  (`whole-plain.wasm`): new with every change to `whole.c`, and the same plays to the
  bit as the other (`bits.mjs`).
- `ball.h` (`balls.py`; its costs: `touches.py`, looked at with `passes.py`): who has
  the ball, one man or nobody, as the likeliest way it goes round for a ball that goes
  as the NBA's go, out of what the network says of each man at each moment. The same in
  the game and in the teaching. What a touch costs goes by how long it is; what a pass
  costs by how far it goes and by how near a defender is to the way of it (without
  that, 16 in 100 went 30 ft or more where the NBA's 5 do, and four times as many went
  by a defender's chest) - and on whose half of the way he is: a man with a defender in
  front of him is thrown to far less often than one is thrown to past the thrower's own
  (one cost for both, and 5 in 100 went by a defender within 2 ft near the catcher, the
  NBA's 2.4); all fitted so that whole plays come out with the NBA's:
  **after any change of the network, fit it again** (3 minutes).
  (`LATE` went from the fitted 1.81 to 1.21 after that by hand, as the game's passes
  over a defender stay up longer since: `overRoom` in `learned/overTop.ts`.)
  WHERE THE GAME SAYS who has it (the realistic sim decides every pass: each man who
  had it and when), the first pass is shown that, and from then on it goes round in
  that order (`told`), each of them getting it when the men and the lanes are best for
  it about then (`SAYS`). Who it goes to is settled, so he waits for an open lane:
  men by the way, feet and the briefest touches cost a few times as much as where
  the ball picks who it goes to (`PAST`, `FARS`, `BRIEF`). Passes with a defender
  within 3 ft of their second half, in staged games: 15% before that, 7% with it,
  7% not told, 6% in the NBA; touches of .2 s, 7% told or not.
  Teaching it on told plays for a quarter of an hour made it move less like the NBA,
  told or not: left as it was.
- `wm.py`: the network, what it is told, what it is taught by at first (a play blurred
  by some noise, and out of it the play again).
- `prior.py`: the plainest men there are, whose random ways are that noise.
- `adv.py`: how it learns to do it in four passes: by a judge that is taught at the
  same time to tell its plays from the NBA's. Who has the ball is settled by the
  second pass, and the men are laid round the ball as it goes.
- `sums.py`: what the NBA's plays come to, which ours are held to: two seconds by two
  seconds, and each man and his guard apart for a catch, a dribble, a cut, far from the
  ball. `fisher.py`: the one line that tells the two apart best, worked out, not taught.
  Both hold each beginning to its own: off a board, a steal, a basket, a dead ball, by
  how long ago it was; the shooter once it has left his hand; the man who throws it in;
  the shooter and the man on him as he lets go, by what kind of shot it is (`lets`); two
  men going by each other between one moment and the next (`by`).
- `aside.py` (`fitaside.py`, `past.py`, `putas.py`): after the last pass, two men about
  to go through each other step round each other: how far, for how long and which of
  them more, out of how near they would come, how fast, mates or not, and who has the
  ball. About a hundred weights of its own, fitted on what the network plays till men
  come as near to each other at speed as the NBA's do, and no nearer. **After any
  change of the network, fit it again** (five minutes), and put it in with `putas.py`.
- `whom.py`: whom each guards as it begins, by where they are and what they play,
  beside whom he comes to have.
- `export.py`, `bin.py`: the weights as `whole.c` wants them, and the file. `mean.py`:
  the middle of several networks, better than each of them; `startof.py`: teaching
  gone on with from there.

Tests (50 in 100: nobody can tell; the same starts and the same shots as the NBA's):

- `tell.py`: a program sees 2 s of ten dots and says whose they are.
- `rocket.py`: the same by one that nobody told what to look at.
- `fair.py`: the NBA's own plays put through the very same steps first.
- `tellraw.py`: possessions begun as our own games begin them.
- `phases.py`: all of the time the clock runs, part by part: the first seconds off a
  board, a steal, a basket, a dead ball, the last two of a shot and of a loose ball.
- `tellfull.py`: the same of our whole games, as the picture has them.
- `aftnet.py`, `throwin.py`, `atboard.py`: how the shooter goes on, from where it is
  thrown in, who is how near whoever gets the rebound.
- `cross.py`: every time two men go past each other, how near and how fast, beside the
  NBA's from the same starts; `nearg.py`: the same of our whole games.
- `tellmix.py`: our whole games, as the picture has them, by the same kinds of shots.

What teaching it taught us: judges' word is late, so small steps and a long average, or
it circles the best there is; sums in all can be right while the same sums apart are
not (`two` in `sums.py`); sums looked at over too few plays sit at their own noise
(`BE`, `HZ`); look at each pass by itself, begun from a real play with
its noise on it (`FROM=2 fair.py`): what is wrong is often one pass's doing; and ask
whether that pass can do it at all. Each pass moves a man about as far as the noise it
takes off: two men who met in the third could not step round each other in the last,
whatever they were taught, and 2,500 steps of teaching changed nothing. Hence `aside.py`.

The tracking it is taught on (SportVU, 2015-16: 631 games, 185,000 stretches of play)
never goes into the repo; how it is read, and the program that teaches on it (`trunk`,
its own sums, for a machine with no graphics card):
`/mnt/project-files/threads/pbp-to-3d/build`.
