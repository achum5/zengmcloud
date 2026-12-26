# The film library (`public/img/moves/film.bin`)

Real NBA men, read off game film as joints: with no ball in their hands (14
minutes), on the dribble, holding it, taking jump shots, catching passes and
throwing them (6 minutes), 15 frames a second. `court3d/film/library.ts` reads it,
`choose.ts` picks each man's chain of stretches, `chain.ts` puts it on his way.
The film itself is never in it, and no man's name.

The tools that make it, the joints they start from and the judge that scores
the outcome are in the project's files, `threads/film-movement/` (see the
README there): they need the film reader's own models, which are not in here.
In order:

1. `fit3d` joints, 30 a second, a man's stretch at a time, in feet on the floor.
2. `poses`: the game's own body asked for the pose nearest each frame.
3. `bake.py`: each frame's pose, feet and way, half as many frames, and the few
   directions (`W`) that say most of how a path goes and of how one frame sits
   next to another, each its own mirror image or the opposite of it.
4. `price.py`: what each frame costs to go by (`dear`), learned over real games'
   paths until the film is used as evenly as it was filmed. Without it a few
   stretches carry everybody, and that is what gives them away.
5. `jlib.ts`, `nojolt.py`: film where a foot, a knee or a hand jolts as no man's
   does (the reader took one leg for the other, say) left out.
6. `pack.py`: the file. A four-byte length, the head as JSON (`FilmHead`), then
   `say`, `foot`, `low` (two bytes each, all the low ones first), `f`, `q` (one
   byte, going round), each a column of changes from frame to frame, then
   `down`, each frame's group and `dear`, a byte each, and with the ball `beat`,
   `spot` (two) and `face`. Gzipped.

What he does with the ball is in `down`'s upper half (`BALL` in `library.ts`),
how far on in it he is in `beat`: from the floor to the floor again on the
dribble, from 10 frames before he lets go to 6 after on a jump shot or a pass
(before it is in his hands, on a catch). The game asks for a frame with both the
same, and the film is bent a little in time so that the moment is his.

A step is a foot low and nearly still (`feat.py` `steps`, `missed`). On the run a
foot is down only four or five frames of 30 a second: count them after any
change - some 3 a second over 11 ft/s, never both feet up for over a quarter of
a second but in a jump.

A new library is a new `?v=` in `film/load.ts`. Games staged before it was in
are staged again: it is part of what a game is made of.

## Before a new one goes in

- The judge (project files, `judge/`): a small net shown a real man and one of
  ours, both drawn by the game's own body, asked which is real. Held-out men
  only: half the film in the library, the other half to judge by. 50% is
  guessing; the hand-made steps before this scored 89, this 69.
- `film/film.test.ts`, `stepsKept.test.ts`, `sameGame.test.ts` ("another
  browser"), `tools/court3d-tape/sameEngines.ts`, and the phone memory line
  (`tools/court3d-memory`).
