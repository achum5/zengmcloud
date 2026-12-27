# The film library (`public/img/moves/motion.bin`)

Real NBA men, read off game film as joints: with no ball in their hands (14
minutes), on the dribble, holding it, taking jump shots, catching passes and
throwing them (8 minutes), 15 frames a second. `court3d/film/library.ts` reads it,
`choose.ts` picks each man's chain of stretches, `chain.ts` puts it on his way,
`passes.ts` picks whose arms he throws and catches each pass with.
The film itself is never in it, and no man's name.

The tools that make it, the joints they start from and the judge that scores
the outcome are in the project's files, `threads/film-movement/` (see the
README there): they need the film reader's own models, which are not in here.
In order:

1. `fit3d` joints, 30 a second, a man's stretch at a time, in feet on the floor.
2. `poses`: the game's own body asked for the pose nearest each frame.
3. `flights.py`: which passes there are, told by the ball's whole flight from one
   man's hands to another's - then every one looked at by eye (`flsheet.py`,
   `looked.json`): four in ten were none.
4. `bake.py`: each frame's pose, feet and way, half as many frames, and the few
   directions (`W`) that say most of how a path goes and of how one frame sits
   next to another, each its own mirror image or the opposite of it.
5. `price.py`: what each frame costs to go by (`dear`), learned over real games'
   paths until the film is used as evenly as it was filmed. Without it a few
   stretches carry everybody, and that is what gives them away.
6. `jlib.ts`, `nojolt.py`: film where a foot, a knee or a hand jolts as no man's
   does (the reader took one leg for the other, say) left out. A pass whose film
   is cut there, or that he throws up off the floor, goes in once more by itself
   for his arms alone (group 255: no chain goes over to it).
7. `pack.py`: the file. A four-byte length, the head as JSON (`FilmHead`), then
   `say` (a byte, going round: so many `say` off its `mid`), `foot`, `low` (two
   bytes each, all the low ones first), `f`, `q` (one byte, going round), each a column of changes from frame to frame, then
   `down`, each frame's group and `dear`, a byte each, and with the ball `beat`,
   `spot` (two) and `face`. Gzipped.

What he does with the ball is in `down`'s upper half (`BALL` in `library.ts`),
how far on in it he is in `beat`: from the floor to the floor again on the
dribble, from 10 frames before he lets go to 6 after on a jump shot or a pass
(before it is in his hands, on a catch). The game asks for a frame with both the
same, and the film is bent a little in time so that the moment is his.

On a pass or a catch `spot` is how fast he goes (a quarter of a foot a second)
and three times how high his hands are (half feet) plus which hand it is (0 his
left, 1 both, 2 his right), and `face` how far round from the way he faces it
goes, or comes from.

A step is a foot low and nearly still (`feat.py` `steps`, `missed`). On the run a
foot is down only four or five frames of 30 a second: count them after any
change - some 3 a second over 11 ft/s, never both feet up for over a quarter of
a second but in a jump.

How far his path goes each frame (`go`, forward and to his left) is in it too:
`chain.ts` (`givesOver`) has him go as the man on film did from moment to moment
and come back to the game's path over the next second, never more than inches off
it, so that his feet stay where the film put them.

Free throws (`free`, a beat every other frame: from .8 s before he lets go to
1.3 s after) are playoff men's off "Free Throw Open Data" (CC BY 4.0, credit in
`public/img/moves/CREDITS.txt`): `ftbake.py`. Each of ours has one film man's
form, the same every time (`evaluate.ts` `filmOwn`).

A jump for the ball in the air (`up`) or for a board (`board`) counts from
leaving the floor to landing (`men2.py`; which are boards is told by eye,
`leapsare.json`). One cut short is none of it either.

A jump shot cut short is none of it (`nojolt.py`): he would go over to another
man's form halfway up.

`pick.ts` does `choose.ts`'s sums; `pick.wat` does the same ones eight at a time.
After changing either: `wat2wasm pick.wat -o pick.wasm` (wabt), its base64 into
`pick.wasm.ts`, and `pick.test.ts` (the very same choices from both).

A new library is a new `?v=` in `film/load.ts` - and, read another way than the
one before, a new name: a page still open on the build before asks for its own.
(`joints.bin` is that one's: gone with the next.) Games staged before it was in
are staged again: it is part of what a game is made of.

## Whole shots (`takes`)

Thirty-six jump shots off a catch or a handoff, each one man's from the run into
it to his first steps after, in the library whole (`FilmTake` in `film/takes.ts`:
its frames, and at what frame the ball gets to him, is on the floor, is held, he
leaves the floor, it leaves his hand, he lands). With them his path and the way he
faces at each frame, off where he lets go with the hoop straight ahead, in feet on
a typical man's legs: smoothed as `bake.py` smooths them, or his feet slide.

`wholeTakes` has a man of ours who shoots off a catch go one of them through, his
path and time set down so that the game's catch and shot are his. Whether one fits
is `FITS`; a shot no take comes near goes on as before. `film/takes.test.ts` says
how many find one. To add some: whole on film (nothing hidden, no foot sliding),
catch and release told by eye. Missing most: one dribble let go 1.2 to 1.5 s after
the catch, 8 to 13 feet to the side or going back, and a quick catch (.5 s) while
still going back to the line.

## A real man's move as an act (`filmed.py`)

The movement with no film setting plays an act as keys: how a man has his joints at
so many moments of it (`ANIMS` in `poses.ts`). `filmed.py LIST.json` writes one
man's move out of the library as those keys' numbers (`court3d/*.data.ts`, about 1
KB a move, read by `filmed.ts`): his trunk, hips, legs, arms and neck, 15 a second,
and which way he faces. Where he goes, his steps, how high he jumps and the ball stay
the game's; it is staged, eased and drawn as a hand-made act, for as little.

A list says what file it writes and, for each move, its frames (`film`) or whole take
(`take`), what happens at which (`at`), and `mirror` for a left-hander, turned into a
right-hander. `shots.json` is the jump shots and free throws (`jumpers.ts`: who has
which, when each part of it is, his wrists, which film doesn't tell). To add one:

- Its elbows checked through it (`filmedKeys` puts a key half way where an arm goes
  round): an arm that crosses his chest goes the wrong way about.
- The ball in front of his head as he has it set, and going up till it is gone
  (`jumpShot.test.ts`).
- Looked at from the side and from the front in a real play, not by itself.

## Before a new one goes in

- The judge (project files, `judge/`): a small net shown a real man and one of
  ours, both drawn by the game's own body, asked which is real. Held-out men
  only: half the film in the library, the other half to judge by. 50% is
  guessing; the hand-made steps before this scored 89, this 69.
- `film/film.test.ts`, `stepsKept.test.ts`, `sameGame.test.ts` ("another
  browser"), `tools/court3d-tape/sameEngines.ts`, and the phone memory line
  (`tools/court3d-memory`).
