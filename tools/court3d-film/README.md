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

## The jump shot and the free throw every man learned (`shotform.py`)

`shotform.py` learns one jump shot from 37 filmed ones and one free throw from 14 NBA
men's tracked at the line, each the middle of them and the ways men most differ from it
(12, and 8). Of our 48 men 34 have ONE real man's jumper, whole, the other 14 three
quarters of one and some of another; every free throw is one tracked man's. (A man half
way between several is nobody.) It writes `court3d/shotForm.data.ts` (22 KB),
`shotForm.ts` reads it and `jumpers.ts` lays it as an act's keys: how high he goes, where
he goes and the ball stay the game's.

`shots2.npz` is the shots as numbers (project files, `threads/jump-shots/`, with what
made it): every shot on one clock - the ball leaving his fingers, his dip - a left-hander
turned round, and the arms as the way each upper arm and forearm points, not as angles.
`python shotform.py shots2.npz ../../src/ui/views/LiveGame/court3d/shotForm.data.ts`,
then oxfmt.

- The readers' men are narrower across the shoulders than ours: `on_our_body` puts our
  man's hands where the real one's were, his elbows bent just the same.
- Nobody's angles are ours (`from_upright`): every reader has a man's hips, knees and
  shoulders inside him somewhere else. How far he is from how that reader has him stood
  straight up is what counts, the film's and the tracked free throws' both. (The film's
  told by the tracked men's angles as they were, everybody fell back as he shot.)
- His weight is over his feet while they are on the floor (`moves/overFeet.ts`, laid on in
  `jumpers.ts`): no camera tells where his feet are under him to half a foot.
- The ball leaves a hand still going up (`gone_rising`): some releases are read a
  picture or two late.
- His shoulder goes up with his arm (`Pose.girdle`), 4 inches, and his arm is only as long
  as it is: shoulder over hips 1.93 ft, wrist over shoulder 1.71, tracked men's 1.92 and
  1.74. The ball leaves off the pads of his fingers (`OFF_PADS`), as high as the NBA's.
- Film doesn't tell wrists, fingers, toes and the other hand coming off the ball: by hand,
  in `jumpers.ts`, and the guide hand in `poses.ts`.
- `LIMITS` and `ODD` keep out a badly read one. Look at them after a change, from the
  side and from the front, in a real play.

## Before a new one goes in

- The judge (project files, `judge/`): a small net shown a real man and one of
  ours, both drawn by the game's own body, asked which is real. Held-out men
  only: half the film in the library, the other half to judge by. 50% is
  guessing; the hand-made steps before this scored 89, this 69.
- `film/film.test.ts`, `stepsKept.test.ts`, `sameGame.test.ts` ("another
  browser"), `tools/court3d-tape/sameEngines.ts`, and the phone memory line
  (`tools/court3d-memory`).
