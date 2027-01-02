# Finishes at the rim, from film

`public/img/moves/finishes.bin` is made of two files here (joint numbers only,
no film):

- `film.bin`: a man running another down to block it, measured off film and
  fitted to our body by the bake itself.
- `whole.json.gz`: layups and dunks fitted whole, from the last steps to back on the
  floor, the man's own lean, hips and neck and all (`whole: true` in
  `moves/finish.ts`). Rows of 28 numbers a frame (`SAYS`) and how he is turned.
  One of the same name takes the place of the one in `film.bin`.

Make it again: `BAKE_FINISHES=1 npx vitest run --project basketball
src/ui/views/LiveGame/court3d/moves/finishes.tool.test.ts`, then one more on
`FINISHES_URL`'s `?v=` in `moves/finish.ts`.

`whole.py` is how `whole.json.gz` came about: `in` writes the picked men's
joints for the fit, `out` turns the fit's angles into rows. It reads its film
numbers from outside this repo (paths at its top).

Which one a man plays (`finishFor`): both feet, or the one he goes up off, how
fast he comes in, how he turns, and above all how well its time from the floor
to the release matches his. Nothing about it is staged: every device picks the
same one when it draws him.

Putting one in: look at it beside its film at normal speed first, then on our
man in ten plays. Ones read off a single camera from behind or below lean back
further than the man did.

The dunks (22) were read off broadcast replays: each man's joints off every
frame, the camera's own turning and zoom taken out by what stands still behind
him, a slowed replay put back to real time by how fast he falls. Where a replay
stops before he is down, the rest of the way is another filmed man's. Each says
what he went up off (`feet`), how many hands threw it down (`hands`), when they
came off the rim (`marks.free`), the show in it if any (`show`: "pumped",
"swung") and how often men do it if not as often as the rest (`odds`). A dunk in
a game is made out of two of them (`dunkFor`): put a new one in and every dunk of
its kind can take after it.

The file holds them as they were read. Those read whole lean on the floor as that reader
has everybody lean: put right as the file is opened (`readRight`, `court3d/moves/reader.ts`).

Twenty-eight more were read off film in January 2027 (names `w1`-`w19`, `o30`-`o69`)
with a reader that gives the whole man on the court, so nothing is put right for them
(`sure`). `w`: out of best-of-the-year reels, nearly all of them `rare` (.03: three in
a hundred of the shots that would suit it, however few others do - its odds are its
share, not its weight beside the rest; one every two games or so). `o`: every finish of
ordinary games' highlights, the ones men go to all the time. One with a `sort`
(`reverse`, `float`, `roll`, `hook`) is played for that kind of shot only.

The learned body is told the filmed man's arms and how low he gets, a frame at a time
(`mover/men.ts` `doesAt`), and was taught to do each as that man did: a new film works
without teaching it again, but looks the better for it.
