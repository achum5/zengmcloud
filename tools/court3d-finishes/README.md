# Finishes at the rim, from film

`public/img/moves/finishes.bin` is made of two files here (joint numbers only,
no film):

- `film.bin`: layups and dunks measured off film, fitted to our body by the
  bake itself.
- `whole.json.gz`: layups fitted whole, from the last steps to back on the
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
