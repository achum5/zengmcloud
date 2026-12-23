# Listening to a 3D game's sound

Renders the sound of a real staged game through the game's own scorer and
engine (`court3d/sound/`) into a wav, with no page and no 3D.

1. A real game's play-by-play: see `tools/court3d-tape/realGames.test.ts`.
2. Stage it (about 15 s for three parts):

   ```
   SOUND_GAME=/tmp/games/real_11.json SOUND_PARTS=0,1,2 SOUND_TL=/tmp/tl.bin \
   	npx vitest run --project basketball tools/court3d-sound/stage.test.ts
   ```

   `SOUND_PARTS=-2,-1` for its last two; `SOUND_TITLE=1` makes it game seven of
   the finals, the trophy given on the floor after it.

3. Render a stretch of it, from the repo's root (90 s takes about 10 s):

   ```
   node tools/court3d-sound/listen.mjs /tmp/tl.bin 60 90 /tmp/out.wav all,crowd,floor,music
   ```

   One wav a stem: `all`, `crowd`, `floor`, `music`, `voices`, `acts` (the floor
   without its voices), or a slot's own name (`squeak`, `whistle`...). `SOUND_ERA=organ` for an old barn,
   `SOUND_ARENA="Fenway Hall"` for a building's own horn, records and echo.
   `SOUND_ADD=horn@10,fall@20` puts a sound in on top at 10 s.

It says how long the render took (the sound's cost, to compare a change by) and
how much is held decoded.

`echo/`: how the echo files were made. `mkhall.py` makes the arena's and the old
hall's: a gap, then a wash. The gym's: `arena.py gym` follows rays through its
shape, `mkecho.py` turns what comes back into a sound file. Both print how loud
it is to be (`gain` in `sound/bank.ts`).
