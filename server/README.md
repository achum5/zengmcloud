# A league's own server

Runs an online league with nobody's device on: the game's own worker, in Node.
It sleeps until a GM's device or a timer wakes it (`POST /wake/{room}`), brings
its copy of the league up to date, plays whatever is due (moves in the order
they were sent, games at their tips, the day's end), saves it all as the
room's next versions, and asks for its next wake-up before it goes back to
sleep. If it goes down at any point, the next one carries on from the last
save.

Not in use yet: no league has one, and nothing in the game sends moves to it.
It has run on Google with made-up leagues only (`trial/`).

- `host.ts`: what a wake-up does. Everything about the room goes through its
  `Room`: `google.ts` on Google, one in memory in the tests.
- `league.ts`: the copy in memory. `orders.ts`: the moves a GM can send.
  `autoPlay.ts`: what is due, and when the next thing is.
- `callers.ts`: who may wake it. `index.ts`: the web server. `shims.ts`: what
  the worker expects of a browser.
- `trial/`: puts it on a Google project made for trying it and runs made-up
  leagues there. How to start it: `.github/workflows/server-trial.yml`.

```
node server/build.ts                    # build/server: one file, its data, a Dockerfile
npx vitest run --project basketball server/
npx tsc -p server/tsconfig.json --noEmit | grep '^server'
```
