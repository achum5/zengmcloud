# A league's own server

Runs an online league with nobody's device on: the game's own worker, in Node.
It sleeps until a GM's device or a timer wakes it (`POST /wake/{room}`), brings
its copy of the league up to date, plays whatever is due (moves in the order
they were sent, games at their tips, the day's end), saves it all as the
room's next versions, and asks for its next wake-up before it goes back to
sleep. If it goes down at any point, the next one carries on from the last
save.

It belongs to whoever's league it is, in a Google project of their own. Nobody
else has anything to run or look after for it: it takes the game's updates in
from the site by itself (`builds.ts`), as a browser does.

**Commissioners.** A device that joined with the commissioners' link shows
everything the device in charge of simming would, and what is pressed there
goes to the server as an order with the link's key
(`src/worker/core/sync/leagueServer.ts`), played by `commissioner.ts`. The room
holds only the key's hash. A sim of many days is saved a day at a time, with
GMs' moves in between, and goes on with every device closed. Any other device
is a league mate's, as with somebody else in charge of simming. A game a GM
plays on their own device is kept off by `control/simDay`, as between devices.

**Ready-ups.** Once every team has readied up for what is next (a pick, a day
of free agency, the next part of the season, a stop), the server does it, as
one of their devices would have. Any device calls it for that.

**Its copy.** A full one of its own in Cloud Storage, renewed as versions pile
up. The devices keep another in the room, for whoever opens the league's link
(`src/worker/core/sync/roomKeeper.ts`), and let go of the versions before it: a
server that has slept through them goes on from that one.

No league has one yet: it has run with made-up leagues only (`trial/`), and
there is no setting one up from the game. GMs' own moves still go straight to
the room.

- `host.ts`: what a wake-up does. Everything about the room goes through its
  `Room`: `google.ts` on Google, one in memory in the tests.
- `league.ts`: the copy in memory. `orders.ts`: the moves a GM can send.
  `commissioner.ts`: what a commissioner can have it do. `autoPlay.ts`: what is
  due, and when the next thing is.
- `builds.ts`: the game's updates. Each deploy of the site has this server's
  newest build beside it (`tools/build/buildServer.ts`). After a wake-up a
  server looks for one, and the next to start (`start.ts`) runs it. One that
  doesn't get through a wake-up is given up for the one before.
- `callers.ts`: who may wake it. `index.ts`: the web server. `shims.ts`: what
  the worker expects of a browser. `key.ts`: the commissioner's key.
- `trial/`: puts it on a Google project made for trying it and runs made-up
  leagues there. How to start it: `.github/workflows/server-trial.yml`. The
  room's rules a server needs are in `trial/rules.ts`.

Not done: phone notifications from the server.

```
node server/build.ts                    # build/server: one file, its data, a Dockerfile
npx vitest run --project basketball server/
npx tsc -p server/tsconfig.json --noEmit | grep '^server'
```
