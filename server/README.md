# A league's own server

Runs an online league with nobody's device on: the game's own worker, in Node.
It sleeps until a GM's device or a timer wakes it (`POST /wake/{room}`), brings
its copy of the league up to date, plays whatever is due (moves in the order
they were sent, games at their tips, the day's end), saves it all as the
room's next versions, and asks for its next wake-up before it goes back to
sleep. If it goes down at any point, the next one carries on from the last
save.

It belongs to whoever's leagues they are, in a Google project of their own, one
server for all of them. Nobody else has anything to run or look after for it:
it takes the game's updates in from the site by itself (`builds.ts`), as a
browser does.

**Setting it up** is one line in Google's own terminal, from New League
(`public/multiplayer_setup.py`): the project's database and rules, the server,
its timer and a bucket for its copies, each made only if it isn't there yet. No
image is built or kept: the service runs Node's own, with `start.ts` as its
command, which gets the server's build from the site. It ends with a name to
type into the game: the project's, and the key without which nobody can start
leagues on it.

**A league starts** when the device it was made on has put its copy in the room
and calls `POST /start/{room}` with the server's key and the commissioners'
(`src/worker/core/sync/serverStart.ts`). From then on nobody's device sims it,
nor may one before. It ends with `POST /end/{room}`, for a commissioner or the server's owner only.
Leagues from before this are as they were: a league mate's device sims those.

**Whatever changes the league is asked for.** No device writes it. A button's
worker call (`src/worker/core/sync/callInServerLeague.ts`) goes to the server as
an order, `calls.ts` makes the same call here, and what it did comes back as the
league's next version. `serverCalls.ts` beside it says who may ask for each call
there is: a GM, a commissioner, nobody, or that it's only the device's own
business. One it doesn't list is a commissioner's. The room's rules
(`rules.ts`) hold every device to it: once a room has a server they take nothing
of the league from one, only orders and what is on GMs' screens (chat, a game
being watched).

**GMs.** A GM's device makes a key for their team as it takes it, and sends it
with everything it asks for. The server keeps its hash (`seats.ts`), and has a
GM's call done for the team the key opens, whatever else it says, if it's a move
that team can make (`moves.ts`). The key is in "Your link" on the Multiplayer
page, for the GM's other devices. A commissioner can let a team go. A trade with
another GM's team is an offer until that GM proposes the same one
(`src/worker/core/trade/offers.ts`).

**Commissioners.** A device that joined with the commissioners' link shows
everything the device in charge of simming would, and asks with the link's key
(`src/worker/core/sync/leagueServer.ts`). The room holds only the key's hash. A
sim of many days (`commissioner.ts`) is saved a day at a time, with GMs' moves
in between, and goes on with every device closed. Any other device is a league
mate's, as with somebody else in charge of simming.

**Games to watch**, a GM's own or any a commissioner picks, are played here too
(`actions.liveGame`), and watched on the device from what the league then has of
them (`src/worker/core/sync/gameOnServer.ts`).

**Ready-ups.** Once every team has readied up for what is next (a pick, a day
of free agency, the next part of the season, a stop), the server does it, as
one of their devices would have. Any device calls it for that.

**Its copy.** A full one of its own in Cloud Storage, renewed as versions pile
up. The devices keep another in the room, for whoever opens the league's link
(`src/worker/core/sync/roomKeeper.ts`), and let go of the versions before it: a
server that has slept through them goes on from that one. Once a day the server
renews both.

**What it may cost** its owner is held to a limit, $5 in any month, by the
server itself. A thread of its own (`guard.ts`) watches the one the game runs
in:

- a turn that gets nowhere for five minutes has the server brought down, and the
  next one goes on from the last save;
- every five minutes, and every quarter of an hour while the server is asleep, it reads
  what Google has counted of everything in the project (`usage.ts`) and works
  out what is left (`spending.ts`). A fifth of the limit can go at once, and the
  rest comes back bit by bit over the month;
- with nothing left, the server is shut (`keeper.ts`): GMs' devices are told till
  when, and Google turns calls away at the door for nothing. Where it's the
  database that costs, its rules are closed too. The league is as last saved.
  With enough left again, some hours later, it all opens by itself. Running the
  setup again opens it at once, with a new allowance.

Should all of that fail, the setup has given Google a limit of its own for the
server ($7, `add_limit`): over it, Google stops the server till the next month.
Google has no such limit for the database. What nothing here stops at once is a
flood of it by somebody with the league's link, between two of those looks.

**What its owner sees** of it, on the game's Multiplayer Server page, comes from
`POST /leagues` with the server's key: the leagues on it, and what this month
comes to so far, from the same counts and prices as the limit but with Google's
free part taken off (`billOf`). The key also ends any of them.

**Saves** (`saves.ts`). The league as it was when it came, every day it changed
(for a month), and at the end of every season (for good), in Cloud Storage,
where no device gets. `control/saves` has the list of them, and of rewinds, for
everybody to read. Nothing anybody can ask for deletes one: a league that has
ended leaves its own there for four weeks, and put online again it has them
back. A normal league's take a few hundred MB after years, of the 5 GB that are
free.

**A rewind** takes the league back to one, for a commissioner. The league as it
is is saved first. Then what differs is the league's next versions, like
anything else that happens to it, so devices follow it as they follow a sim, and
another rewind, to the save from just before, undoes it. Every device is told
who did it. GMs' teams and keys and the auto play stay as they are.

Each device keeps a few saves of its own as well
(`src/worker/core/sync/deviceSaves.ts`), for its GM to open as a league of their
own whatever becomes of this one.

- `host.ts`: what a wake-up does. Everything about the room goes through its
  `Room`: `google.ts` on Google, one in memory in the tests.
- `league.ts`: the copy in memory. `calls.ts`: does what an order asks for.
  `moves.ts`: which of them a GM may make. `seats.ts`: whose team is whose.
  `commissioner.ts`: long sims. `saves.ts`: saves. `autoPlay.ts`: what is due, and when the next
  thing is.
- `builds.ts`: the game's updates. Each deploy of the site has this server's
  newest build beside it (`tools/build/buildServer.ts`). After a wake-up a
  server looks for one, and the next to start (`start.ts`) runs it. One that
  doesn't get through a wake-up is given up for the one before.
- `rules.ts`: the project's database rules. `putRules.ts`: puts them on, once
  an update has newer ones.
- `watch.ts`: starts the guard, and tells it that the server is getting on.
- `index.ts`: the web server. `callers.ts`: who may wake it. `key.ts`: the
  commissioner's key. `settings.ts`: what the setup tells it. `shims.ts`: what
  the worker expects of a browser.
- `trial/`: puts it on a Google project made for trying it, as the setup would,
  and runs made-up leagues there. How to start it:
  `.github/workflows/server-trial.yml`.

Not done: phone notifications and Discord posts from the server.

```
node server/build.ts                    # build/server: what a deploy has of it
npx vitest run --project basketball server/
npx tsc -p server/tsconfig.json --noEmit | grep '^server'
```
