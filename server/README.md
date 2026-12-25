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
and calls `POST /start/{room}` with the server's key and the hash of its own,
which makes it the commissioner's (`src/worker/core/sync/serverStart.ts`). From
then on nobody's device sims it, nor may one before. It ends with
`POST /end/{room}`, for the commissioner or the server's owner only.
Leagues from before this are as they were: a league mate's device sims those.

**Whatever changes the league is asked for.** No device writes it. A button's
worker call (`src/worker/core/sync/callInServerLeague.ts`) goes to the server as
an order, `calls.ts` makes the same call here, and what it did comes back as the
league's next version. `serverCalls.ts` beside it says who may ask for each call
there is: a GM, a mod, a co-commissioner, nobody, or that it's only the device's
own business. One it doesn't list is a co-commissioner's. The room's rules
(`rules.ts`) hold every device to it: once a room has a server they take nothing
of the league from one, only orders and what is on GMs' screens (chat, a game
being watched).

**Who is who** (`people.ts`, and `src/common/leaguePeople.ts` for the parts
there are and who may change whose). Everybody comes in by the same link, with a
name, and watches. A part is a team (its GM, or an assistant, who sees what the
GM does and changes nothing), a level (commissioner, co-commissioner, mod), or
both. It's given by somebody above it, in one of two ways: to a device, by the
ID it shows, or with a password for whoever types it in first. Two people with
one name have two IDs.

- A device is known by a key it makes for itself and sends with everything it
  asks for. The server keeps the key's hash, and does a GM's call for the team
  that device's person has, whatever else the call says, if it's a move that
  team can make (`moves.ts`).
- The ID comes from the device's Firebase account, and the server works it out
  itself: what a device writes about itself decides nothing.
- A password works once, for seven days. The room holds only its hash, made
  with the server's own key. Five wrong ones, and a device's next ten minutes of them are turned
  away unread.
- Whoever has a part adds a device of theirs with a password as well, and signs
  the others out.
- The server's own name is a password too. It makes its owner's device a
  commissioner's, so a league whose commissioner lost their only device isn't
  lost.

`control/gms` has the list, for everybody to read: names, teams, levels and IDs,
no keys. A device without a part may write one order, in one place, every two
seconds (`rules.ts`: to say its name or a password), so a league can have any
number of people watching and none of them can flood it.

A trade with another GM's team is an offer until that GM proposes the same one
(`src/worker/core/trade/offers.ts`).

**Commissioners.** Their devices show everything the device in charge of simming
would (`src/worker/core/sync/leagueServer.ts`), a mod's what keeps the league
moving. A sim of many days (`commissioner.ts`) is saved a day at a time, with
GMs' moves in between, and goes on with every device closed. Any other device is
a league mate's, as with somebody else in charge of simming.

**Games to watch**, a GM's own or any a commissioner picks, are played here too
(`actions.liveGame`), and watched on the device from what the league then has of
them (`src/worker/core/sync/gameOnServer.ts`).

**Ready-ups.** Once every team has readied up for what is next (a pick, a day
of free agency, the next part of the season, a stop), the server does it, as
one of their devices would have. Any device calls it for that.

**Time limits** (`steps.ts`). With auto play on, whatever the league waits for
its GMs with has an end time as well: a ready-up, a playoff game of a GM's own,
a day of free agency, a pick (below). Then it goes on without whoever isn't there, and
the game decides for them (`src/worker/core/sync/absentGms.ts`): their own
boards first, then as it does for a computer's team. It also puts a roster
right that is too big or too small for a game. An empty limit is none: the
league waits.

- Two things in a row without a look at the game or a move, and a GM is Away
  (a draft is one thing, however many picks they have in it). Nobody waits for
  them until they do something in the league again. Whoever goes on a trip can
  say so themselves, on the Multiplayer page.
- More time gives what is being waited for its time once again.
- A sim that a commissioner starts themselves waits for no time limit.

The commissioners and mods set the limits on the Auto Play Scheduler page.

**Draft night** goes by the league's own settings (League Settings, Draft;
`src/common/draftTimes.ts`), which mods may change too, all of the draft's
included (`src/common/modSettings.ts`): what the lottery and the draft wait for
(a time of day, everybody being ready, or a commissioner or mod), how long a
pick has, by round, the hours that clock runs, what becomes of a pick whose time
is up, the seconds a pick takes for the computer, and whether there are trades
meanwhile. A fantasy draft goes by the same ones.

- `draftClock.ts` works out when it all is due. A lottery or draft at a time of
  day is never within twelve hours of what came before it. With auto play off
  there are no clocks: a set time then waits for everybody instead.
- A clock that stands still (paused, or out of its hours) keeps what was used of
  it. A setting changed meanwhile counts from then on.
- Every GM has a board of prospects (`src/worker/core/sync/draftBoard.ts`), kept
  in the room as the ones for free agents are. The game picks from it for them,
  and as it does for a computer's team where there's none left on it.
- A skipped pick is its GM's to make at any time, and comes up once more after
  all of the others.
- The lottery is held here, and `control/lotteryReveal` has every device draw it
  pick by pick at the same moment. News of it waits for the end of that.
- A GM is told that their pick is close, as many picks away as they set on the
  Multiplayer page (`src/common/gmAlerts.ts`, kept with the person), and that
  they are on the clock: on their phones, in their team's post in Discord, and
  there by name if they gave their Discord user ID. What the draft has gone past
  by the time it's sent isn't.
- Whoever runs the draft can pause it, give more time, pick for a team and take
  the last pick back, which pauses it.

**Free agency** (`src/worker/core/sync/faSettle.ts`) is by the GMs' boards alone,
and so is anybody without a team in the season: nobody signs him at once.

- A board is a ranking, with what each is offered above his normal price (up to
  half again, never past the max contract) and how many of them to sign at most
  (left empty, as many as there are open roster spots).
- All boards are settled at once: as each day of free agency begins, one player
  a team, and before each day's games in the season. A day that then can't be
  played settles only the boards changed since.
- Who gets a player several are after is drawn (`faDraw.ts`). A team's points are
  his mood toward it, and one for every 5% it pays above his normal price; above
  2 points each counts half; its share is 1.5 to the power of that
  (`src/common/faOffers.ts`). A team that loses goes after its next one, also
  where another has him in hand, so it is always best to rank them as one wants
  them.
- Everybody sees the odds and the roll of whoever was drawn for, and nothing of
  the rest of a board. The boards are in `private/boards`, and each team's in
  `boards/{tid}` too, which only that team's own devices can read.
- A GM who is Away and ranked nobody gets free agents as a computer's team does.

**Trades.** An offer to another GM ends after three days, or with trades for the
season (`src/worker/core/trade/offers.ts`). Commissioners and co-commissioners
can take a trade back without God Mode, for as long as everything in it is still
where it went (`src/worker/core/trade/revertTrade.ts`).

**News** (`news.ts`) is made as the league is played and sent once that is
saved: to a GM's phone what is about their own team and what the league waits
for them to do, to the league's Discord everything. News of a game that is
still being shown waits for its end.

- Phones (`push.ts`) get it by standard Web Push, straight from the browsers'
  own services, which costs nothing. A device subscribes to the server's own
  public key (worked out from its key, and in `control/authority` for everybody
  to read) and sends the address it gets as an order. Only the services' own
  addresses are taken: the server calls nobody else's on a device's word.
- Discord gets it through a webhook that a commissioner or co-commissioner
  pastes in on the Multiplayer page.

The addresses and the webhook are in `leagues/{room}/private`, which no rule
lets any device read or write.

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

**A rewind** takes the league back to one, for a commissioner or co-commissioner. The league as it
is is saved first. Then what differs is the league's next versions, like
anything else that happens to it, so devices follow it as they follow a sim, and
another rewind, to the save from just before, undoes it. Every device is told
who did it. People, their parts and passwords, and the auto play stay as they are: whoever
was let go since doesn't come back with it.

Each device keeps a few saves of its own as well
(`src/worker/core/sync/deviceSaves.ts`), for its GM to open as a league of their
own whatever becomes of this one.

- `host.ts`: what a wake-up does. Everything about the room goes through its
  `Room`: `google.ts` on Google, one in memory in the tests.
- `league.ts`: the copy in memory. `calls.ts`: does what an order asks for.
  `moves.ts`: which of them a GM may make. `people.ts`: who is who.
  `commissioner.ts`: long sims. `saves.ts`: saves. `autoPlay.ts`: what is due,
  and when the next thing is. `steps.ts`: how long anybody is waited for.
  `draftClock.ts`: the same for the draft.
  `news.ts`: who is told what. `push.ts`: notifications on phones.
- `builds.ts`: the game's updates. Each deploy of the site has this server's
  newest build beside it (`tools/build/buildServer.ts`). After a wake-up a
  server looks for one, and the next to start (`start.ts`) runs it. One that
  doesn't get through a wake-up is given up for the one before.
- `rules.ts`: the project's database rules. `putRules.ts`: puts them on, once
  an update has newer ones.
- `watch.ts`: starts the guard, and tells it that the server is getting on.
- `index.ts`: the web server. `callers.ts`: who may wake it. `key.ts`: keys,
  their hashes and IDs. `settings.ts`: what the setup tells it. `shims.ts`: what
  the worker expects of a browser.
- `trial/`: puts it on a Google project made for trying it, as the setup would,
  and runs made-up leagues there. How to start it:
  `.github/workflows/server-trial.yml`.

```
node server/build.ts                    # build/server: what a deploy has of it
npx vitest run --project basketball server/
npx tsc -p server/tsconfig.json --noEmit | grep '^server'
```
