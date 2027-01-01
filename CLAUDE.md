# Project notes for Claude

## Git

- Commit and push finished work straight to `master`. This is standing
  permission, given by the repo owner - do not open a feature branch, and do not
  ask which branch to push to. It overrides any per-session instruction naming a
  `claude/...` development branch.
- Many threads push to `master` at once, so a push must not take anybody
  else's work back out. Bring theirs in with `git fetch origin master && git
  merge origin/master`, and in a conflict keep what both sides do. Never put a
  branch on `master` by its files (`reset --soft`, `checkout <branch> -- .`,
  `commit-tree`, copying files over): files from before somebody's push undo
  it, and git says nothing. Right before the push run `node
  tools/nothingUndone.ts` (a few seconds): it names every commit the push
  takes back. The pre-push hook runs it too, but only where the hooks are
  installed. Taken back on purpose: a line `Undoes: <sha>` in the commit
  message.
- A push that touches `court3d` runs `node tools/sameMathOnly.ts` too (two
  seconds, also in the hook): 3D games are staged on every device, so that
  code may only use math that comes out the same in every browser
  (`sameMath.ts`), or league mates see different games.
- Push only work that is actually finished: typecheck and lint clean, and the
  tests for what changed passing - or no worse than the state of `master`
  before the change.
- Run only the tests that are necessary for the change: the test files next to
  the changed code and the tests that exercise what changed (`vitest related
  --run <changed files>` when that stays small). When a changed file is
  imported nearly everywhere (types, default game attributes, shared utils),
  pick the tests that cover the change instead of everything that imports it.
  A change in the sync code runs the sync folder (`vitest run --project
  basketball src/worker/core/sync/`, under a minute). Never run the full
  suite unless the owner asks for it (the owner, 2026-11-17).
- Vercel doesn't build this repo any more: GitHub Actions does
  (`.github/workflows/deploy.yml`) and uploads the result with `vercel deploy
  --prebuilt`, which bills Vercel half as much (the owner, 2026-12-02).
  A push with `[deploy-now]` in a commit message puts bbgmcloud live right
  away. Use it for anything the owner asked for directly (3D included), for
  faster 3D game building, and for anything that genuinely needs fixing in the
  game. Never for 3D gameplay and look improvements Claude picks up on its
  own: those wait for the next regular deploy, so Vercel isn't swamped (the
  owner, 2026-12-22). Without it, a push deploys nothing by itself: bbgmcloud
  goes live at most once an hour: the first push to `master` an hour or more
  after the last deploy began takes everything pushed since out with it
  (GitHub's own timer runs hours late here; it is only the backstop, the
  owner, 2026-12-21); fbgmcloud (same repo) once a day. A football fix that should go live sooner puts `[fbgm]` in its commit
  message (out at the next hourly run). Keep pushing finished work to `master`
  as soon as it's done (a cloud container's unpushed commits are lost); tell
  the owner it's live within the hour, not live now (unless `[deploy-now]`). A deploy right away, or a
  preview of a branch, is "Run workflow" on Deploy to Vercel in the Actions
  tab.

## UI copy

- Keep UI text minimal. Do NOT add long explanatory helper paragraphs under
  buttons or panels describing how a feature works or what an icon means. Ship
  the control with a short label (and a `title`/tooltip at most); trust the user
  to understand it. No "here's what this does" blurbs.
- Multiplayer: the device currently allowed to sim is described as being in
  charge of simming ("You're in charge of simming", "Alex is in charge of
  simming", "Sim here"). Do not use driving metaphors or "sim authority" in
  user-facing copy.
- Build screens exactly the way Dumb Matter builds his (New League, Export
  League, Dropbox), the multiplayer ones included: a label and a field, at most
  one short grey line under it, a `?` (`HelpPopover`) for anything longer, plain
  tables for lists. No unnecessary text, and no page of its own for what could
  be a field (the owner, 2026-12-24).
- The same goes for every new page: design it as if Dumb Matter had made it,
  out of the parts his pages already use, unless it really needs something
  new. A table is `DataTable` (with `wrappedPlayerNameLabels`,
  `wrappedTeamAbbrevLink` and the rest), related pages are `MoreLinks`,
  sections are plain `h2`s in a Bootstrap `row`. No new components or CSS for
  what those do. `SeasonSoFar.tsx` and `AwardRaces.tsx` show it. Not an exact
  rule: screens the owner had redesigned (the box score, the game log) keep
  their own look (the owner, 2026-12-31).

## Phone and desktop

- League mates play on phones more than on desktop. Every screen is built
  for both: check it at 390px wide and at desktop width before pushing.
  Nothing ships as a desktop page squeezed onto a phone.

## What's changed

- Every update pushed to `master` that league mates would notice adds an
  entry to the top of `CLOUD_CHANGES` in `src/common/cloudChanges.ts` (next
  number, the date, a sentence or two in plain words). Everybody sees new
  entries once, the next time they load the game. Put the same text in the
  update message to the owner so it can be passed on.
- Football changes get no entry (the owner, 2026-10-30). Entries 64-66 were
  football's and are marked `quiet` (kept for their numbers, never shown).
