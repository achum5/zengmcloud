# The five of a defense, a step at a time (`court3d/learned/guardStep.ts`, `helpStep.ts`)

Two small networks say where each defender goes over his next .2 s: the man on the ball,
and the other four. Round a pass each goes over from the step he would take with the ball
the thrower's to the one with it the catcher's, at a moment of his own (`takesIn.ts`), and
both are told that it is about to go or has just gone. This folder teaches them, all
three together, from NBA tracking.

1. Tracked games as `.npz`: `../court3d-glass/README.md`, step 1 (105 games). They never go
   into the repo.
2. `stretches.py nba.npz games/*.npz`: every half-court stretch, 1.8 million moments.
3. Our own possessions, played by the engine, one JSON a file: for each
   `{off, sh, foul, h, xy, mu}` (who attacks, who shoots, who holds it, where all ten are and
   whom each has, every tenth), then `stretches.py ours.npz played/*.json`.
4. `learn.py nba.npz ours.npz 460 out.pt`: on from what the game has, about 8 minutes on
   three cores. Learned by position against NBA offenses, and by how NBA men stand and move
   all in all on both. `WOP`, `WT`, `WL`, `WU`, `WD`, `ANCH` weigh what is asked of them.
5. `put.py out.pt`, play the possessions again, `check.py nba.npz ours.npz`.

What a defender sees is worked out in `steps.py` and again, in the same order, in the
engine: change both. numpy, scipy, torch.

**Go by whole possessions played again, not by the loss.** The first round had the
closeouts right and left the way in open 8.9% of the time instead of 6.9 (NBA 6.2):
whatever isn't asked for goes wrong.
