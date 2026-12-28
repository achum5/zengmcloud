# After a shot (`court3d/glassGoes.ts`)

How each man but the shooter goes as a shot goes up, from up to a second before it
leaves the hand to three seconds after: a small network of his pushes, learned from
NBA tracking. This folder makes its numbers, `glassGoes.data.ts`.

1. Tracked games as `.npz`: `../court3d-tape/nba/README.md` says where the public
   logs are, `../court3d-tape/scan/real2npz.py` unpacks one. (Every sixth of the
   636 there is what it is fitted on, 105 games.) They never go into the repo.
2. `shots.py GAME.npz shots/` for each: every shot, about 135 a game.
3. `SHOTS=shots fit.py mate 480 mate.pt`, and `off`, `on`: the shooter's men, theirs,
   and theirs on the shooter. Each on one core. (`shooter`, from .2 to .8 s after it left his
   hand, is there too, not used yet: he goes by `afterShot.ts`.)
4. `SHOTS=shots check.py mate mate.pt 10 6 0`: on four games kept out of it, begun
   1 s, 0.6 s and 0 s before it leaves the hand.
5. `export.py ../../src/ui/views/LiveGame/court3d/glassGoes.data.ts mate.pt off.pt on.pt`

What he sees is worked out in `sees.py` and again, in the same order, in
`glassGoes.ts`: change both. numpy, scipy, torch, py7zr.
