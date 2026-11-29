# The test floor

Ten men who each see, decide and move for themselves, instead of following a
laid script. It is the first step of the movement rebuild (Alex picked "see
and decide", 2026-11-28). Nothing in the game uses it yet. It plays one ball
screen at a time from a real NBA possession's start, so the two can be drawn
side by side and measured the same way.

## How it works

Every tenth of a second, each man on his own beat:

1. **Sees** (`world.ts`, `sees`). He sees the other men as they were his
   reaction time ago (0.2 s), carried on the way they were going. Men outside
   his eyes (105 degrees either side of where he faces, or more than 6 ft
   away) are remembered where he last saw them. Everybody watches the ball.
2. **Decides** (`offense.ts`, `defense.ts`). He decides from his part in the
   play and what he sees. The handler, the screener, the spacers, the man on
   the ball, the help and the drop big each have their own reads.
3. **Moves** (`body.ts`). His body goes where his head sends him, within real
   limits on speeding up, slowing down, turning and sliding. He steps round
   men in his way, and nobody passes through anybody.

**The coach** (`coach.ts`) takes the engine's word on how the possession
ends: who shoots, what kind of shot, when, whether it goes in, and who
passed it to him. It turns that into each man's part. The man with the ball
looks for the pull-up or the drive, or for the pass to the roller, the
popper, a shooter or a cutter. The screener rolls or pops. A man cuts. The
coach then picks the tempo (when the screener sets off) by playing the
possession through dry a few times. The shot then comes on the engine's
tick, from a spot that is plainly that shot: a 2 inside the line, a 3 behind
it. A shot asked sooner than the play can get there is reported (`soonest`),
so the possession can be started earlier.

The numbers come from real tracking (four 2015-16 games, half court). The
comments next to each constant say what it was measured from.

## Running it

A start comes from a real game's tracking: everyone's spot and pace, who has
the ball, who screens, who guards whom, and which way the play goes.

```
FLOOR_START=/dir/start.json FLOOR_OUT=/dir/floor.json [FLOOR_SEED=1] \
  npx vitest run --project basketball tools/court3d-tape/floor.test.ts
```

Add `FLOOR_RESULT='{"t":6,"shooter":101145,"kind":"mid","made":true}'` to
have the coach play it to that result. This writes a game tape.
`tools/court3d-tape/nba/draw.py video tape …` draws it top-down the same way
as a real possession.

## Next

Alex judged the free floor on film (2026-11-29: it looks like basketball).

1. The rest of the playbook (post-ups, off-ball screens, turnovers, fouls,
   rebounds), then transition.
2. Into the game behind a switch, and the script and its patches go.
