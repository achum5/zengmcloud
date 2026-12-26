// A MAN SETTLES: he goes on much as he is going, a little easier, unless
// something makes him change - and the harder the change, the less likely.
//
// The mover was fitted one decision at a time, on men going as NBA men went.
// Playing on from its own, each start a little too quick and each stop a
// little too hard, it never came to rest: going 4 to 8 ft/s a defender was,
// 0.4 s on, 2.1 ft/s off what he had been, give or take, where NBA ones were
// 1.8, and one nearly still was on his way again too soon. So all five kept
// shifting through a set half court - 4.55 ft/s, NBA men 4.12; over 14 ft/s
// 1.1% of the time (0.6); setting off or stopping at 12 ft/s/s or harder 14.5%
// (8.1) - with nothing any one of them was told to blame: with every pull off
// they did it as much. goOn.ts only keeps the very hardest changes out.
//
// So the change itself is what counts against a move: how far 0.4 s on it has
// him from where easing on would (STEADY_ON of the ground he would cover as he
// is going: NBA men off the ball covered 0.83 to 0.89 of it, the man on the
// ball 0.79 to 0.87), squared. Nothing says how fast he should go or where:
// what he is told he still does, a little later and a little more smoothly.
//
// Fitted by playing 4 games' half courts over (11, 22, 33, 44), beside 81
// SportVU games of 2015-16, till as much of the time went at each pace, and
// as much of it in hard starts and stops, as theirs. STEADY_ON came out a
// little over what NBA men covered off the ball and a little under on it: it
// is what is asked, and the other pulls have their say too.

// THE OFFENSE TOO. Most of what had them start and stop too sharply was what
// they were told (engine askedOf: as he can do it); this is what the mover does
// by itself: a mate over 12 ft/s/s 8.0% of the time with it, 8.8 with a third of
// it, NBA mates 7.0. Men in a screen less of it (goOn.ts screenGives). Mates twice
// as much once they run to screens as hard as NBA men do (offScreen.ts RUN_IN)
// and keep to both sides of the floor (balance.ts): 8.4 to 7.9. And twice that
// again once they come in from half court for a man who throws it from nearer
// (oneWay.ts keyMost): 9.2 to 8.6, NBA mates 6.8 (2,102 trips replayed), as many
// screens, cuts and passes as before.

// (Off the ball, the man on the one with it, a mate, the man with it - how hard he
// who is to shoot, too: at a mate's he was late to his shot, and the man to
// contest it late to him - : how hard, and how much of going on.)
export const STEADY_W = [8, 8, 30, 8];
export const STEADY_ON = [0.85, 0.7, 0.95, 0.85];

// AND A MAN AT A RUN KEEPS HIS LINE. Going 5 ft/s or more both before and
// after, mates off the ball turned 45 degrees or more within half a second 2.4
// times a minute, NBA mates 1.9, and the man with it 4.9 to 4.2; going slower as
// often as theirs. A run has somewhere to get to: so the faster he goes, the
// more it counts against changing it, up to so many times as much more
// (STEADY_RUN) from RUN_FROM ft/s, all of it at RUN_ALL.
export const STEADY_RUN = [0, 0, 2.5, 4];
const RUN_FROM = 3;
const RUN_ALL = 6;
// (AND ONE STANDING STAYS, till something has him go: so many times as much
// more at a stand, none of it from STILL_TO ft/s on.)
export const STEADY_STILL = [0, 0, 3, 0];
const STILL_TO = 2;
export const steadyAt = (v: number, run: number, still: number): number =>
	1 +
	run * Math.max(0, Math.min(1, (v - RUN_FROM) / (RUN_ALL - RUN_FROM))) +
	still * Math.max(0, Math.min(1, STILL_TO - v));
// (And his run goes on: so much more of it at a run than STEADY_ON.)
export const STEADY_GOES = [0, 0, 0.03, 0];
export const runsOn = (v: number, more: number): number =>
	more * Math.max(0, Math.min(1, (v - RUN_FROM) / (RUN_ALL - RUN_FROM)));
