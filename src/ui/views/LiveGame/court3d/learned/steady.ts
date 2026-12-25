// A DEFENDER SETTLES: he goes on much as he is going, a little easier, unless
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

// (Off the ball, and the man on the one with it: how hard, and how much of
// going on.)
export const STEADY_W = [8, 8];
export const STEADY_ON = [0.85, 0.7];
