// OVER THE SCREEN OR UNDER IT. The man on the ball a ball screen is set on
// goes over it - on the ball's side of the screener, on the handler's hip -
// or under it, round the rim side of him, giving the handler the shot to
// stay in front of him. Which, NBA men chose by the man with it: the worse
// a shooter from three he was, the more they went under (the 21 games the
// 3D game is measured against, the action labeller: 34 in 100 with a
// handler under 45 from three, 28 at 45-60, 22 at 60-75, 20 at 75+).
//
// Under = the man on the ball 2 ft or more nearer the rim than the
// screener at some tenth while within 6 ft of him, from 0.3 s before the
// trigger (engine.ts SCR_ON) to 1.5 s after - the action labeller's test.
//
// AS IT COMES, FROM WHERE HE IS. Drawn once from the handler's shooting
// and his distance from the rim, whatever the two men's places, a man the
// screener came at from above - a mate running down through him, a man
// closing out from the paint as it was set - was drawn to go over as
// often as any, and could not: already 2 ft past the screener, he was
// under it by the test before his side of it could keep him anywhere
// (drawn over, labelled under 24 in 100; drawn under, 60), and how far a
// shooter the man with it was made almost no odds (labelled 36, 34, 32 in
// 100 by the bins above). NBA men chose with the screen on them: 0.6 s
// before it, 2 ft or more past the screener, 60 in 100 went under; above
// him by a foot or more, 24 - and within each, the worse the shooter, the
// more under (68 to 51, 29 to 21). So the man it is on is drawn his own
// share of the odds (0..1) when the screen is planned or a mate comes on
// him, and goes under it if it is under the odds NBA men had where he
// is as his side of it starts to count (SCREEN_SIDE.lead before it is set;
// a mate coming on him unplanned, as he comes; a screen set unplanned, as
// it is set): ROUTE_B[tau] - a logistic, ROUTE_TAU[tau] tenths before the
// trigger, on the handler's three-point rating less 50 in tens, his
// distance from the rim less 25 in fives, and the man's depth past the
// screener (his distance from the rim less the screener's, held to
// ROUTE_G) and its square. 78 SportVU games of 2015-16 (6,754 screens),
// the 21 held out: 0.36 / 0.31 / 0.27 / 0.24 by the bins above (NBA 0.38 /
// 0.33 / 0.28 / 0.30, at this trigger).
// 8 whole games, the labeller: gone under 36 / 23 / 26 / 33 in 100 by the
// bins above -> 47 / 27 / 25 / 20 (NBA 34 / 28 / 22 / 20); in replays of
// 1,700 windows, drawn over and labelled under 25 -> 16 in 100, drawn under
// and labelled under 62 -> 70; the man with it's room on his man through
// it -0.46 -> -0.27 ft (NBA +0.55).

// Once drawn, he is kept to his side of the screener while within `near`
// ft of him, from `lead` tenths before it is to be set (unplanned: as far
// off in tenths as the mate is in feet): how much nearer the rim than the
// screener he is (his distance from it less the screener's) no more than
// SIDE_OVER - going over - or no less than SIDE_UNDER - going under - each
// tenth from the trigger, `w` in logits a foot squared as the other bands;
// and round the man with it as NBA men who went his way were (onBall.ts
// ON_BALL_SCR_OVER / _UNDER).
//
// SIDE_OVER / SIDE_UNDER: 179 SportVU games (15,952 screens), each tenth
// from 1 s before the trigger to 1.5 s after while within 6 ft of the
// screener - the 80th percentile of those who went over, the median of
// those who went under (held only to their 20th, ours drawn to go under
// stayed as shallow as the rest). NBA men going over were no deeper than
// level with the screener's hip from the trigger on; ours held only to 2 ft
// deeper went under 52 in 100 by the labeller's test.

// (Tenths from the trigger; and for each [1, tp, rim, depth, depth^2].)
export const ROUTE_TAU = [-10, -8, -6, -4, -2, 0];
// prettier-ignore
export const ROUTE_B: number[][] = [
	[-0.945, -0.172, 0.141, 0.227, 0.04],
	[-0.998, -0.179, 0.163, 0.279, 0.055],
	[-1.074, -0.186, 0.174, 0.373, 0.086],
	[-1.112, -0.181, 0.178, 0.56, 0.146],
	[-0.909, -0.15, 0.199, 0.867, 0.225],
	[-0.485, -0.104, 0.171, 1.028, 0.179],
];
export const ROUTE_G = [-4, 2.5];

export const SCREEN_SIDE = { near: 6, w: 16, lead: 10 };
// (Tenths -10 .. 15 from the trigger.)
export const SIDE_T0 = -10;
// prettier-ignore
export const SIDE_OVER = [
	2.2, 2.0, 1.8, 1.5, 1.1, 0.7, 0.3, 0.0, -0.2, -0.4, -0.5, -0.5, -0.4,
	-0.4, -0.3, -0.2, -0.1, -0.0, 0.0, 0.0, 0.1, 0.1, 0.2, 0.3, 0.4, 0.5,
];
// prettier-ignore
export const SIDE_UNDER = [
	0.9, 0.8, 0.5, 0.4, 0.2, 0.0, -0.1, 0.0, 0.1, 0.2, 0.4, 0.5, 0.7, 0.9, 1.0,
	1.2, 1.4, 1.5, 1.6, 1.8, 1.9, 2.0, 2.1, 2.2, 2.2, 2.3,
];
// (His bound `tau` tenths from the trigger, going over or under.)
export const sideAt = (tau: number, under: boolean): number => {
	const xs = under ? SIDE_UNDER : SIDE_OVER;
	const i = Math.max(0, Math.min(xs.length - 1, Math.round(tau) - SIDE_T0));
	return xs[i]!;
};

// The odds he goes under it: `tau` tenths from the trigger, the man with
// it rated `tp` from three (or not rated: as a 50), `rim` ft from the rim,
// him `g` ft deeper past the screener.
export const underOdds = (
	tp: number | undefined,
	rim: number,
	g: number,
	tau: number,
): number => {
	const x = Math.max(ROUTE_G[0]!, Math.min(ROUTE_G[1]!, g));
	const z = (b: number[]) =>
		b[0]! +
		(tp === undefined || !Number.isFinite(tp) ? 0 : (b[1]! * (tp - 50)) / 10) +
		(b[2]! * (rim - 25)) / 5 +
		b[3]! * x +
		b[4]! * x * x;
	const n = ROUTE_TAU.length;
	let k = 0;
	while (k < n - 2 && tau > ROUTE_TAU[k + 1]!) {
		k++;
	}
	const a = Math.max(
		0,
		Math.min(1, (tau - ROUTE_TAU[k]!) / (ROUTE_TAU[k + 1]! - ROUTE_TAU[k]!)),
	);
	const l = z(ROUTE_B[k]!) * (1 - a) + z(ROUTE_B[k + 1]!) * a;
	return 1 / (1 + Math.exp(-l));
};
