// OVER THE SCREEN OR UNDER IT. The man on the ball a ball screen is set on
// goes over it - on the ball's side of the screener, on the handler's hip -
// or under it, round the rim side of him, giving the handler the shot to
// stay in front of him. Which, NBA men chose by the man with it: the worse
// a shooter from three he was, the more they went under, and the nearer
// the rim it was set, the more. Ours went under 46 in 100 whoever had it
// (NBA 31), a 75 three-point shooter (31%) as often as a 30 (48%).
//
// 166 SportVU games of 2015-16 (the 6 the 3D game is measured against held
// out), at the engine's own trigger (engine.ts SCR_ON), 14,810 screens,
// each handler with his own 2016 ratings: under = the man on the ball 2 ft
// or more nearer the rim than the screener at some tenth while within 6 ft
// of him, from 0.3 s before the trigger to 1.5 s after (the action
// labeller's test). Gaussian kernels of 6 rating points and 2.5 ft.
//
// So as a screen is planned for the man with it, or a mate comes up on his
// man unplanned, or one is set unplanned (engine.ts screenSet), the man it
// is on goes under it at those odds, and from `lead` tenths before it is to
// be set (unplanned: as far off in tenths as the mate is in feet) is kept
// to his side of the screener while within `near` ft of him: how much nearer the rim than the
// screener he is (his distance from it less the screener's) no more than
// SIDE_OVER - going over - or no less than SIDE_UNDER - going under - each
// tenth from the trigger, `w` in logits a foot squared as the other bands;
// and round the man with it as NBA men who went his way were (onBall.ts
// ON_BALL_SCR_OVER / _UNDER).
//
// SIDE_OVER / SIDE_UNDER: the same 179 games (15,952 screens), each tenth
// from 1 s before the trigger to 1.5 s after while within 6 ft of the
// screener - the 80th percentile of those who went over, the median of
// those who went under (held only to their 20th, ours drawn to go under
// stayed as shallow as the rest). NBA men going over were no deeper than
// level with the screener's hip from the trigger on; ours held only to 2 ft
// deeper went under 52 in 100 by the labeller's test.

// (The handler's three-point rating; his distance from the rim, ft; the
// share that went under, UNDER[rim][tp].)
export const UNDER_TP = [30, 40, 50, 60, 70, 80];
export const UNDER_RIM = [16, 20, 24, 28, 32];
// prettier-ignore
export const UNDER: number[][] = [
	[0.501, 0.416, 0.38, 0.341, 0.31, 0.267],
	[0.483, 0.395, 0.343, 0.314, 0.295, 0.308],
	[0.393, 0.329, 0.301, 0.289, 0.276, 0.313],
	[0.332, 0.287, 0.272, 0.271, 0.268, 0.299],
	[0.344, 0.311, 0.279, 0.263, 0.25, 0.242],
];
// (A man the game has no ratings for: all of them.)
export const UNDER_ALL = 0.314;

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

const at = (xs: number[], v: number): [number, number, number] => {
	if (v <= xs[0]!) {
		return [0, 0, 0];
	}
	for (let i = 1; i < xs.length; i++) {
		if (v <= xs[i]!) {
			return [i - 1, i, (v - xs[i - 1]!) / (xs[i]! - xs[i - 1]!)];
		}
	}
	return [xs.length - 1, xs.length - 1, 0];
};

// The odds he goes under it: the man with it rated `tp` from three (or not
// rated), `rim` ft from the rim as it is set.
export const underOdds = (tp: number | undefined, rim: number): number => {
	if (tp === undefined || !Number.isFinite(tp)) {
		return UNDER_ALL;
	}
	const [r0, r1, a] = at(UNDER_RIM, rim);
	const [t0, t1, b] = at(UNDER_TP, tp);
	const row = (r: number) =>
		UNDER[r]![t0]! + (UNDER[r]![t1]! - UNDER[r]![t0]!) * b;
	return row(r0) + (row(r1) - row(r0)) * a;
};
