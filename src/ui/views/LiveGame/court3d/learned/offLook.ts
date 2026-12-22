// THE LOOK OFF A SCREEN. A mate comes off a screen away from the ball, and
// the man with it looks to him: he gives it to him as often, and as soon, as
// NBA men gave it to one coming off as he does.
//
// The planner has who catches it next from the man's own catch on, and
// nothing changed that but the way to him being shut. So a mate who came off
// a screen got it next if he had been picked seconds before he came off it:
// of the next passes after one, 29 in 100 were to him, NBA 42; caught within
// 2.5 s of 17 in 100 screens the labeller sees, NBA 28.5. He was as open, the
// way to him as open - and it told for nothing: running at the ball he got it
// 36 in 100, NBA 64.
//
// So: a screen off the ball is seen as it can be on the floor (a mate within
// LOOK_ON ft of the defender nearest another, that one on the run, LOOK_FOR
// tenths running), and the odds he is the next to have it are read off
// (lookOdds). Where the plan gave him less than that, he is looked to for the
// difference; looked to, or his already, it is caught when NBA ones were
// (lookWhen). Who shoots, when, and off whose pass are the sim's: a pass that
// leaves the shooter no time is not on.
//
// Fitted on every such screen in 81 SportVU games of 2015-16 with the ball in
// a man's hands and a pass to come before the shot (5,381), 21 games held out
// of the fit to check it: log loss 0.438 against 0.679 for the share alone,
// said 5/24/55/85/96 in 100, did 4/17/55/88/96.

// (A screen: the man setting it this near the defender, both men this near
// each other and him to his man, no farther from the rim, ft; the man coming
// off it at this pace, ft/s; seen this long, tenths.)
export const LOOK_ON = 4;
export const LOOK_BY = 8;
export const LOOK_IN = 30;
export const LOOK_RUN = 6;
export const LOOK_FOR = 2;
// (Read as they will be this long on, s, each as he is going; the way to him
// without this much of its ends, ft.)
export const LOOK_AHEAD = 0.5;
export const LOOK_ENDS = 2.5;

// The man coming off it: his pace at the ball and at the rim and in all,
// ft/s; then, LOOK_AHEAD on, the nearest defender to him, to the way to him,
// and how far he is from the rim, ft; how far from the rim the ball is, and
// from him, now; whether he shoots it next, or a man who neither has it nor
// is him; whether the pass for the shot is his; the time to the shot, s.
export type Look = {
	toBall: number;
	toRim: number;
	pace: number;
	open: number;
	lane: number;
	rim: number;
	ballRim: number;
	apart: number;
	shooter: boolean;
	other: boolean;
	assist: boolean;
	left: number;
};

const over = (x: number, k: number) => Math.max(0, x - k);

// How likely he is the next to have it, of the passes to come.
export const lookOdds = (l: Look): number => {
	const in3 = over(3, l.left) / 3;
	const in6 = over(6, l.left) / 6;
	const in12 = over(12, l.left) / 12;
	const s =
		-3.349 +
		0.1483 * l.toBall -
		0.123 * over(l.toBall, 3) +
		0.1065 * over(-l.toBall, 3) -
		0.0624 * l.toRim +
		0.0623 * l.pace +
		0.096 * Math.min(l.open, 8) +
		0.1097 * Math.min(l.lane, 5) +
		0.0467 * Math.min(l.ballRim, 35) -
		0.027 * over(l.apart, 24) +
		0.0579 * over(8, l.rim) +
		(l.shooter ? 1.644 * in6 + 3.635 * in12 : 0) -
		(l.other ? 3.419 * in3 + 2.892 * in6 : 0) +
		(l.assist ? 1.467 + 4.212 * in6 : 0);
	return 1 / (1 + Math.exp(-s));
};

// How far off the middle of it (log tenths) the k-th tenth of them were.
const WHEN_Q = [
	-1.26, -0.55, -0.41, -0.28, -0.18, -0.07, 0.04, 0.2, 0.4, 0.7, 1.45,
];
// (The tracking has a man with it this long after his catch, tenths.)
const WHEN_LATE = 2;

// How likely he catches it each of lo to hi tenths on, the man with it having
// had it `held` s: into out, from 0.
export const lookWhen = (
	l: Look,
	held: number,
	lo: number,
	hi: number,
	out: Float64Array,
): void => {
	const mid =
		3.704 -
		0.0818 * Math.min(l.lane, 8) -
		0.0258 * l.toBall +
		0.195 * over(1, held - WHEN_LATE / 10) -
		0.0846 * Math.min(l.open, 8);
	const top = WHEN_Q.length - 1;
	const by = (c: number): number => {
		const e = Math.log(Math.max(0.1, c + WHEN_LATE)) - mid;
		if (e <= WHEN_Q[0]!) {
			return 0;
		}
		if (e >= WHEN_Q[top]!) {
			return 1;
		}
		let b = 0;
		while (e >= WHEN_Q[b + 1]!) {
			b++;
		}
		return (b + (e - WHEN_Q[b]!) / (WHEN_Q[b + 1]! - WHEN_Q[b]!)) / top;
	};
	for (let c = lo; c <= hi; c++) {
		out[c - lo] = Math.max(1e-9, by(c + 0.5) - by(c - 0.5));
	}
};

// WHO THE SCREEN IS FOR. The action planner is right on NBA states (a screen
// off the ball in 15 of 100, half of them for the man who has it next, as the
// real men there), but our ten stand a little looser, and on them it asked
// for one for the next catcher 3.0 times in 100 plans where NBA men that long
// from the pass ran 5.3, and for one while the shooter works alone, in his
// last 3 s, 1.7 where they ran 0.9. What each kind is weighed by (added to
// its log odds) so ours come out as theirs: for the man who has it next, set
// by him, neither, and with no pass to come - the ball to move (or the shot
// to go up) sooner than LEAN_SOON tenths on, and later. (81 games, 40,393
// plans; ours 879 stretches of 4 games, on top of offWays.ts: all but the
// first come out within 0.3 of theirs called.)
//
// For the man who has it next it is what is played that counts, not what is
// called. Many of ours come to nothing (he has it before he is by the
// screener, one of the two is late, the ball moves on before it starts), and
// called as often as theirs, 20 in 100 trips had one for him where NBA ones
// had 29 - every other kind was as many (8 whole games against 21). So those
// are called more than theirs were, till as many are played.
export const OFF_LEAN = {
	next: [2.4, 3.4],
	screener: 0.95,
	other: 0.33,
	kept: [-0.49, 0.23],
};
export const LEAN_SOON = { next: 20, kept: 30 };
