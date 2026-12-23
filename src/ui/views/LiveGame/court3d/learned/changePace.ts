// A CHANGE OF PACE, CARRIED THROUGH: how much ground the man with the ball
// covers in his next 0.4 s, as NBA men did from the pace he is going at and
// how it is changing.
//
// NBA men with it stand nearly still, or they go: with a man within 4 ft of
// them, no screen near, 15-33 ft out, they were under 2 ft/s 24% of the time
// and over 12 for 15%. Ours went along in between, 23% and 8%, at 5-9 ft/s
// for 28% (NBA 21) - because a change of pace was never seen through. A man
// slowing at 5-8 ft/s was going 4.3 over his next 0.4 s in the NBA, ours
// 5.1; one quickening at 11 and more 13.6, ours 12.6. What he is told (his
// screen, his catch, the way he is going: each its own draw of where he
// should be) knew nothing of the pace he was changing to, so half a brake
// went back to a jog and a burst died in its second stride.
//
// So his ground is his own draw among NBA men going as he is: the pace of
// his last 0.2 s, how much quicker or slower than the 0.2 s before - which
// says as much again as all the rest, and with it known, one draw of theirs
// said nothing of the one 0.4 s on - and where he is: how far from the rim,
// going in at it or not, his man, the screen he comes to or is off.
// Fitted on 58 SportVU games of 2015-16 (573,000 tenths of men with it, set
// half court), 21 more held out: 0.864 of the spread of it told, and as many
// of theirs under each share of ours as there should be, within 0.3 in 100.
//
// 8 games' plays staged again, twice over, before -> now (NBA): from a stand
// to 10 ft/s within a second 1.9 -> 2.5 times a minute with it (2.9), from 10
// to a stand 1.1 -> 1.6 (1.8), a run at 10 or more kept up 0.67 -> 0.80 s
// (0.84); no screen near, under 2 ft/s 21 -> 24% (25), 5-9 29 -> 26 (24),
// over 12 7 -> 10 (9); by a screen over 12 12 -> 16% (20).

// (How hard he is kept to it; between his draw less and more this; how much
// of a draw is left halfway through the move it was for, 0.2 s on.)
export const CHANGE_W = 400;
export const CHANGE_BAND = 0.1;
export const CHANGE_KEEP = 0.8;
// (Coming to a screen or off one he is to be as quick as his own draw among
// NBA men there too - screenUse.ts: so much of the way from the pace his
// own makes likeliest to that one, a draw he keeps this much of each 0.2 s.
// Ours come to theirs slower than NBA men did, and going on from his own
// pace alone he would stay so.)
export const CHANGE_SCREEN = 0.55;
export const CHANGE_SCREEN_KEEP = 0.95;
// (Turned from the way he is going this much, ft, besides what the change of
// pace takes: see goOn.ts.)
export const CHANGE_TURN = 0.15;
// (How far on and back a screen counts, tenths.)
export const CHANGE_TAU = 20;

// How it is for him.
export type HandlerPace = {
	// His pace over the last 0.2 s and the 0.2 s before, and how much of it is
	// in at the rim, ft/s.
	pace: number;
	was: number;
	into: number;
	// How far from the rim, ft.
	r: number;
	// The defender nearest him: how far off, how much nearer the rim along
	// his way to it, and how far off that way.
	far: number;
	ahead: number;
	off: number;
	// The mate nearest that defender: how far off him, and how much nearer
	// than 0.2 s ago.
	mate: number;
	closing: number;
	// Tenths since a screen was set for him (less than 0: none), till the one
	// planned for him (0: none), and how far off he is from its screener.
	since: number;
	till: number;
	screener: number;
};

// The likeliest, ft/s, fitted (see above): at a stand, for his pace, and for
// how much of it is over each of PACE_KNOTS;
const PACE_KNOTS = [2, 4, 6, 8, 10, 12, 14];
const PACE_ON = [
	0.928, 0.663, 0.068, 0.079, -0.037, 0.095, -0.061, 0.388, -0.891,
];
// for how much he has quickened (to 5 either way), that times his pace / 10,
// and for slowing;
const CHANGE_ON = [0.617, 0.308, -0.287];
// for going in at the rim, and for going in or out at all;
const INTO_ON = [0.085, -0.004];
// under 12 ft from the rim, 18, 24, and 30 or more;
const RIM_ON = [-0.324, -0.268, -0.068, 0.015];
// his man under 3.5 ft off him, over 7, level with him or gone by, over 3 ft
// off his way in;
const MAN_ON = [0.059, -0.198, -0, -0.031];
// a mate under 4 ft off his man, 8, and coming up on him (no screen of his
// yet);
const MATE_ON = [0.122, 0.145, 0.06];
// so long after a screen was set for him (under each of SINCE), and that
// times his pace / 10;
const SINCE = [3, 6, 10, 15, 20];
const SINCE_ON = [
	[0.994, -0.585],
	[0.803, -0.509],
	[0.62, -0.466],
	[0.63, -0.582],
	[0.716, -0.748],
];
// so long before (TILL), and by how much over 6 ft off the screener he is,
// / 10, at all and within 0.6 s of it.
const TILL = [4, 7, 11, 16, 21];
const TILL_ON = [
	[1.314, -0.75],
	[1.195, -0.541],
	[0.899, -0.151],
	[-0.057, -0.031],
	[-0.526, 0.077],
];
const SCREENER_ON = [0.356, 1.015];

export const likeliestPace = (p: HandlerPace): number => {
	const change = Math.max(-5, Math.min(5, p.pace - p.was));
	const tens = p.pace / 10;
	let v = PACE_ON[0]! + PACE_ON[1]! * p.pace;
	for (const [k, knot] of PACE_KNOTS.entries()) {
		v += PACE_ON[k + 2]! * Math.max(0, p.pace - knot);
	}
	v +=
		CHANGE_ON[0]! * change +
		CHANGE_ON[1]! * change * tens +
		CHANGE_ON[2]! * Math.min(0, change) +
		INTO_ON[0]! * p.into +
		INTO_ON[1]! * Math.abs(p.into);
	if (p.r < 24) {
		v += RIM_ON[p.r < 12 ? 0 : p.r < 18 ? 1 : 2]!;
	} else if (p.r >= 30) {
		v += RIM_ON[3]!;
	}
	if (p.far < 3.5) {
		v += MAN_ON[0]!;
	} else if (p.far > 7) {
		v += MAN_ON[1]!;
	}
	if (p.ahead < 1) {
		v += MAN_ON[2]!;
	}
	if (p.off > 3) {
		v += MAN_ON[3]!;
	}
	const screen = (at: number[], on: number[][], tenths: number) => {
		const [a, b] = on[at.findIndex((x) => tenths < x)]!;
		v += a! + b! * tens;
	};
	if (p.since >= 0 && p.since < CHANGE_TAU) {
		screen(SINCE, SINCE_ON, p.since);
	} else if (p.till > 0 && p.till <= CHANGE_TAU) {
		screen(TILL, TILL_ON, p.till);
		const over = Math.max(0, Math.min(15, p.screener - 6)) / 10;
		v += (SCREENER_ON[0]! + (p.till <= 6 ? SCREENER_ON[1]! : 0)) * over;
	} else {
		if (p.mate < 8) {
			v += MATE_ON[p.mate < 4 ? 0 : 1]!;
		}
		if (p.mate < 14 && p.closing > 0.2) {
			v += MATE_ON[2]!;
		}
	}
	return Math.max(0.3, v);
};

// CHANGE_OFF[k][q]: him likeliest to go CHANGE_AT[k] ft/s, how far off it NBA
// men were at CHANGE_Q[q] of them.
const CHANGE_Q = [
	0.02, 0.05, 0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8, 0.9, 0.95, 0.98,
];
const CHANGE_AT = [1.07, 1.99, 3.23, 4.93, 6.95, 8.97, 10.96, 12.94, 15.19];
// prettier-ignore
const CHANGE_OFF = [
	[-1.13, -1, -0.88, -0.7, -0.53, -0.34, -0.13, 0.14, 0.48, 0.97, 1.88, 2.81, 3.96],
	[-1.79, -1.57, -1.37, -1.1, -0.86, -0.64, -0.4, -0.13, 0.2, 0.66, 1.47, 2.33, 3.37],
	[-2.54, -2.15, -1.77, -1.28, -0.92, -0.59, -0.29, 0.01, 0.34, 0.78, 1.61, 2.46, 3.43],
	[-3.23, -2.56, -1.97, -1.26, -0.77, -0.38, -0.07, 0.24, 0.59, 1.07, 1.88, 2.61, 3.41],
	[-3.74, -2.91, -2.19, -1.29, -0.67, -0.22, 0.18, 0.58, 0.99, 1.49, 2.19, 2.76, 3.41],
	[-3.8, -2.94, -2.12, -1.12, -0.5, -0.03, 0.36, 0.73, 1.12, 1.56, 2.17, 2.68, 3.28],
	[-3.82, -2.89, -2.03, -1.05, -0.48, -0.05, 0.31, 0.65, 1.01, 1.41, 1.98, 2.49, 3.06],
	[-3.98, -2.92, -2.1, -1.22, -0.67, -0.26, 0.1, 0.44, 0.79, 1.22, 1.81, 2.3, 2.92],
	[-4.85, -3.31, -2.35, -1.43, -0.86, -0.41, -0.01, 0.36, 0.78, 1.27, 1.98, 2.53, 3.14],
];

// How fast he goes over his next 0.4 s, ft/s: `likeliest` (above), his draw u
// among them (0..1).
export const changeTo = (likeliest: number, u: number): number => {
	let q = 0;
	while (q < CHANGE_Q.length - 2 && u > CHANGE_Q[q + 1]!) {
		q++;
	}
	const within = (x: number, a: number, b: number) =>
		Math.max(0, Math.min(1, (x - a) / (b - a)));
	const w = within(u, CHANGE_Q[q]!, CHANGE_Q[q + 1]!);
	let k = 0;
	while (k < CHANGE_AT.length - 2 && likeliest > CHANGE_AT[k + 1]!) {
		k++;
	}
	const off = (row: number[]) => row[q]! + (row[q + 1]! - row[q]!) * w;
	const a = off(CHANGE_OFF[k]!);
	const b = off(CHANGE_OFF[k + 1]!);
	return Math.max(
		0,
		likeliest +
			a +
			(b - a) * within(likeliest, CHANGE_AT[k]!, CHANGE_AT[k + 1]!),
	);
};
