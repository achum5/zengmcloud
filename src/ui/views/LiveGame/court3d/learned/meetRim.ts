// THE NEAREST GOES TO MEET HIM: a man coming in at the rim with the ball and
// nobody on him is met by the defender nearest to him, his own man or not -
// as far from him 0.4 s on as NBA defenders in his place were (see
// engine.ts), at his own draw among them.
//
// On its own nobody met him. The nearest one not his own man, 4.5-9 ft off a
// man coming in 8-14 ft from the rim, had only the pulls of a helper on him:
// off the ball as far as all NBA help was (helpRoom.ts, most of whom had
// another nearer to it), in his place by his own man (place.ts), and on as he
// was going (goOn.ts). He was a median 0.5 ft nearer him 0.4 s on; NBA ones
// 2.2. And his own man, beaten, 0.2-0.6 to NBA's 1.7: the tables he is on
// (onBall.ts, closeouts.ts) have a man going in at the rim and one standing
// in the post alike. So a layup in 5 to 10 out of 100 had nobody within 6 ft
// (NBA 3) - fewer while the five came back in a bunch up the middle.
//
// How far each came is by where he was more than anything: in the way in, he
// came out at him (a median 3.0 ft); behind him, he trailed (0.5 the other
// way). So it is five lines, a quantile each, through what tells: fitted on
// 71 SportVU games of 2015-16 (91,000 tenths, the man with it under 24 ft out
// and coming in 4 ft/s or more); 10 more held out fall 10.1/30.0/49.7/69.1/
// 89.4% under them.

// (How hard he is kept to it, as the man on the ball is.)
export const MEET_RIM_W = 8;
// (The man with it nearer the rim than this, ft, coming in this fast, ft/s
// over the last 0.2 s, the nearest to him this far off.)
export const MEET_RIM_FROM = 24;
export const MEET_RIM_IN = 4;
export const MEET_RIM_OFF = 3.5;

// (The 10th, 30th, 50th, 70th and 90th percentile, on what is in meetRimBy.)
// prettier-ignore
const MEET_RIM_FIT: readonly (readonly number[])[] = [
	[0.301, -0.404, -0.096, 0.089, -0.017, -0.042, 0.018, -0.198, -0.019, 0.064, 0.107, -0.111, 0.032, 0.162, -0.356, 0.214],
	[0.841, -0.347, -0.080, 0.056, -0.021, -0.055, 0.020, -0.239, 0.026, 0.064, 0.113, -0.123, 0.094, -0.027, -0.460, 0.426],
	[1.148, -0.286, -0.067, 0.031, -0.023, -0.052, 0.021, -0.268, 0.057, 0.055, 0.100, -0.123, 0.047, -0.066, -0.507, 0.493],
	[1.708, -0.269, -0.055, 0.004, -0.032, -0.054, 0.022, -0.283, 0.076, 0.049, 0.103, -0.128, -0.047, -0.042, -0.606, 0.628],
	[2.560, -0.214, 0.002, -0.083, -0.077, -0.036, 0.025, -0.339, 0.178, 0.047, 0.075, -0.141, -0.316, 0.248, -0.811, 0.690],
];
const clamp = (v: number, a: number, b: number) => Math.min(b, Math.max(a, v));
// (At draw u, between the lines `at` gives; h tenths of the four they are for.)
const drawn = (at: (k: number) => number, u: number, h: number): number => {
	const p = clamp((u - 0.1) / 0.2, 0, 4);
	const k = Math.min(3, Math.floor(p));
	const a = at(k);
	return ((a + (at(k + 1) - a) * (p - k)) * h) / 4;
};

// How much farther from the man with it he is h tenths on (h <= 4), ft: now d
// ft from him, coming at him `vc` ft/s over the last 0.2 s, himself `rd` ft
// from the rim; the man with it r ft from it and coming in `vin` ft/s; `own`,
// he is his own man; at draw u.
export const meetRimBy = (
	d: number,
	vc: number,
	rd: number,
	r: number,
	vin: number,
	own: boolean,
	u: number,
	h: number,
): number => {
	const g = clamp(d, 3, 14);
	const v = clamp(vc, -8, 14);
	// (How far in the way in he is.)
	const e = clamp(r - rd, -6, 8);
	const q = clamp(r, 3, 24);
	const w = clamp(vin, 4, 18);
	const o = own ? 1 : 0;
	const at = (k: number) => {
		const c = MEET_RIM_FIT[k]!;
		return (
			c[0]! +
			c[1]! * g +
			c[2]! * v +
			c[3]! * e +
			c[4]! * Math.max(0, e) +
			c[5]! * q +
			c[6]! * w +
			(c[7]! * g * v +
				c[8]! * g * e +
				c[9]! * v * e +
				c[10]! * g * q +
				c[11]! * w * e) /
				10 +
			o * (c[12]! + (c[13]! * g + c[14]! * v + c[15]! * e) / 10)
		);
	};
	return drawn(at, u, h);
};

// ALL FIVE COME IN ON A MAN GOING UP AT THE RIM. Till a second before he let a
// layup go, ours were as near him as NBA defenders were (the nearest 3.8 ft,
// NBA 3.9; the next 8.3, 8.7). Then NBA ones closed on him, every one of the
// five - the nearest 2.7 ft off as it left his hand, the next 5.7, 2.2 of them
// within 8 ft of the rim - while ours stood in their places by men who were
// not getting the ball any more: 3.5, 6.6 and 1.7. So in the last UP_RIM_FROM
// tenths each is as far from him 0.4 s on as NBA ones in his place were, his
// own man and the four others alike: by how far off and how fast he comes,
// where he is on the way in, how long is left, whether another is nearer, and
// how far he is from a man of his own. Fitted like the lines above, on 5,100
// layups (174,000 tenths of a man); those of the 10 games held out fall
// 10.0/29.7/49.9/68.9/89.0% under them.

// (His shot from nearer the rim than UP_RIM_SHOT ft, he letting it go in this
// many tenths or less.)
export const UP_RIM_FROM = 13;
export const UP_RIM_SHOT = 10;
// prettier-ignore
const UP_RIM_FIT: readonly (readonly number[])[] = [
	[0.020, -0.175, -0.268, 0.012, -0.031, -0.021, 0.026, 0.014, -0.414, -0.245, -0.026, 0.028, 0.434, -0.053, -0.015, -0.000, 0.025, -0.020, -0.046, 0.031, 0.108, -0.663, 0.359, -0.374, -0.022],
	[0.634, -0.165, -0.268, 0.029, -0.048, -0.027, 0.040, 0.015, -0.408, -0.205, -0.027, 0.030, 0.394, -0.052, -0.015, 0.004, 0.022, -0.027, -0.036, 0.033, -0.079, -0.459, 0.239, -0.394, -0.029],
	[1.162, -0.179, -0.264, 0.027, -0.055, -0.025, 0.054, 0.016, -0.426, -0.190, -0.029, 0.030, 0.443, -0.054, -0.009, 0.003, 0.019, -0.032, -0.029, 0.036, -0.346, -0.156, 0.141, -0.389, -0.037],
	[1.709, -0.206, -0.250, 0.012, -0.059, -0.017, 0.070, 0.021, -0.438, -0.172, -0.030, 0.030, 0.542, -0.060, 0.003, 0.003, 0.013, -0.038, -0.026, 0.034, -0.612, 0.072, -0.020, -0.329, -0.044],
	[2.637, -0.276, -0.216, -0.023, -0.058, 0.003, 0.095, 0.030, -0.421, -0.106, -0.029, 0.030, 0.799, -0.079, 0.027, -0.004, 0.004, -0.047, -0.026, 0.036, -0.957, 0.399, -0.237, -0.355, -0.055],
];

// As meetRimBy, any of the five, `to` tenths before he lets it go: `nearer`
// how many of the others are nearer him, and his own man `om` ft from him and
// `mr` ft from the rim.
export const upRimBy = (
	to: number,
	d: number,
	vc: number,
	rd: number,
	r: number,
	vin: number,
	own: boolean,
	nearer: number,
	om: number,
	mr: number,
	u: number,
	h: number,
): number => {
	const g = clamp(d, 1, 24);
	const v = clamp(vc, -12, 16);
	const e = clamp(r - rd, -10, 12);
	const q = clamp(r, 2, 24);
	const w = clamp(vin, -4, 18);
	const o = own ? 1 : 0;
	const at = (k: number) => {
		const c = UP_RIM_FIT[k]!;
		return (
			c[0]! +
			c[1]! * g +
			c[2]! * v +
			c[3]! * e +
			c[4]! * Math.max(0, e) +
			c[5]! * q +
			c[6]! * w +
			c[7]! * to +
			(nearer === 0 ? c[8]! : nearer === 1 ? c[9]! : 0) +
			c[10]! * clamp(om, 0, 16) +
			c[11]! * clamp(mr, 3, 28) +
			(c[12]! * g * g) / 100 +
			(c[13]! * g * v +
				c[14]! * g * e +
				c[15]! * v * e +
				c[16]! * g * q +
				c[17]! * w * e +
				c[18]! * g * to +
				c[19]! * v * to +
				c[24]! * g * w) /
				10 +
			o * (c[20]! + (c[21]! * g + c[22]! * v + c[23]! * e) / 10)
		);
	};
	return drawn(at, u, h);
};
