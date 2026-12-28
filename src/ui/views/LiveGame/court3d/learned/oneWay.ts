// ONE WAY AT A TIME. A man off the ball who runs one way and then straight
// back the way he came (two runs over 6 ft/s, 6 ft and 5 ft long, 0.8 s or
// less between them, 150 degrees or more apart) did so 14.4 times in 10
// minutes of set offense, NBA men 5.8; the man with it 12.6 to 5.8, and the
// defense, following them, 21.8 to 10.1 (21 SportVU games of 2015-16). The
// mover alone turned men back about as often as NBA men turn (5.9): the rest
// was what he is told told him two ways at once. In an action (a screen, a
// cut, a drive) a man has a place to be 1.5 s after it starts, and by the
// next catch a key: each was drawn without the other, so that his way on
// from his place to his key went back 140 degrees or more from his way there
// a third of the time (NBA 1-7 in 100). Now he is told one way at a time:
//
// - His key is laid from his place (engine keysFrom): the formation net asked
//   for him alone, the ten as they would be by the time he is there. Where he
//   is still on his way then, it is on his way. A man to catch it, his place
//   goes with where he catches it.
// - His place is drawn from where he is, and how he is going, as the action
//   starts (engine placesNow), not from where he was when it was planned.
// - A screener off the ball sets it only where he can be by the start going as
//   he is (BEND), and how long he stays goes with how far he is to go after it
//   (holdFor): NBA screeners with 12 ft or more to go were off in 0.3 s, ones
//   who stayed around stood 1.4.
// - The man using a screen begins at the pace he is going at: its place among
//   NBA men's then, not a draw of its own (engine useU).
// - He is due at his place by the smoothest way there from how he is going now
//   (leftOf), not by a straight line at one pace from the start, which had him
//   turn on the spot.
//
// The same stretches of 4 games staged again, three times, 318 min: off
// the ball 14.4 -> 10.4 in 10 min, the man with it 12.6 -> 10.4, the defense
// 21.8 -> 20.5; screens planned off the ball that happen 60 -> 59 in 100.
// (Two thirds of what was left off the ball were men in no action: ON HIS
// WAY, below.)

// (This many tenths or more from his place to the next catch, and he goes on
// from there by then; sooner, he is on his way still.)
export const KEY_AFTER = 3;
// (A man to catch it: his place goes with the catch if from it he could be
// there going this fast, ft/s, within this much, ft; if not it is the catch.)
export const CATCH_PACE = 11;
export const CATCH_MISS = 3;
// (Of this many places drawn for him, one that goes with it: this near, ft,
// and this much more for each second after.)
export const PLACE_DRAWS = 16;
export const PLACE_NEAR = 1.5;
export const PLACE_ON = 6;

// How far a screener off the ball is from where he was going, so many tenths
// on: his way as it is, slowing over GO_ON tenths, and BEND ft times the
// tenths squared off it (90 in 100 of 7,958 NBA screeners, 60 games: 1.3 ft
// in 0.4 s, 5.9 in 1 s).
export const BEND = 0.06;
const GO_ON = 5;
export const goingOn = (left: number): number => {
	const f = Math.min(Math.max(0, left), GO_ON);
	return f * (1 - f / (4 * GO_ON));
};

// Tenths he stays within 2 ft of where he set it, by how far from it he is
// 1.5 s on, ft (the edges between), the 5th to the 95th in 100: the same
// 7,958. (21 games held out: within 0.2 s.)
const HOLD_FAR = [3, 5, 8, 12];
const HOLD = [
	[5, 7, 11, 13, 14, 16, 17, 20, 24, 25],
	[4, 5, 6, 7, 8, 9, 10, 10, 12, 13],
	[3, 4, 5, 5, 6, 6, 7, 8, 9, 10],
	[2, 3, 3, 4, 4, 5, 5, 6, 6, 8],
	[2, 2, 2, 3, 3, 3, 4, 4, 5, 5],
];
export const holdFor = (far: number, u: number): number => {
	const b = HOLD_FAR.filter((edge) => far >= edge).length;
	return HOLD[b]![Math.min(9, Math.floor(u * 10))]!;
};

// How much of what is left to make up - how far off a place T s from now he
// would be going on as he is - he has made up h s from now, on the smoothest
// way there.
export const smoothOn = (T: number, h: number): number =>
	(1.5 * h * h) / (T * T) - (0.5 * h * h * h) / (T * T * T);

// How far from his place he is h s from now, ft, on the smoothest way there
// (dx, dy off, T s to go) from how he is going (vx, vy, ft/s): the one with
// the least of turning and speeding up in it.
export const leftOf = (
	dx: number,
	dy: number,
	vx: number,
	vy: number,
	T: number,
	h: number,
): number => {
	const g = smoothOn(T, h);
	return Math.hypot(
		dx - vx * h - (dx - vx * T) * g,
		dy - vy * h - (dy - vy * T) * g,
	);
};

// ON HIS WAY. A mate in no screen, cut or drive had his key as a hint among
// all the mover sees, and nothing held him to it. Now he goes there by the
// smoothest way from how he is going (engine kpN), which is how NBA men go to
// where they are at the next catch: of what is left to make up, they had made
// up in the next 0.4 s just the share smoothOn says, at every pace, from 0.5 s
// before it to 5 (0.58 of it to its 0.60 with 0.6 s left, 0.18 to 0.17 with
// 1.2; 720,000 man-moments of 39 SportVU games). Three things go with that:
//
// - He is held to it as closely as NBA men were on it (keyHold), and never told
//   to make up more than NBA men had left by then (keyMost). Told where to be
//   only to within 3 ft, he was in no hurry till the last second and then had
//   to lunge at it: men off the ball set off at a run 9.4 times in a minute of
//   the ball in the air, NBA men 7.5.
// - His key is as far from where he is going now as NBA men's (FORM_MISS): the
//   formation net laid a man standing still a median 2.2 ft off with 1 s to go
//   and 3.1 with 1.6 (NBA 1.0 and 1.8), so men with nowhere to go kept being
//   sent somewhere. And it is on from the way he is going (FORM_WAY): the net
//   laid a man jogging 3 ft/s or more 2-4 ft too far back along it.
// - Setting off in behind the help (behindHelp.ts) he gets a key from there
//   (engine keyIn): laid at the catch, it was mostly back where he came from.
//
// The same stretches of 4 games staged again, three times, 327 min: from under
// 5 ft/s to 10 within 1.2 s 28.6 -> 23.5 times in 10 minutes of a man off the
// ball (NBA 23.8), over less than 10 ft 2.3 -> 1.8 (1.4); past a line 0.67 ->
// 0.27% of his time (0.27).
export const KEY_W = 1;
// How hard he is held to it with T s left: by how far off it NBA men were 0.4 s
// on (0.1 ft at 0.6 s, 0.25 at 1.2, 0.36 from 2 on), to what a move can do.
const KEY_OFF: [number, number][] = [
	[1, 0.177],
	[1.4, 0.25],
	[2, 0.3],
	[Infinity, 0.36],
];
export const keyHold = (T: number): number => {
	const off = KEY_OFF.find(([to]) => T < to)![1];
	return 1 / (off * off);
};
// The most he makes up with T s left, ft: a little over half of NBA men had
// less to.
// (Or, with longer to go, as much as he can setting off at KEY_START ft/s/s,
// or, on his way somewhere else, stopping at KEY_STOP. With no more than the
// most above a man running out by half court with 3 s to come back in 25 ft from
// there had 2 ft/s/s to stop with: he went round by half court, and as the time
// ran down was asked for less of it.)
const KEY_START = 7;
const KEY_STOP = 11;
export const keyMost = (T: number, away = false): number =>
	Math.max(2.6 * T * Math.sqrt(T), ((away ? KEY_STOP : KEY_START) * T * T) / 3);
// (Not nearer a line than this, ft: NBA men off the ball were 1.4% of their
// time. Laid nearer it than that, he is as far the other side of it.)
export const LINE_IN = 1;
export const inLine = (d: number): number =>
	d < LINE_IN ? Math.min(2 * LINE_IN - d, 2 * LINE_IN) : d;
// (Going this fast or more, ft/s, he is on his way somewhere.)
export const RUN_FROM = 3;

// FORM_WAY[t][v][d]: what laying him d ft on from where he is, along the way
// he is going (every 4 ft, from 16 behind him to 32 ahead), is worth, logits:
// t by how long till then, s (the edges between), v by his pace, ft/s (from
// RUN_FROM). Fitted a round at a time, with FORM_ROOM (mateRoom.ts), to the
// catches and shots of 81 SportVU games.
const WAY_TIME = [1, 2, 3.5];
const WAY_PACE = [6, 9];
const WAY_D = 4;
const WAY_BACK = 4;
// prettier-ignore
export const FORM_WAY: number[][][] = [
	[
		[0.2, 0.2, -0.24, -1, 0, 0.07, -0.9, -0.51, 0.08, 0.2, 0.2, 0.2, 0.2],
		[0.03, 0.03, -0.15, -0.5, 0, 0.17, -1.09, -1.49, -0.39, 0.03, 0.03, 0.03, 0.03],
		[0.34, 0.34, 0.31, 0.11, 0, 0.78, -0.04, -1.55, -1.21, -0.01, 0.34, 0.34, 0.34],
	],
	[
		[-0.04, -0.41, -0.11, -0.07, 0, 0.48, 0.75, 0.71, 0.43, -0.2, -0.18, 0.22, 0.34],
		[0.34, 0.09, -0.18, 0.29, 0, 0.18, 0.68, 0.84, 0.76, 0.34, 0.16, 0.18, 0.33],
		[0.63, 0.58, 0.58, 0.41, 0, 0.45, 0.95, 0.97, 0.56, 0.2, -0.13, -0.46, -0.05],
	],
	[
		[-0.56, -0.24, -0.19, -0.24, 0, 0.37, 0.7, 0.84, 0.62, 0.61, 0.65, 0.34, 0.21],
		[-0.23, -0.15, -0.25, -0.12, 0, 0.45, 0.47, 0.59, 0.57, 0.63, 0.73, 0.82, 0.62],
		[-0.33, -0.06, 0.01, -0.05, 0, 0.18, 0.61, 0.89, 0.79, 0.31, -0.02, -0.34, -1.59],
	],
	[
		[-0.48, -0.58, -0.36, -0.18, 0, 0.28, 0.26, 0.37, 0.43, 0.54, 0.6, 0.4, 0.47],
		[-0.8, -0.36, -0.07, -0.01, 0, 0.29, 0.47, 0.7, 1.05, 0.96, 0.84, 0.94, 1.32],
		[-0.21, -0.03, 0.32, 0.28, 0, 0.12, 0.4, 0.48, 0.37, 0.32, 0.04, -0.18, -0.71],
	],
];
// (For a man going that fast, by that long from now.)
export const formWay = (
	table: number[][][],
	left: number,
	pace: number,
): ((ahead: number) => number) => {
	const row =
		table[WAY_TIME.filter((edge) => left >= edge).length]![
			WAY_PACE.filter((edge) => pace >= edge).length
		]!;
	return (ahead) => {
		const x = Math.min(row.length - 1, Math.max(0, ahead / WAY_D + WAY_BACK));
		const b = Math.min(row.length - 2, Math.floor(x));
		return row[b]! + (row[b + 1]! - row[b]!) * (x - b);
	};
};

// FORM_MISS[t][v][d]: what laying him d ft (MISS_AT) from where he would be
// going on as he is (for MISS_ON s at most) is worth, logits: t by how long till
// then, s (the edges between), v by his pace, ft/s. Fitted a round at a time to
// the catches of 23 SportVU games.
const MISS_TIME = [0.7, 1.2, 2, 3.5];
const MISS_PACE = [1.5, 3, 6, 9];
const MISS_AT = [0, 1, 2, 3, 4.5, 6, 8, 11, 15, 20, 27];
const MISS_ON = 1.2;
// prettier-ignore
export const FORM_MISS: number[][][] = [
	[
		[4, 4, 2.29, 0.01, -2.76, -3.27, -3.27, -3.27, -3.27, -3.27, -3.27],
		[4, 4, 2.23, 0.95, -1.2, -1.2, -2.21, -3.42, -3.42, -3.42, -3.42],
		[4, 4, 3.51, 2, -0.85, -4, -4, -4, -4, -4, -4],
		[4, 4, 4, 2.12, -0.24, -1.96, -3.45, -3.45, -3.45, -3.76, -4],
		[4, 4, 2.91, 1.52, -0.97, -3, -3, -3, -3, -3, -3],
	],
	[
		[4, 3.93, 2.27, 1.41, 0.66, 0.16, -1.31, -3.85, -4, -4, -4],
		[4, 4, 3.66, 2.35, 2.03, 1.66, -0.49, -2.6, -4, -4, -4],
		[4, 3.94, 3.09, 2.51, 1.77, 0.95, 0.22, -1.47, -4, -4, -4],
		[3.66, 3.59, 3.34, 2.71, 2.07, 1.42, 0.17, -2.26, -4, -4, -4],
		[3.2, 3.95, 3.51, 2.99, 2.03, 0.91, 0.15, -1.53, -4, -4, -4],
	],
	[
		[3.28, 3.28, 2.3, 1.68, 1.38, 1.37, 0.36, -0.31, -3.43, -4, -4],
		[2.07, 2.07, 2.03, 1.4, 1.01, 0.88, 0.4, 0.11, -2.11, -3.45, -4],
		[2.29, 2.29, 1.79, 1.45, 1.13, 0.96, 0.52, 0.19, -0.55, -4, -4],
		[1.35, 1.35, 1.38, 1.62, 1.37, 0.88, 0.47, -0.16, -0.69, -2.77, -4],
		[1.46, 1.46, 1.34, 1.25, 0.67, 0.79, 0.66, 0.04, -0.67, -2.13, -4],
	],
	[
		[1.48, 1.48, 0.7, 0.37, -0.02, -0.17, -0.36, -0.31, -1.31, -1.94, -2.2],
		[1.03, 1.03, 1, 0.52, 0.32, -0.02, -0.05, -0.54, -1.43, -1.19, -1.02],
		[0.81, 0.81, 0.84, 0.68, 0.45, 0.14, -0.03, -0.52, -0.64, -1.06, -1.67],
		[1.04, 1.04, 0.86, 0.65, 0.57, 0.31, -0.1, -0.19, -0.37, -0.64, -1.37],
		[0.32, 0.32, 0.32, 0.34, 0.15, -0.05, -0.17, -0.2, -0.21, -0.27, -1.04],
	],
	[
		[0.73, 0.73, 0.29, -0.35, -0.18, 0.01, -0.45, -0.33, -0.38, -0.9, -1.4],
		[1.05, 1.05, 0.83, 0.56, 0.39, 0.19, 0.22, -0.22, -0.58, -0.48, -1],
		[0.7, 0.7, 0.13, 0.35, 0.11, -0.4, -0.22, -0.28, -0.54, -0.73, -0.94],
		[1.13, 1.13, 0.74, 0.7, 0.19, -0.16, -0.41, -0.58, -1.04, -1.15, -1.23],
		[1.08, 1.08, 0.78, 0.62, 0.44, 0.13, 0.23, 0.11, -0.03, -0.23, -0.59],
	],
];
// (For a man at x, y going vx, vy, by that long from now: of a place.)
export const formMiss = (
	table: number[][][],
	left: number,
	x: number,
	y: number,
	vx: number,
	vy: number,
): ((px: number, py: number) => number) => {
	const pace = Math.sqrt(vx * vx + vy * vy);
	const row =
		table[MISS_TIME.filter((edge) => left >= edge).length]![
			MISS_PACE.filter((edge) => pace >= edge).length
		]!;
	const on = Math.min(left, MISS_ON);
	const gx = x + vx * on;
	const gy = y + vy * on;
	return (px, py) => {
		const d = Math.sqrt((px - gx) * (px - gx) + (py - gy) * (py - gy));
		let b = 0;
		while (b < MISS_AT.length - 2 && d > MISS_AT[b + 1]!) {
			b++;
		}
		const w = Math.min(1, (d - MISS_AT[b]!) / (MISS_AT[b + 1]! - MISS_AT[b]!));
		return row[b]! + (row[b + 1]! - row[b]!) * w;
	};
};

// TO THE CATCH. A man on his way to where he will catch it was told to be there
// by then, and to be able to stop there: he ran on till the last, 7.8 ft/s 0.4 s
// before it and 7.0 as he caught it, and then braked. NBA men are quickest 0.7 s
// before (7.0) and ease all the way in (5.7). Whoever they were and whatever
// for, they went there one way: with T s left, what they covered in the next
// 0.4 s was a share of what was left to go and a share of what going on as they
// were would have covered, give or take little. The same for the man with it on
// his way to his shot, at the rim or for a three.
//
// [T, of what is left, of going on, give or take ft (each way across)]: 12,000
// catches and 10,000 shots of 81 SportVU games.
const TO_CATCH: [number, number, number, number][] = [
	[0.4, 1, 0, 0.07],
	[0.5, 0.69, 0.15, 0.09],
	[0.6, 0.5, 0.27, 0.14],
	[0.8, 0.3, 0.45, 0.2],
	[1, 0.21, 0.56, 0.27],
	[1.2, 0.155, 0.635, 0.31],
	[1.5, 0.1, 0.73, 0.36],
	[2, 0.053, 0.835, 0.43],
	[2.5, 0.03, 0.89, 0.46],
	[3, 0.02, 0.91, 0.45],
];
// (How hard he is kept to it. At 2 he still pushed over 12 ft/s/s 21.6% of his
// last 0.4 s to it, NBA men 17.9; at 8, 18.8.)
export const TO_CATCH_W = 6;
const wayOf = (
	table: readonly (readonly [number, number, number, number])[],
	T: number,
): [number, number, number] => {
	let k = 1;
	while (k < table.length - 1 && T > table[k]![0]) {
		k++;
	}
	const p = table[k - 1]!;
	const q = table[k]!;
	const w = Math.min(1, Math.max(0, (T - p[0]) / (q[0] - p[0])));
	return [
		p[1] + (q[1] - p[1]) * w,
		p[2] + (q[2] - p[2]) * w,
		p[3] + (q[3] - p[3]) * w,
	];
};
export const toCatch = (T: number): [number, number, number] =>
	wayOf(TO_CATCH, T);
// THE MAN SPOTTING UP. Going to the catch he takes a three off straight away he
// is told the same, and NBA shooters did not go there as men go to any catch:
// they were there sooner and eased in for longer. 2 s before it they had a third
// more of what was left behind them by the next look, and at a run kept less of
// it up - told as the rest, ours came to the ball at a run, 10 ft/s a second
// before the shot (NBA 5), with his own man running beside him.
//
// (The same, of the 2,800 threes off the catch of 59 games: shot within 1.3 s.)
const TO_SPOT_UP: [number, number, number, number][] = [
	[0.4, 1, 0, 0.07],
	[0.6, 0.554, 0.207, 0.07],
	[0.8, 0.356, 0.352, 0.12],
	[1, 0.25, 0.46, 0.16],
	[1.2, 0.188, 0.531, 0.19],
	[1.5, 0.122, 0.63, 0.21],
	[2, 0.065, 0.747, 0.23],
	[2.5, 0.041, 0.809, 0.24],
	[3, 0.03, 0.836, 0.24],
	[4, 0.022, 0.864, 0.23],
	[5.1, 0.016, 0.892, 0.23],
	[6.5, 0.012, 0.906, 0.23],
	[8.3, 0.0095, 0.912, 0.21],
	[11, 0.008, 0.9, 0.21],
];
// (How long before the shot he catches it, at the most, and as a rule: tenths.)
export const SPOT_UP = 13;
export const SPOT_UP_HAS = 8;
// (And as if it came so much sooner, tenths: told the time there was, what else
// pulls at him had him set off for it late, 13.4 ft from it 2 s before it was
// thrown to him and 6.7 as it was, at a run - NBA men 11.2 and 3.2.)
export const SPOT_SOONER = 4;
// AND WHILE A MATE HAS IT. An NBA man drifts to where he will shoot his three
// for as long as it is coming, whoever has it meanwhile: 11 s out, 8, 5, each
// look made up the same small share of what was left, however far off he was. Ours
// was only told to be able to get there still: 5 s before it he was 21 ft off,
// NBA men 14, and ran for it at the last. How hard he is held to it (that is all
// the give and take there was; the rest of what he sees has its say too).
// (With SPOT_SOONER: 12.0 and 3.9 ft off it.)
export const DRIFT_W = 24;
// (A man far off it is on a run, and keeps more of it up: a share so much more
// for each foot past so many, at the most so much; less, the nearer.)
const RUN_FT = 0.0025;
const RUN_OVER = 16;
const RUN_MOST = 0.04;
export const toSpotUp = (
	T: number,
	off = RUN_OVER,
): [number, number, number] => {
	const [a, b, miss] = wayOf(TO_SPOT_UP, T);
	const run = Math.max(
		-RUN_MOST,
		Math.min(RUN_MOST, RUN_FT * (off - RUN_OVER)),
	);
	return [a, T >= 2.5 ? b + run : b, miss];
};

// AND TO WHERE HE THROWS IT. The man with it had his place by his mate's catch
// (throwFrom.ts) as a hint alone, and with it in his hands was let go where the
// rest of what he sees had him: 6 ft off it as he let go of the ball, and so
// further from the man he threw it to than he was laid. NBA men went there as
// they go to a catch, a little looser: T till it is caught, 340,000 tenths of
// 81 SportVU games.
const TO_THROW: [number, number, number, number][] = [
	[0.4, 1, 0, 0.1],
	[0.5, 0.78, 0.05, 0.16],
	[0.6, 0.55, 0.19, 0.22],
	[0.75, 0.35, 0.34, 0.31],
	[0.95, 0.25, 0.45, 0.39],
	[1.15, 0.2, 0.49, 0.46],
	[1.45, 0.15, 0.57, 0.48],
	[1.9, 0.1, 0.67, 0.56],
	[2.5, 0.06, 0.77, 0.66],
	[3.4, 0.03, 0.83, 0.68],
];
export const TO_THROW_W = 150;
export const toThrow = (T: number): [number, number, number] =>
	wayOf(TO_THROW, T);
