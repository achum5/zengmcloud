// HELD UP BY THE FLOOR UNDER HIS FEET.
//
// A man's path says where his hips go. Nothing in it says anything can hold
// him up there: stopped with both feet planted out past him, or drifted off
// over the outside of his pivot foot, he stood leaning a foot and a half off
// to the side of his own two feet for seconds, and did not fall.
//
// A real man is a weight on two legs. The floor pushes up at him only where
// his feet are on it, and his weight falls away from wherever that push is,
// the quicker the further he is off to the side of it:
//
//     his weight's push = (where his weight is - where the floor pushes) x TOPPLE
//
// So standing still his weight is over his feet, and he may only be out past
// them while he is on his way back - braking onto a foot out in front of him,
// or falling into a step.
//
// What his path needs of the floor is worked out the other way about: where it
// would have to push for him to go as his path has him. Where that is under his
// feet, he goes as his path has him, to the last bit. Where it is not, the
// nearest they can do is used - and how he goes, pushed there, is that same sum
// the right way round again: every moment of it felt by him before it and
// after, dying away with how far off it is (a man shifts his weight before he
// lifts a foot, and has it back after). See carriedOff.

import { sameLog } from "../sameMath.ts";

const GRAVITY = 32.2;
// (How high a man's weight is, down in it a little: feet.)
const WEIGHT_UP = 3.4;
export const TOPPLE = GRAVITY / WEIGHT_UP;
// Looked at so often (ms), so many of them either side of a moment: at the last
// of them a foot off his feet is a quarter of an inch.
export const FOOTING_STEP = 50;
export const FOOTING_REACH = 24;
// (Each this much less of it than the last, and what the one at the moment
// itself is: what the sum above comes to, a moment at a time.)
const PER_STEP = TOPPLE * (FOOTING_STEP / 1000) * (FOOTING_STEP / 1000);
const LESS =
	1 + PER_STEP / 2 - Math.sqrt((1 + PER_STEP / 2) * (1 + PER_STEP / 2) - 1);
const FADES = -sameLog(LESS);
const ITSELF = (1 - LESS) / (1 + LESS);

// Where the floor has to push for him to go from `a` through `b` to `c`, one
// moment after another (one way across the floor, feet).
export const pushedFrom = (a: number, b: number, c: number): number =>
	b - (c - 2 * b + a) / PER_STEP;

// How much of what the floor does not have for him at one moment he is carried
// off his path by at another, `apart` moments off it. Not at all as he leaves
// the floor or comes down onto it, `before` that moment and `after` the later
// one of the two (moments): in the air he is where his jump has him.
export const carriedOff = (
	apart: number,
	before: number,
	after: number,
): number =>
	(ITSELF *
		Math.exp(-FADES * apart) *
		(1 - Math.exp(-2 * FADES * before)) *
		(1 - Math.exp(-2 * FADES * after))) /
	(1 - Math.exp(-2 * FADES * (before + apart + after)));

// WHERE HIS FEET ARE: each down from its heel to the ball of it, as wide as a
// sole (in lengths of his foot).
const LONG = 0.9;
const HALF_WIDE = 0.12;
// (x, y of each end of each foot down: `n` ends of them.)
export type Soles = { n: number; at: Float64Array };
export const newSoles = (): Soles => ({ n: 0, at: new Float64Array(8) });
// (Its ball at (x, y), pointing `yaw`, `foot` feet long.)
export const soleDown = (
	on: Soles,
	x: number,
	y: number,
	yaw: number,
	foot: number,
): void => {
	const i = on.n * 2;
	on.at[i] = x;
	on.at[i + 1] = y;
	on.at[i + 2] = x - LONG * foot * Math.cos(yaw);
	on.at[i + 3] = y - LONG * foot * Math.sin(yaw);
	on.n += 2;
};

// BOTH FEET DOWN, HIS WEIGHT IS SHARED. A man could stand all of it on the one
// foot, the other out beside him with nothing on it, and he would not fall -
// but he does not: NBA men stood with the ball have six tenths of it or less on
// the heavier foot nine times in ten. So the floor pushes at him from no nearer
// the one foot than leaves so much of it on the other.
const SHARED = 0.34;
// (`much`, how much he stands on them, 0 to 1.)
export const weightShared = ({ n, at }: Soles, much: number): void => {
	if (n < 4 || much <= 0) {
		return;
	}
	for (let k = 0; k < 2; k++) {
		const by =
			((at[4 + k]! + at[6 + k]! - at[k]! - at[2 + k]!) / 2) * SHARED * much;
		at[k]! += by;
		at[2 + k]! += by;
		at[4 + k]! -= by;
		at[6 + k]! -= by;
	}
};

const cross = (
	ax: number,
	ay: number,
	bx: number,
	by: number,
	x: number,
	y: number,
): number => (bx - ax) * (y - ay) - (by - ay) * (x - ax);
// How far from (x, y) it is to the nearest the floor can push at him, with his
// feet so: anywhere between them. (Into `off`.)
export const toFooting = (
	on: Soles,
	x: number,
	y: number,
	foot: number,
	off: { x: number; y: number },
): void => {
	const { n, at } = on;
	off.x = 0;
	off.y = 0;
	// (Between three of the ends of them: in between them.)
	for (let i = 0; i < n - 2; i++) {
		for (let j = i + 1; j < n - 1; j++) {
			for (let k = j + 1; k < n; k++) {
				const ax = at[i * 2]!;
				const ay = at[i * 2 + 1]!;
				const bx = at[j * 2]!;
				const by = at[j * 2 + 1]!;
				const cx = at[k * 2]!;
				const cy = at[k * 2 + 1]!;
				const p = cross(ax, ay, bx, by, x, y);
				const q = cross(bx, by, cx, cy, x, y);
				const r = cross(cx, cy, ax, ay, x, y);
				if ((p > 0 && q > 0 && r > 0) || (p < 0 && q < 0 && r < 0)) {
					return;
				}
			}
		}
	}
	let near = Infinity;
	for (let i = 0; i < n - 1; i++) {
		const ax = at[i * 2]!;
		const ay = at[i * 2 + 1]!;
		for (let j = i + 1; j < n; j++) {
			const dx = at[j * 2]! - ax;
			const dy = at[j * 2 + 1]! - ay;
			const l = dx * dx + dy * dy;
			const u =
				l > 0
					? Math.max(0, Math.min(1, ((x - ax) * dx + (y - ay) * dy) / l))
					: 0;
			const ox = ax + dx * u - x;
			const oy = ay + dy * u - y;
			const d = ox * ox + oy * oy;
			if (d < near) {
				near = d;
				off.x = ox;
				off.y = oy;
			}
		}
	}
	const d = Math.sqrt(near);
	const k = n > 0 && d > HALF_WIDE * foot ? 1 - (HALF_WIDE * foot) / d : 0;
	off.x *= k;
	off.y *= k;
};
