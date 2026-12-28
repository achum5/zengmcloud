// WHICH WAY HE FACES, LEARNED FROM NBA MEN. A man without the ball turns his
// hips one of two ways: about the ball, WATCHING it, or about the way he goes,
// GOING. Which of the two, how far off it to the rim or to his man, and how
// closely he keeps to it, all hang on where he is and how he is moving: a
// defender running back is as often still turned to the ball as he is on his way,
// a man of the ball's side at the same pace one time in three.
//
// Told by hand once - so much to the ball and so much to the rim, less of it the
// quicker he goes - every man of ours took the same way between the two, half
// turned, where NBA men take the one or the other: defenders on the run back were
// 88 degrees off the ball, theirs 50.
//
// So what he sees goes in - the rim, the ball, his man, how he goes and will be
// going, whose ball it is - and out come both ways, how likely the first is, and
// how close to each men keep. Which he takes, and how far off it he stands, are
// his own (LEARNED FROM FILM in evaluate.ts). Learned from a whole championship
// game's broadcast, everybody's hips about four times a second
// (tools/court3d-facing).

import { FACING_NET } from "./facing.data.ts";

// What he sees, the rim straight ahead of him (x) and the floor to one side of
// that (y): ft, ft/s.
export type FaceSees = {
	// How far the rim is.
	rim: number;
	ball: readonly [number, number];
	man: readonly [number, number] | undefined;
	// How he goes now, and over the next .8 s.
	going: readonly [number, number];
	goes: readonly [number, number];
	offense: boolean;
	// Whose the ball is: in somebody's hands (0), on its way from one man to
	// another (1), shot (2), off the rim and nobody's yet (3) - these two `since`
	// it left the hand (s).
	whose: 0 | 1 | 2 | 3;
	since: number;
};

export const FACE_INPUTS = 19;
// (The ones the other way round in a mirror.)
const MIRRORED = [2, 5, 9, 12] as const;
const seen = new Float64Array(FACE_INPUTS);

const seesInto = (s: FaceSees): void => {
	const unit = (
		at: number,
		x: number,
		y: number,
		least: number,
		most: number,
		per: number,
	) => {
		const far = Math.hypot(x, y);
		const k = Math.max(least, far);
		seen[at] = x / k;
		seen[at + 1] = y / k;
		seen[at + 2] = Math.min(far, most) / per;
	};
	seen[0] = Math.min(s.rim, 40) / 20;
	unit(1, s.ball[0], s.ball[1], 3, 40, 20);
	if (s.man) {
		unit(4, s.man[0], s.man[1], 3, 25, 10);
		seen[7] = 1;
	} else {
		seen.fill(0, 4, 8);
	}
	seen[8] = s.going[0] / 10;
	seen[9] = s.going[1] / 10;
	seen[10] = Math.hypot(s.going[0], s.going[1]) / 10;
	seen[11] = s.goes[0] / 10;
	seen[12] = s.goes[1] / 10;
	seen[13] = s.offense ? 1 : 0;
	for (let i = 0; i < 4; i++) {
		seen[14 + i] = s.whose === i ? 1 : 0;
	}
	seen[18] = s.whose >= 2 ? Math.min(3, Math.max(0, s.since)) / 2 : 0;
};

const { a: A, b: B, c: C } = FACING_NET;
const h1 = new Float64Array(A.length);
const h2 = new Float64Array(B.length);
const out = new Float64Array(C.length);
const layer = (
	w: readonly (readonly number[])[],
	x: Float64Array,
	n: number,
	y: Float64Array,
): void => {
	for (let i = 0; i < w.length; i++) {
		const row = w[i]!;
		let v = row[n]!;
		for (let k = 0; k < n; k++) {
			v += row[k]! * x[k]!;
		}
		y[i] = v;
	}
};
const through = (): void => {
	layer(A, seen, FACE_INPUTS, h1);
	for (let i = 0; i < h1.length; i++) {
		h1[i] = Math.tanh(h1[i]!);
	}
	layer(B, h1, h1.length, h2);
	for (let i = 0; i < h2.length; i++) {
		h2[i] = Math.tanh(h2[i]!);
	}
	layer(C, h2, h2.length, out);
};

export type Faces = {
	// How likely he is to be watching (0 to 1), and the two ways: how far round
	// from the rim (radians), and how closely men keep to it (a von Mises' k).
	watch: number;
	to: number;
	toK: number;
	way: number;
	wayK: number;
};
const TOWARD = 3;
const STOOD = 0.15;
export const facesLike = (s: FaceSees): Faces => {
	seesInto(s);
	const bx = seen[1]!;
	const by = seen[2]!;
	const vx = seen[8]!;
	const vy = seen[9]!;
	through();
	const a0 = out[0]!;
	const a1 = out[1]!;
	const a2 = out[2]!;
	const a3 = out[3]!;
	const a4 = out[4]!;
	// (Seen in a mirror it says the very same, the other way round.)
	for (const i of MIRRORED) {
		seen[i] = -seen[i]!;
	}
	through();
	const v = Math.hypot(vx, vy) + STOOD;
	const wx = (a0 + out[0]!) / 2 + TOWARD * bx;
	const wy = (a1 - out[1]!) / 2 + TOWARD * by;
	const gx = (a2 + out[2]!) / 2 + (TOWARD * vx) / v;
	const gy = (a3 - out[3]!) / 2 + (TOWARD * vy) / v;
	return {
		watch: 1 / (1 + Math.exp(-(a4 + out[4]!) / 2)),
		to: Math.atan2(wy, wx),
		toK: Math.hypot(wx, wy),
		way: Math.atan2(gy, gx),
		wayK: Math.hypot(gx, gy),
	};
};
