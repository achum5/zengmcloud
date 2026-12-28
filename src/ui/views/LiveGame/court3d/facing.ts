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

// (Each one's own numbers in a row, the one by itself last: see facing.data.ts.)
const flat = (w: readonly (readonly number[])[]) => Float64Array.from(w.flat());
const { a, b, c } = FACING_NET;
const A = flat(a);
const B = flat(b);
const C = flat(c);
const WIDE = b.length;
const OUT = c.length;
// As good as a tanh, in a few sums.
const bend = (x0: number): number => {
	const x = x0 > 3 ? 3 : x0 < -3 ? -3 : x0;
	const xx = x * x;
	return (x * (27 + xx)) / (27 + 9 * xx);
};
// The same man, and the same in a mirror: what comes in of him is the same but for
// the MIRRORED, so those are summed by themselves, once for both.
const h1 = new Float64Array(WIDE);
const m1 = new Float64Array(WIDE);
const h2 = new Float64Array(WIDE);
const said = new Float64Array(OUT);
const mirrorSaid = new Float64Array(OUT);
const on = (h: Float64Array, out: Float64Array): void => {
	for (let i = 0, k = 0; i < WIDE; i++) {
		let v = 0;
		for (let j = 0; j < WIDE; j++, k++) {
			v += B[k]! * h[j]!;
		}
		h2[i] = bend(v + B[k++]!);
	}
	for (let i = 0, k = 0; i < OUT; i++) {
		let v = 0;
		for (let j = 0; j < WIDE; j++, k++) {
			v += C[k]! * h2[j]!;
		}
		out[i] = v + C[k++]!;
	}
};
const through = (): void => {
	for (let i = 0; i < WIDE; i++) {
		const row = i * (FACE_INPUTS + 1);
		let v = A[row + FACE_INPUTS]!;
		for (let j = 0; j < FACE_INPUTS; j++) {
			v += A[row + j]! * seen[j]!;
		}
		let turns = 0;
		for (const j of MIRRORED) {
			turns += A[row + j]! * seen[j]!;
		}
		h1[i] = bend(v);
		m1[i] = bend(v - 2 * turns);
	}
	on(h1, said);
	on(m1, mirrorSaid);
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
	through();
	// (Seen in a mirror it says the very same, the other way round.)
	const mean = (i: number, by: 1 | -1) => (said[i]! + by * mirrorSaid[i]!) / 2;
	const vx = seen[8]!;
	const vy = seen[9]!;
	const v = Math.hypot(vx, vy) + STOOD;
	const wx = mean(0, 1) + TOWARD * seen[1]!;
	const wy = mean(1, -1) + TOWARD * seen[2]!;
	const gx = mean(2, 1) + (TOWARD * vx) / v;
	const gy = mean(3, -1) + (TOWARD * vy) / v;
	return {
		watch: 1 / (1 + Math.exp(-mean(4, 1))),
		to: Math.atan2(wy, wx),
		toK: Math.hypot(wx, wy),
		way: Math.atan2(gy, gx),
		wayK: Math.hypot(gx, gy),
	};
};
