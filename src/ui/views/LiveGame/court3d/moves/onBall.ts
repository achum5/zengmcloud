// THE HANDS OF THE MAN GUARDING THE BALL, OFF FILM. Off the ball a man lets
// his arms go as he goes (see bearing.ts); on it they work: a hand reached out
// at the ball or at the man, both out wide in the lane, both down in front of
// his knees - and his chest further down over them. What they do is not one
// answer for one moment: of two men in the same spot, one has a hand out and
// one has both low. A net told to say what men do says the middle of all of
// it, which is no man's - both arms hung at his sides. So this keeps the men
// themselves (onBallFilm.ts: near a hundred of them off two games, their arms
// only) and has him do as one of those who were most as he is - where his man
// is, which side the ball is on, how he is going - for a while, then another.
//
// Sizes are a typical man's, feet; the way he faces is ahead, his left is
// positive.

import { ON_BALL } from "./onBallFilm.ts";

// What it is told: his man, ahead and to his left; how far to the left of his
// man the ball is, as he looks at him; and how he is going, ahead and to his
// left (feet a second).
const TOLD = 5;
// What it says: each arm (his right, then his left) - its upper half forward
// of straight down, whatever his chest does; its elbow; out from his side; its
// elbow swung out - and how far down his chest is (degrees).
const SAYS = 9;
const WIDTH = TOLD + SAYS;
// How near is alike, of each of TOLD.
const ALIKE = [1.5, 1.5, 0.7, 3.5, 3.5] as const;
// How much of which one he does as is his own pick, over how alike they are.
const PICK = 1.3;
// How much he does as that one, not as the middle of a few of them.
const SHARP = 3.5;
// And of that, how much is the same all game.
const HABIT = 0.35;
// He goes from one to another every so often (ms).
export const HANDS_WHILE = 1500;

// Each of them, and each the other way round.
type Men = { n: number; told: Float32Array; says: Float32Array };
let men: Men | undefined;
const menNow = (): Men => {
	if (men) {
		return men;
	}
	const bytes = Uint8Array.from(atob(ON_BALL.data), (c) => c.charCodeAt(0));
	const ints = new Int16Array(bytes.buffer);
	const n = ON_BALL.men * 2;
	const told = new Float32Array(n * TOLD);
	const says = new Float32Array(n * SAYS);
	for (let i = 0; i < ON_BALL.men; i++) {
		const at = (k: number) => ints[i * WIDTH + k]!;
		for (let k = 0; k < TOLD; k++) {
			const v = at(k) / 100 / ALIKE[k]!;
			told[i * 2 * TOLD + k] = v;
			told[(i * 2 + 1) * TOLD + k] = k === 0 || k === 3 ? v : -v;
		}
		for (let k = 0; k < SAYS; k++) {
			const v = at(TOLD + k) / 10;
			says[i * 2 * SAYS + k] = v;
			says[(i * 2 + 1) * SAYS + (k < 8 ? (k + 4) % 8 : k)] = v;
		}
	}
	men = { n, told, says };
	return men;
};

// Which of them he would rather do as, for a while: `unit`, a number from 0 to
// 1 for each k.
export const handsPick = (unit: (k: number) => number): Float32Array => {
	const { n } = menNow();
	const out = new Float32Array(n);
	for (let i = 0; i < n; i++) {
		// (As the biggest of many is spread, so the one picked is one of them
		// as often as it is alike.)
		out[i] = -Math.log(-Math.log(0.001 + 0.998 * unit(i)));
	}
	return out;
};

export type HandsTold = [number, number, number, number, number];
const LIKE = new Float32Array(ON_BALL.men * 2);
// How his arms are, told so: SAYS' numbers into `out`. `habit`: his own pick
// all game; `was` and `next`: this while's and the one it goes over to, `e` of
// the way there.
export const onBallHands = (
	told: Readonly<HandsTold>,
	habit: Float32Array,
	was: Float32Array,
	next: Float32Array,
	e: number,
	out: Float32Array,
) => {
	const m = menNow();
	const at0 = told[0] / ALIKE[0];
	const at1 = told[1] / ALIKE[1];
	const at2 = told[2] / ALIKE[2];
	const at3 = told[3] / ALIKE[3];
	const at4 = told[4] / ALIKE[4];
	let most = -Infinity;
	for (let i = 0, o = 0; i < m.n; i++, o += TOLD) {
		const d0 = at0 - m.told[o]!;
		const d1 = at1 - m.told[o + 1]!;
		const d2 = at2 - m.told[o + 2]!;
		const d3 = at3 - m.told[o + 3]!;
		const d4 = at4 - m.told[o + 4]!;
		const v =
			PICK *
				(HABIT * habit[i]! +
					(1 - HABIT) * (was[i]! + (next[i]! - was[i]!) * e)) -
			(d0 * d0 + d1 * d1 + d2 * d2 + d3 * d3 + d4 * d4) / 2;
		LIKE[i] = v;
		most = Math.max(most, v);
	}
	out.fill(0);
	let all = 0;
	for (let i = 0; i < m.n; i++) {
		const u = (LIKE[i]! - most) * SHARP;
		if (u > -6) {
			const w = Math.exp(u);
			all += w;
			for (let k = 0; k < SAYS; k++) {
				out[k] = out[k]! + w * m.says[i * SAYS + k]!;
			}
		}
	}
	for (let k = 0; k < SAYS; k++) {
		out[k] = out[k]! / all;
	}
};
export const HANDS_SAYS = SAYS;
