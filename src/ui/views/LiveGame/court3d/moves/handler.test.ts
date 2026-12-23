import { expect, test } from "vitest";
import {
	CROSS_IN,
	CROSS_OUT,
	HANDLER_AT,
	HANDLER_SAYS,
	HANDLER_TOLD,
	type HandlerPiece,
	pickHandler,
	playHandler,
} from "./handler.ts";
import { HANDLERS } from "./handlerFilm.ts";

// A man on his dribble going `f` ahead and `s` to the side the ball is on
// (feet a second), nobody near him, for so many bounces of `beat` ms.
const going = (f: number, s: number, bounces: number, near = 12) => {
	const told = new Float32Array((bounces * 2 + 1) * HANDLER_TOLD);
	for (let k = 0; k < told.length; k += HANDLER_TOLD) {
		told.set(
			[
				f,
				s,
				0,
				0.6,
				Number.NaN,
				Number.NaN,
				near,
				0,
				Number.NaN,
				Number.NaN,
				Number.NaN,
				Number.NaN,
			],
			k,
		);
	}
	return told;
};
const pick = (
	told: Float32Array,
	beat: number,
	cross: number,
	his: number,
	now: number,
) =>
	pickHandler(
		told,
		Array.from({ length: (told.length / HANDLER_TOLD - 1) / 2 }, () => beat),
		cross,
		his,
		now,
	);
const was = (piece: HandlerPiece, beat: number) => {
	const out = new Float32Array(HANDLER_SAYS);
	playHandler(piece, beat, 1, out);
	return out;
};
const WAYS: [number, number][] = [
	[0, 0],
	[5, 0],
	[10, 0],
	[16, 0],
	[2, 5],
	[-4, 0],
];
const luck = (i: number) => (i * 0.61803) % 1;

test("no more bounces than he has, and the same men every time", () => {
	for (const [f, s] of WAYS) {
		for (let i = 0; i < 20; i++) {
			const told = going(f, s, 1 + (i % 4));
			const a = pick(told, 700, 0, luck(i), luck(i * 3));
			expect(a.beats).toBeGreaterThan(0);
			expect(a.beats).toBeLessThanOrEqual(1 + (i % 4));
			expect(pick(told, 700, 0, luck(i), luck(i * 3))).toEqual(a);
		}
	}
});

test("not every man, nor every time, the same one", () => {
	const seen = new Set<string>();
	for (let i = 0; i < 60; i++) {
		const { of, from } = pick(going(5, 0, 2), 700, 0, luck(i), luck(i * 7));
		seen.add(`${of},${from}`);
	}
	expect(seen.size).toBeGreaterThan(5);
});

test("the ball taken across as men who took it across", () => {
	let into = 0;
	let out = 0;
	let n = 0;
	for (const [f, s] of WAYS) {
		for (let i = 0; i < 20; i++) {
			const a = pick(going(f, s, 1), 650, CROSS_IN, luck(i), luck(i * 3));
			const b = pick(going(f, s, 1), 650, CROSS_OUT, luck(i), luck(i * 3));
			into += a.from === 0 && HANDLERS.cross[a.of]! & CROSS_IN ? 1 : 0;
			out +=
				b.from + b.beats === HANDLERS.counts[b.of]! - 1 &&
				HANDLERS.cross[b.of]! & CROSS_OUT
					? 1
					: 0;
			n++;
		}
	}
	expect(into / n).toBeGreaterThan(0.7);
	expect(out / n).toBeGreaterThan(0.7);
});

// (Off film a wrist lost behind another man for a moment is thrown across him:
// none of those kept - at the quickest anybody bounces it.)
test("nobody's arm is thrown from one place to another", () => {
	const arm = (["shN", "elN", "abN", "shF", "elF", "abF"] as const).map(
		(k) => HANDLER_AT[k],
	);
	const step = 1 / 40;
	let worst = 0;
	for (let of = 0; of < HANDLERS.lens.length; of++) {
		const beats = HANDLERS.counts[of]! - 1;
		const piece = { of, from: 0, beats };
		let a = was(piece, 0);
		let b = was(piece, step);
		for (let x = 2 * step; x <= beats; x += step) {
			const c = was(piece, x);
			for (const k of arm) {
				worst = Math.max(worst, Math.abs(c[k]! - 2 * b[k]! + a[k]!));
			}
			a = b;
			b = c;
		}
	}
	expect(worst).toBeLessThan(22);
});

test("the ball down out by him, not under his feet", () => {
	for (let of = 0; of < HANDLERS.lens.length; of++) {
		for (let k = 0; k < HANDLERS.counts[of]!; k++) {
			const at = was({ of, from: 0, beats: 1 }, k);
			const far = Math.hypot(at[HANDLER_AT.spotF]!, at[HANDLER_AT.spotS]!);
			expect(far).toBeGreaterThan(0.2);
			expect(far).toBeLessThan(7);
		}
	}
});
