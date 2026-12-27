import { expect, test } from "vitest";
import {
	HANDLER_AT,
	HANDLER_SAYS,
	HANDLER_TOLD,
	type HandlerPiece,
	pickHandler,
	playHandler,
	spotHandled,
} from "./handler.ts";
import { HANDLERS } from "./handlerFilm.ts";

// A man on his dribble going `f` ahead and `s` to his left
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
// (`hands`: before the first of them, through each, and after the last, "R",
// "L" or "-" for none.)
const pick = (
	told: Float32Array,
	beat: number,
	hands: string,
	his: number,
	now: number,
) =>
	pickHandler(
		told,
		Array.from({ length: (told.length / HANDLER_TOLD - 1) / 2 }, () => beat),
		Array.from(hands, (h) => (h === "R" ? 0 : h === "L" ? 1 : -1)),
		his,
		now,
	);
const was = (piece: HandlerPiece, beat: number) => {
	const out = new Float32Array(HANDLER_SAYS);
	playHandler(piece, beat, 1, out, [0, 0]);
	return out;
};
// (The hand one of those men had it in over that part of his, in ours.)
const handIn = ({ of, from, mirror }: HandlerPiece, k: number) => {
	const h = HANDLERS.hands[of]![from + 1 + k]!;
	return !mirror || h === "-" ? h : h === "R" ? "L" : "R";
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
			const a = pick(told, 700, "R".repeat(3 + (i % 4)), luck(i), luck(i * 3));
			expect(a.beats).toBeGreaterThan(0);
			expect(a.beats).toBeLessThanOrEqual(1 + (i % 4));
			expect(
				pick(told, 700, "R".repeat(3 + (i % 4)), luck(i), luck(i * 3)),
			).toEqual(a);
		}
	}
});

test("not every man, nor every time, the same one", () => {
	const seen = new Set<string>();
	for (let i = 0; i < 60; i++) {
		const { of, from } = pick(
			going(5, 0, 2),
			700,
			"RRRR",
			luck(i),
			luck(i * 7),
		);
		seen.add(`${of},${from}`);
	}
	expect(seen.size).toBeGreaterThan(5);
});

test("in his hands, bounce by bounce, whichever they are", () => {
	for (const hands of ["RRLLR", "LLRRR", "RLRLL", "LLLLR"]) {
		for (const [f, s] of WAYS) {
			for (let i = 0; i < 10; i++) {
				const a = pick(going(f, s, 3), 600, hands, luck(i), luck(i * 3));
				for (let k = 0; k < a.beats; k++) {
					expect(handIn(a, k)).toBe(hands[k + 1]);
				}
			}
		}
	}
});

test("one man from before he takes it across to after", () => {
	let through = 0;
	let n = 0;
	for (const [f, s] of WAYS) {
		for (let i = 0; i < 20; i++) {
			const a = pick(going(f, s, 4), 600, "RRLLLL", luck(i), luck(i * 3));
			through += a.beats > 1 ? 1 : 0;
			n++;
		}
	}
	expect(through / n).toBeGreaterThan(0.9);
});

test("the same the other way round with it in his other hand", () => {
	for (let i = 0; i < 20; i++) {
		const a = pick(going(6, 2, 2), 600, "RRRL", luck(i), luck(i * 3));
		const b = pick(going(6, -2, 2), 600, "LLLR", luck(i), luck(i * 3));
		expect(b).toEqual({ ...a, mirror: !a.mirror });
		const p = was(a, 0.6);
		const q = was(b, 0.6);
		expect(q[HANDLER_AT.lean]).toBeCloseTo(p[HANDLER_AT.lean]!);
		expect(q[HANDLER_AT.twist]).toBeCloseTo(-p[HANDLER_AT.twist]!);
		expect(q[HANDLER_AT.abF]).toBeCloseTo(p[HANDLER_AT.abN]!);
	}
});

test("held as he was at any pace, his bounces' part of it only stood", () => {
	const stood = new Float32Array(HANDLER_SAYS);
	const runs = new Float32Array(HANDLER_SAYS);
	let quick = 0;
	let off = 0;
	let n = 0;
	for (let of = 0; of < HANDLERS.lens.length; of++) {
		const beats = HANDLERS.hands[of]!.length - 2;
		const piece = { of, from: 0, beats, mirror: false };
		for (let x = 0; x <= beats; x += 0.1) {
			playHandler(piece, x, 1, stood, [0, 0]);
			playHandler(piece, x, 0, runs, [0, 0]);
			const d = stood[HANDLER_AT.lean]! - runs[HANDLER_AT.lean]!;
			quick += Math.abs(d);
			off += d;
			n++;
		}
	}
	expect(quick / n).toBeGreaterThan(0.5);
	expect(Math.abs(off / n)).toBeLessThan(0.3);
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
		const beats = HANDLERS.hands[of]!.length - 2;
		const piece = { of, from: 0, beats, mirror: false };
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
	expect(worst).toBeLessThan(24);
});

test("the ball down out by him, not under his feet", () => {
	const at: [number, number] = [0, 0];
	let side = 0;
	let n = 0;
	for (let of = 0; of < HANDLERS.lens.length; of++) {
		for (const mirror of [false, true]) {
			for (let k = 0; k < HANDLERS.hands[of]!.length - 1; k++) {
				spotHandled({ of, from: 0, beats: 1, mirror }, k, at);
				expect(Math.hypot(at[0], at[1])).toBeGreaterThan(0.2);
				expect(Math.hypot(at[0], at[1])).toBeLessThan(7);
				side += at[1] > 0 ? 1 : 0;
				n++;
			}
		}
	}
	expect(side / n).toBeGreaterThan(0.85);
});
