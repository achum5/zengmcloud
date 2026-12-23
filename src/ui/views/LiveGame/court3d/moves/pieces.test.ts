import { expect, test } from "vitest";
import {
	LOOK_MS,
	PIECE_ARMS,
	PIECE_AT,
	PIECE_SAYS,
	PIECE_TOLD,
	type Piece,
	pickPiece,
	playPiece,
} from "./pieces.ts";
import { SAYS } from "./bearing.ts";

const at = (name: (typeof SAYS)[number]) =>
	PIECE_AT.indexOf(SAYS.indexOf(name));
const MOMENTS = 9;
const EVERY = 3;
const LONG = 25;
// A man going `f` ahead and `s` to his left (feet a second), turning `turn`
// radians a second to his left, his feet a stride of so many seconds apart -
// or none told, up off the floor.
const going = (f: number, s: number, turn = 0, stride = 0.7, feet = true) => {
	const told = new Float32Array(MOMENTS * PIECE_TOLD);
	for (let k = 0; k < MOMENTS; k++) {
		const u = (k * EVERY * LOOK_MS) / 1000 / stride;
		const round = (x: number) => 2 * (x - Math.floor(x));
		told.set(
			[
				f,
				s,
				turn,
				0.3,
				feet ? round(u) : Number.NaN,
				feet ? round(u + 0.5) : Number.NaN,
			],
			k * PIECE_TOLD,
		);
	}
	return told;
};
const pick = (told: Float32Array, his: number, now: number) =>
	pickPiece(told, MOMENTS, EVERY, LONG, his, now);
const was = (piece: Piece, looks: number) => {
	const out = new Float32Array(PIECE_SAYS);
	playPiece(piece, looks, 1, 1, out);
	return out;
};
const spread = (a: number[]) => {
	const m = a.reduce((x, y) => x + y, 0) / a.length;
	return Math.sqrt(a.reduce((x, y) => x + (y - m) ** 2, 0) / a.length);
};
const WAYS: [number, number][] = [
	[0, 0],
	[4, 0],
	[9, 0],
	[16, 0],
	[0, 6],
	[-6, 0],
];
const luck = (i: number) => (i * 0.61803) % 1;
// (One of many going about so: no two at just the one pace, or in step.)
const oneOf = (i: number, f: number, s: number) => {
	const pace = 0.75 + luck(7 * i) / 2;
	return going(
		f * pace,
		s * pace,
		luck(11 * i + 3) - 0.5,
		0.6 + luck(13 * i) / 5,
	);
};

test("the same man going the same way does the same, asked again", () => {
	for (const [f, s] of WAYS) {
		expect(pick(going(f, s), 0.3, 0.7)).toEqual(pick(going(f, s), 0.3, 0.7));
	}
});

test("men going alike don't all do the same", () => {
	for (const [f, s] of WAYS) {
		const did = new Set<number>();
		for (let i = 0; i < 40; i++) {
			did.add(pick(oneOf(i, f, s), luck(i), luck(3 * i + 1)).look);
		}
		expect(did.size, `${f},${s}`).toBeGreaterThan(12);
	}
});

// (Film, inside a second and a half: his elbows 11 degrees either way of
// their middle standing about, 18 going - half of it what his feet don't say.)
test("his arms move as a man's do, and nothing of him jumps", () => {
	const all: number[] = [];
	for (const [f, s] of WAYS) {
		const elbows: number[] = [];
		for (let i = 0; i < 40; i++) {
			const piece = pick(oneOf(i, f, s), luck(i), luck(3 * i + 1));
			let last = was(piece, 0);
			const bent: number[] = [];
			for (let ms = 1000 / 60; ms < 1500; ms += 1000 / 60) {
				const q = was(piece, ms / LOOK_MS);
				for (let k = 0; k < PIECE_SAYS; k++) {
					// (A sixtieth of a second: 1,000 degrees a second in an arm, 200
					// in his trunk.)
					expect(
						Math.abs(q[k]! - last[k]!),
						`${f},${s} part ${k}`,
					).toBeLessThan(PIECE_ARMS[k] ? 16 : 3.5);
				}
				bent.push(q[at("elN")]!);
				last = q;
			}
			elbows.push(spread(bent));
		}
		all.push(...elbows);
		expect(elbows.sort((x, y) => x - y)[20], `${f},${s}`).toBeGreaterThan(5);
	}
	expect(all.sort((x, y) => x - y)[all.length >> 1]).toBeLessThan(20);
});

test("turned the other way round, it is his other arm's", () => {
	const look = pick(going(9, 0), 0.2, 0.4).look;
	const one = was({ look, turned: false }, 7.3);
	const other = was({ look, turned: true }, 7.3);
	expect(other[at("elN")]).toBeCloseTo(one[at("elF")]!, 4);
	expect(other[at("abF")]).toBeCloseTo(one[at("abN")]!, 4);
	expect(other[at("twist")]).toBeCloseTo(-one[at("twist")]!, 4);
	expect(other[at("lean")]).toBeCloseTo(one[at("lean")]!, 4);
});

test("a man up off the floor has no feet to go by, and does as men going so do", () => {
	for (const [f, s] of WAYS) {
		const did = new Set<number>();
		for (let i = 0; i < 20; i++) {
			const piece = pick(going(f, s, 0, 0.7, false), luck(i), luck(5 * i + 2));
			did.add(piece.look);
			expect(was(piece, 3).every(Number.isFinite)).toBe(true);
		}
		expect(did.size, `${f},${s}`).toBeGreaterThan(3);
	}
});

// (Both arms held wide 1 to 2% of the time on film - one man asking what the
// whistle was for was left out of it: a man in the game would for nothing.)
test("nobody goes about with both arms held wide", () => {
	let wide = 0;
	let looks = 0;
	for (const [f, s] of WAYS) {
		for (let i = 0; i < 60; i++) {
			const piece = pick(oneOf(i, f, s), luck(i), luck(3 * i + 1));
			for (let k = 0; k < LONG; k++) {
				const q = was(piece, k);
				wide += q[at("abN")]! > 14 && q[at("abF")]! > 14 ? 1 : 0;
				looks++;
			}
		}
	}
	expect(wide / looks).toBeLessThan(0.03);
});
