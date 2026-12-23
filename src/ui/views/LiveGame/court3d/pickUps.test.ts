import { describe, expect, test } from "vitest";
import { type PickUpMan, pickUps } from "./pickUps.ts";

const PERMS = (() => {
	const out: number[][] = [];
	const go = (a: number[], rest: number[]) => {
		if (rest.length === 0) {
			out.push(a);
		}
		for (const [k, x] of rest.entries()) {
			go([...a, x], [...rest.slice(0, k), ...rest.slice(k + 1)]);
		}
	};
	go([], [0, 1, 2, 3, 4]);
	return out;
})();
// Five of each, all in one place: a guard or two, forwards, a center.
const five = (pid0: number): PickUpMan[] =>
	[0, 0, 1, 1.25, 2].map((size, j) => ({
		pid: pid0 + j,
		size,
		across: 25,
		out: 60,
	}));
const off = five(1);
const def = five(11);
const NONE = new Map<number, number>();
const N = 400;
const share = (
	x: Omit<Parameters<typeof pickUps>[3], "had"> & {
		had?: ReadonlyMap<number, number>;
	},
	of: (perm: readonly number[]) => boolean,
	O = off,
) => {
	let n = 0;
	for (let i = 0; i < N; i++) {
		if (of(pickUps(PERMS, O, def, { had: NONE, ...x }, (i + 0.5) / N))) {
			n++;
		}
	}
	return n / N;
};

describe("who picks up whom", () => {
	test("each has the man he had the last time down more often than not", () => {
		const had = new Map(def.map((d, j) => [d.pid, off[(j + 1) % 5]!.pid]));
		const his = (perm: readonly number[]) => perm[1] === 0;
		expect(share({ made: true, had }, his)).toBeGreaterThan(
			1.5 * share({ made: true }, his),
		);
	});

	test("a center is on a center, not a guard", () => {
		expect(share({ made: true }, (p) => p[4] === 4)).toBeGreaterThan(0.6);
		expect(share({ made: true }, (p) => p[0] === 4)).toBeLessThan(0.1);
	});

	test("the nearer man, of two alike", () => {
		const O = off.map((o, j) => (j === 0 ? { ...o, across: 5 } : o));
		const D = def.map((d, j) => (j === 1 ? { ...d, across: 5 } : d));
		let n = 0;
		for (let i = 0; i < N; i++) {
			const p = pickUps(PERMS, O, D, { made: false, had: NONE }, (i + 0.5) / N);
			n += p[0] === 1 ? 1 : 0;
		}
		expect(n / N).toBeGreaterThan(0.7);
	});

	test("whoever has a man already keeps him", () => {
		const has = new Map([[13, 5]]);
		expect(share({ made: false, has }, (p) => p[4] === 2)).toBe(1);
	});

	test("the man who gets the board is seldom on the shooter", () => {
		const on = (p: readonly number[]) => p[2] === 2;
		expect(
			share({ made: false, board: { shooter: 3, by: 13 } }, on),
		).toBeLessThan(0.5 * share({ made: false }, on));
	});
});
