import { assert, describe, test } from "vitest";
import { COURT_H, COURT_W, rimX } from "./geometry.ts";
import {
	PAIR_DL,
	PAIR_DR,
	pairFrom,
	pairSpot,
	pairsOf,
	pairWay,
} from "./glassPair.ts";

const H = { x: rimX(0), y: COURT_H / 2 };
const out = H.x > COURT_W / 2 ? -1 : 1;
const R = 0;
const A = 1100;
const still = { x: 0, y: 0 };
const far = (P: { x: number; y: number }) => Math.hypot(P.x - H.x, P.y - H.y);

describe("3D game: the box-out on the glass, on his own man, as NBA men played it", () => {
	test("on the rim's side of his man, up against him, wherever he was on him as it went up", () => {
		// (His man stood 12 ft out on the wing; he 3 ft off him as it went up,
		// or 9 ft back off him in the lane - and there still, by the rim: NBA
		// men sunk that far off theirs were a median 5 ft from the rim as it
		// went up and as it got there, 479 of them.)
		const M = { x: H.x + out * 8.5, y: H.y + 8.5 };
		for (const [P, most] of [
			[{ x: M.x - out * 2, y: M.y - 2 }, 6],
			[{ x: H.x + out * 4, y: H.y + 1 }, 10],
		] as const) {
			const at = pairWay(() => M, H, P, still, R, A, 0.5, 0.5, undefined);
			assert.deepEqual(at(R), P);
			const D = at(A + 300);
			assert.isBelow(far(D), far(M));
			assert.isBelow(Math.hypot(D.x - M.x, D.y - M.y), most);
			assert.isBelow(far(D), far(P) + 2);
			assert.isAtMost(
				Math.hypot(D.x - M.x, D.y - M.y),
				Math.hypot(P.x - M.x, P.y - M.y) + 1.5,
			);
			// (As he was at the last of the table's moments from then on.)
			assert.deepEqual(at(A + 1500), at(A + 4000));
		}
	});

	test("a low draw, or a good rebounder, nearer the rim; a man inside his likelier so still", () => {
		const M = { x: H.x + out * 12, y: H.y };
		const at = (P: { x: number; y: number }, u: number, reb?: number) =>
			far(pairWay(() => M, H, P, still, R, A, u, 0.5, reb)(A + 300));
		const P = { x: M.x - out * 3, y: M.y };
		assert.isBelow(at(P, 0.2), at(P, 0.8));
		assert.isBelow(at(P, 0.5, 1), at(P, 0.5, 0));
		assert.isBelow(at(P, 0.5), at({ x: M.x + out * 3, y: M.y }, 0.5));
	});

	test("in with his man as he goes in to it, at a man's pace, no corner in his way", () => {
		const man = (t: number) => ({
			x: H.x + out * (20 - 14 * Math.min(1, t / (A + 600))),
			y: H.y,
		});
		const V = { x: -out * 5, y: 0 };
		const at = pairWay(
			man,
			H,
			{ x: H.x + out * 17, y: H.y + 1 },
			V,
			R,
			A,
			0.5,
			0.5,
			undefined,
		);
		assert.isBelow(far(at(A + 600)), 7);
		let was: { x: number; y: number } | undefined;
		for (let t = R; t < A + 600; t += 20) {
			const p = at(t);
			const q = at(t + 20);
			const v = { x: (q.x - p.x) / 0.02, y: (q.y - p.y) / 0.02 };
			assert.isBelow(Math.hypot(v.x, v.y), 16);
			if (was) {
				assert.isBelow(Math.hypot(v.x - was.x, v.y - was.y), 2.5);
			} else {
				assert.closeTo(v.x, V.x, 1);
			}
			was = v;
		}
	});

	test("read off where they are and back again; never through the rim or off the floor", () => {
		for (const side of [1, -1]) {
			const M = { x: H.x + out * 9, y: H.y + side * 6 };
			const D = { x: H.x + out * 5, y: H.y + side * 4 };
			const { dr, dl } = pairFrom(D, M, H);
			const q = pairSpot(M, H, dr, dl);
			assert.closeTo(q.x, D.x, 1e-6);
			assert.closeTo(q.y, D.y, 1e-6);
		}
		const M = { x: H.x + out, y: 0.5 };
		for (const [dr, dl] of [
			[-30, 0],
			[0, 30],
			[0, -30],
			[20, 20],
		] as const) {
			const D = pairSpot(M, H, dr, dl);
			assert.isAtLeast(far(D), 1.49);
			assert.isTrue(D.x >= 0 && D.x <= COURT_W && D.y >= 0 && D.y <= COURT_H);
		}
		for (const q of [
			...PAIR_DR.flat(1).flat(1).flat(1),
			...PAIR_DL.flat(1).flat(1),
		]) {
			for (let i = 1; i < q.length; i++) {
				assert.isAtLeast(q[i]!, q[i - 1]!);
			}
		}
	});

	test("each of theirs matched to the nearest of the shooter's in all", () => {
		const os = [0, 1, 2, 3, 4].map((i) => ({ pid: i, p: { x: 10 * i, y: 0 } }));
		const ds = [4, 2, 0, 3, 1].map((i) => ({
			pid: 10 + i,
			p: { x: 10 * i + 1, y: 2 },
		}));
		const m = pairsOf(os, ds);
		for (let i = 0; i < 5; i++) {
			assert.strictEqual(m.get(10 + i), i);
		}
		assert.strictEqual(pairsOf(os, ds.slice(1)).size, 0);
	});
});
