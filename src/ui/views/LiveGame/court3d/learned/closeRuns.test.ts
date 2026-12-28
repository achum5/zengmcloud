import { expect, test } from "vitest";
import {
	closeRunTo,
	onFloor,
	pickRun,
	RUN_FROM,
	RUN_TILL,
	runAt,
	shotFrame,
} from "./closeRuns.ts";

const RIM = { x: 5.25, y: 25 };
const MID = { x: 47, y: 25 };
const far = (a: { x: number; y: number }, b: { x: number; y: number }) =>
	Math.hypot(a.x - b.x, a.y - b.y);

test("a run read back is a man's: smooth, and no faster than one goes", () => {
	for (let i = 0; i < 640; i++) {
		let was = runAt(i, RUN_FROM, { x: 0, y: 0 });
		expect(far(was, { x: 0, y: 0 })).toBeLessThan(45);
		for (let t = RUN_FROM + 50; t <= RUN_TILL; t += 50) {
			const q = runAt(i, t, { x: 0, y: 0 });
			expect(far(q, was)).toBeLessThan(28 * 0.05);
			was = q;
		}
	}
});

test("a man coming hard is on the run of one who was, on either side and at either end", () => {
	for (const [rim, S] of [
		[RIM, { x: 14, y: 46 }],
		[RIM, { x: 14, y: 4 }],
		[
			{ x: 88.75, y: 25 },
			{ x: 80, y: 46 },
		],
	] as const) {
		const F = shotFrame(S, rim, MID);
		const P = onFloor(F, { x: 6, y: -2 });
		const to = onFloor(F, { x: 0, y: 0 });
		const V = {
			x: ((to.x - P.x) / far(to, P)) * 11,
			y: ((to.y - P.y) / far(to, P)) * 11,
		};
		const i = pickRun(F, P, V, 0, { made: false }, 0.4);
		expect(i).toBeGreaterThanOrEqual(0);
		const q = onFloor(F, runAt(i, 0, { x: 0, y: 0 }));
		const q1 = onFloor(F, runAt(i, 100, { x: 0, y: 0 }));
		expect(far(q, P)).toBeLessThan(3);
		expect(far(q1, q) / 0.1).toBeGreaterThan(7);
		// (The same man for the same draw.)
		expect(pickRun(F, P, V, 0, { made: false }, 0.4)).toBe(i);
	}
});

test("he takes up a run from where he is, and stays on it while he can", () => {
	const S = { x: 14, y: 46 };
	const F = shotFrame(S, RIM, MID);
	const rel = 40;
	let P = onFloor(F, { x: 14, y: -6 });
	const his = () => S;
	const first = closeRunTo(
		undefined,
		7,
		rel - 12,
		0,
		rel,
		F,
		P,
		{ x: 0, y: 8 },
		0.8,
		his,
		() => 0.5,
	)!;
	expect(far(first.to, P)).toBeLessThan(1e-3);
	let on = first.on;
	let drawn = 0;
	for (let t = rel - 12; t < rel; t += 2) {
		const next = closeRunTo(
			on,
			7,
			t,
			2,
			rel,
			F,
			P,
			{ x: 0, y: 8 },
			0.8,
			his,
			() => {
				drawn += 1;
				return 0.5;
			},
		)!;
		on = next.on;
		P = next.to;
	}
	expect(drawn).toBeLessThanOrEqual(1);
	expect(far(P, S)).toBeLessThan(far(first.to, S));
});

test("to block it, most are in front of him or beside him, as NBA men were", () => {
	const S = { x: 9, y: 25 };
	const F = shotFrame(S, RIM, MID);
	const P = onFloor(F, { x: 1, y: -7 });
	const V = { x: 0, y: 0 };
	let behind = 0;
	const N = 100;
	for (let k = 0; k < N; k++) {
		const so = { had: 1, his: { x: 18, y: 26 }, then: { x: 14, y: 25 } };
		const u = (k + 0.5) / N;
		const i = pickRun(F, P, V, -800, so, 0.4, undefined, u);
		expect(i).toBeGreaterThanOrEqual(0);
		const q = runAt(i, 100, { x: 0, y: 0 });
		if (q.x < -0.5 * Math.hypot(q.x, q.y)) {
			behind += 1;
		}
	}
	expect(behind).toBeGreaterThan(3);
	expect(behind).toBeLessThan(25);
});
