import { expect, test } from "vitest";
import { onFloor, shotFrame } from "./closeRuns.ts";
import {
	goShotRun,
	pickShotRun,
	SHOT_RUN_FROM,
	SHOT_RUN_ON,
	SHOT_RUN_TILL,
	shotRunAt,
} from "./shotRuns.ts";

const RIM = { x: 5.25, y: 25 };
const MID = { x: 47, y: 25 };
const far = (a: { x: number; y: number }, b: { x: number; y: number }) =>
	Math.hypot(a.x - b.x, a.y - b.y);

test("a way to a shot is a man's: smooth, no faster than one goes, and he lets it go at its spot", () => {
	for (let i = 0; i < 640; i++) {
		expect(far(shotRunAt(i, 0, { x: 0, y: 0 }), { x: 0, y: 0 })).toBe(0);
		let was = shotRunAt(i, SHOT_RUN_FROM, { x: 0, y: 0 });
		for (let t = SHOT_RUN_FROM + 50; t <= SHOT_RUN_TILL; t += 50) {
			const q = shotRunAt(i, t, { x: 0, y: 0 });
			expect(far(q, was)).toBeLessThan(25 * 0.05);
			was = q;
		}
		// (Slow enough by then to go up off both feet.)
		expect(
			far(shotRunAt(i, -100, { x: 0, y: 0 }), { x: 0, y: 0 }),
		).toBeLessThan(1);
	}
});

test("a man still coming is on the way of one who was, on either side and at either end", () => {
	for (const [rim, S] of [
		[RIM, { x: 14, y: 46 }],
		[RIM, { x: 14, y: 4 }],
		[
			{ x: 88.75, y: 25 },
			{ x: 80, y: 46 },
		],
	] as const) {
		const F = shotFrame(S, rim, MID);
		const P = onFloor(F, { x: -3, y: 5 });
		const V = {
			x: ((S.x - P.x) / far(S, P)) * 5,
			y: ((S.y - P.y) / far(S, P)) * 5,
		};
		const i = pickShotRun(F, P, V, -1200, 0.8, 0.4);
		expect(i).toBeGreaterThanOrEqual(0);
		const q = onFloor(F, shotRunAt(i, -1200, { x: 0, y: 0 }));
		expect(far(q, P)).toBeLessThan(3);
		// (The same man for the same draw.)
		expect(pickShotRun(F, P, V, -1200, 0.8, 0.4)).toBe(i);
	}
});

test("he takes one up from where he is, stays on it, and it takes him to his spot", () => {
	const S = { x: 14, y: 46 };
	const F = shotFrame(S, RIM, MID);
	const rel = 40;
	let P = onFloor(F, { x: -4, y: 9 });
	let V = { x: 0, y: 0 };
	let on: Parameters<typeof goShotRun>[0];
	let drawn = 0;
	for (let t = rel - SHOT_RUN_ON; t < rel; t += 1) {
		const next = goShotRun(on, t, 1, rel, F, P, V, 0.9, undefined, () => {
			drawn += 1;
			return 0.5;
		})!;
		on = next.on;
		V = { x: (next.to.x - P.x) * 10, y: (next.to.y - P.y) * 10 };
		expect(Math.hypot(V.x, V.y)).toBeLessThan(25);
		P = next.to;
	}
	expect(drawn).toBe(1);
	expect(far(P, S)).toBeLessThan(0.05);
});
