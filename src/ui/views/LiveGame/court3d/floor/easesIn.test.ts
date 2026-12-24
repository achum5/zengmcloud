import { assert, describe, test } from "vitest";
import { easesIn, leadsOf } from "./inGame.ts";

const DT = 0.05;

describe("eased in to a spot he is early to", () => {
	test("there about when he is due, never stood and waiting", () => {
		for (const [pace, D, T] of [
			[15, 32, 4],
			[13, 22, 3],
			[16, 40, 4],
			[11, 15, 2.5],
		] as const) {
			let v = pace;
			let left = D;
			let going = false;
			let hardest = 0;
			for (let t = 0; t < T - DT / 2; t += DT) {
				const slow = easesIn(v, left, T - t);
				going ||= slow > 3.5;
				if (going) {
					v -= slow * DT;
					hardest = Math.max(hardest, slow);
				}
				left -= v * DT;
				if (t < T - 0.5) {
					assert(v > 1.5, `${pace} ft/s, ${D} ft: stood at ${t.toFixed(2)} s`);
				}
			}
			assert(Math.abs(left) < 2, `${left.toFixed(1)} ft off it when due`);
			assert(hardest < 6.5, `braked ${hardest.toFixed(1)} ft/s2`);
		}
	});

	test("a man ahead in his run gives it back on the way, not stood at the end", () => {
		// (Up the floor at 14 ft/s from x = 80 to 20, there after 4.6 s with a
		// second of pulling up, then stood.)
		const runS = 3.8;
		const at = (ms: number) => {
			const t = Math.max(0, ms / 1000);
			const slowing = Math.min(1, Math.max(0, t - runS));
			return {
				x: 80 - 14 * Math.min(t, runS) - 14 * (slowing - slowing ** 2 / 2),
				y: 40,
			};
		};
		const leads = leadsOf(0, { x: 55, y: 40 }, -1, Infinity, at)!;
		const xs = leads.map((lead, j) => at(j * DT * 1000 + lead).x);
		const paces = xs.slice(1).map((x, j) => (xs[j]! - x) / DT);
		const due = (runS + 0.7) / DT;
		for (const [j, pace] of paces.entries()) {
			assert(pace > -0.01, `back the way he came at ${j}`);
			assert(pace < 15, `${pace.toFixed(1)} ft/s, faster than his run`);
			if (j < due - 0.5 / DT) {
				assert(pace > 1.5, `stood at ${(j * DT).toFixed(2)} s, not due yet`);
			}
			if (j >= 4) {
				const slow = (paces[j - 4]! - pace) / (4 * DT);
				assert(slow < 7.5, `braked ${slow.toFixed(1)} ft/s2`);
			}
		}
		// (And with something of his to do on the way, on it by then.)
		const held = leadsOf(0, { x: 55, y: 40 }, -1, 2000, at)!;
		assert(held.length * DT <= 2.05);
		assert(leadsOf(0, { x: 85, y: 40 }, -1, Infinity, at) === undefined);
	});
});
