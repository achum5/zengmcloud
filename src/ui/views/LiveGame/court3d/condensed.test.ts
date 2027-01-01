import { assert, describe, test } from "vitest";
import { compile, fakeGame, gidOf } from "./testGame.ts";
import { CONDENSED_KEYS, isCondensedKeys, planCondensed } from "./condensed.ts";
import { fastAt } from "./pictureSpeed.ts";
import { compileCourtPart } from "./director.ts";
import { mergeCourt, partsOf, type Staged } from "./parts.ts";
import type { KeySegment } from "./keyPlays.ts";

const watchMs = (tl: any, segs: { t0: number; t1: number }[]) => {
	let ms = 0;
	for (const s of segs) {
		for (let t = s.t0; t < s.t1; t += 50) {
			ms += Math.min(50, s.t1 - t) / fastAt(tl, t);
		}
	}
	return ms;
};

describe("3D condensed game", () => {
	const { tl, events } = compile("condensed", 140);
	const typeOf = (i: number) => events[i]!.type as string;

	test("every trip is in it, in order, and none of the time between", () => {
		const whole = watchMs(tl, [{ t0: 0, t1: tl.end }]);
		{
			const plan = planCondensed(tl, events);
			assert.strictEqual(plan[0]!.t0, 0);
			assert.strictEqual(plan.at(-1)!.t1, tl.end);
			plan.forEach((s, k) => {
				assert.isBelow(s.t0, s.t1);
				assert.isFalse(s.close);
				if (k > 0) {
					assert.isAbove(s.t0, plan[k - 1]!.t1);
					assert.isAtLeast(s.cursor, plan[k - 1]!.cursor);
				}
			});
			// Every shot, turnover and free throw is shown going up / happening.
			for (const b of tl.beats) {
				const type = typeOf(b.i);
				if (/^(fga|tov$|ft$|missFt$)/.test(type)) {
					assert.isTrue(
						plan.some((s) => s.t0 <= b.actionStart && s.t1 > b.actionStart),
						`${type} at ${b.actionStart}`,
					);
				}
			}
			// (Well under watching the whole game, dead time run through
			// fast: about 20 minutes of a real game's 45.)
			assert.isBelow(watchMs(tl, plan), whole * 0.6);
		}
	}, 60_000);

	test("as another device says it shows it", () => {
		assert.isTrue(isCondensedKeys(CONDENSED_KEYS));
		assert.isFalse(isCondensedKeys(""));
		assert.isFalse(isCondensedKeys('{"on":true,"minutes":3}'));
		assert.isFalse(isCondensedKeys("not json"));
	});

	// Staged a period at a time (see parts.ts): each period planned as it
	// comes, and what was planned of the game so far stays as it was.
	test("staged a period at a time: the plan so far stays", () => {
		const { events, players } = fakeGame("spread", 88);
		const input = { events, players, gid: gidOf("spread") };
		const parts = partsOf(events);
		const staged: Staged[] = [];
		const plans: KeySegment[][] = [];
		for (let k = 0; k < parts.length; k++) {
			const part = compileCourtPart(input, parts[k]!, k === parts.length - 1);
			part.staging = 1;
			const m = staged.at(-1);
			staged.push(m ? mergeCourt(m, part) : part);
			plans.push(planCondensed(staged.at(-1)!, events));
		}
		const whole = plans.at(-1)!;
		assert.strictEqual(whole.at(-1)!.t1, staged.at(-1)!.end);
		for (let k = 0; k < parts.length - 1; k++) {
			const so = plans[k]!;
			assert.isAbove(so.length, 1, `part ${k + 1}`);
			assert.deepEqual(so, whole.slice(0, so.length), `part ${k + 1}`);
			assert.isBelow(so.at(-1)!.t1, staged[k]!.end, `part ${k + 1}`);
		}
	}, 120_000);
});
