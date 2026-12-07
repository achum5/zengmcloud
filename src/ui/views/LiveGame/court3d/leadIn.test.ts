import { assert, describe, test } from "vitest";
import { CORE_MS, graphicAt, OPEN_HOLD, segAt } from "./leadIn.ts";
import { warmupMoment } from "./pregame.ts";
import {
	leadInTime,
	planShow,
	showAim,
	showEndsAt,
	warmAt,
} from "./pregameShow.ts";
import { fakeGame, gidOf } from "./testGame.ts";

const leadIn = (seed: string) => {
	const { players } = fakeGame(seed, 30);
	const starters = ([0, 1] as const).map((side) =>
		players
			.filter((p) => p.team === side)
			.slice(0, 5)
			.map((p) => p.pid),
	) as [number[], number[]];
	return planShow(players, gidOf(seed), { starters });
};
const keyed = (seed: string) => {
	const { players } = fakeGame(seed, 30);
	const starters = ([0, 1] as const).map((side) =>
		players
			.filter((p) => p.team === side)
			.slice(0, 5)
			.map((p) => p.pid),
	) as [number[], number[]];
	const keys: [number, number] = [starters[0][3]!, starters[1][1]!];
	return { plan: planShow(players, gidOf(seed), { starters, keys }), keys };
};

describe("the broadcast's lead-in", () => {
	test("the open, the matchup bar, each side's key man, then each side's starters", () => {
		assert.strictEqual(graphicAt(0), "open");
		assert.strictEqual(segAt(0).kind, "open");
		const seen = new Set<string | undefined>();
		for (let t = 0; t < CORE_MS; t += 100) {
			seen.add(graphicAt(t));
		}
		assert.deepEqual(
			[...seen],
			["open", undefined, "matchup", "key0", "key1", "starters0", "starters1"],
		);
		// Still staging: more looks round the building, the bar back up.
		assert.strictEqual(segAt(CORE_MS).kind, "wide");
		assert.strictEqual(graphicAt(CORE_MS + 2000), "matchup");
	});

	test("never over before the whole of it has been on, or the game is in", () => {
		const plan = leadIn("lead-a");
		assert.strictEqual(showEndsAt(undefined, plan), Infinity);
		assert.strictEqual(showEndsAt(2000, plan), CORE_MS);
		assert.strictEqual(showEndsAt(CORE_MS + 5000, plan), CORE_MS + 5000);
	});

	test("its open held while the picture is still black, then on from there", () => {
		const plan = leadIn("lead-b");
		assert.strictEqual(leadInTime(plan, 2000, false), 2000);
		assert.strictEqual(leadInTime(plan, 9000, false), OPEN_HOLD);
		assert.strictEqual(leadInTime(plan, 10_000, true), OPEN_HOLD + 1000);
		// (And its end with it.)
		assert.strictEqual(showEndsAt(0, plan), 9000 - OPEN_HOLD + CORE_MS);
	});

	test("a starter of each school warming up, in close, the same on every device", () => {
		const plan = leadIn("lead-c");
		assert.deepEqual(leadIn("lead-c").leadIn?.closeOn, plan.leadIn?.closeOn);
		for (const side of [0, 1] as const) {
			const pid = plan.leadIn?.closeOn[side];
			assert.isDefined(pid);
			assert.isTrue(plan.warm.parts.some((p) => p.tracks.has(pid!)));
		}
		// In close on him: within a few feet, at his height.
		let t = 0;
		while (segAt(t).kind !== "close1") {
			t += 100;
		}
		t += 2000;
		const m = warmupMoment(plan.warm, warmAt(t), () => ({}) as any);
		const aim = showAim(plan, t, false, m);
		const man = m.players.find((p) => p.pid === plan.leadIn!.closeOn[1]);
		assert.isTrue(aim.close);
		assert.isDefined(man);
		assert.isBelow(Math.hypot(aim.shot.x - man!.x, aim.shot.y - man!.y), 0.01);
		const at = aim.rig.at!;
		// (On a long lens: a good way off.)
		assert.isBelow(Math.hypot(at.x - man!.x, at.y - man!.y), 30);
		assert.strictEqual(aim.focus, man!.pid);
	});

	test("in close on each side's key man, when he is out warming up", () => {
		const { plan, keys } = keyed("lead-d");
		for (const side of [0, 1] as const) {
			const out = plan.warm.parts.some((p) => p.tracks.has(keys[side]));
			if (out) {
				assert.strictEqual(plan.leadIn?.closeOn[side], keys[side]);
			}
		}
	});
});
