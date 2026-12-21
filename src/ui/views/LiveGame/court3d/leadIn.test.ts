import { assert, describe, test } from "vitest";
import {
	CORE_MS,
	graphicAt,
	OPEN_HOLD,
	OPEN_MS,
	SEEN_FROM,
	segAt,
	waitGraphicAt,
} from "./leadIn.ts";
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

describe("the lead-in while a phone builds the game", () => {
	const all = () => true;
	test("the open, then each graphic in turn, round and round", () => {
		assert.strictEqual(waitGraphicAt(0, all), "open");
		const order: string[] = [];
		for (let t = OPEN_MS; t < OPEN_MS + 2 * 34_000; t += 50) {
			const g = waitGraphicAt(t, all);
			if (g !== undefined && order.at(-1) !== g) {
				order.push(g);
			}
		}
		assert.deepEqual(order, [
			"matchup",
			"key0",
			"key1",
			"starters0",
			"starters1",
			"matchup",
			"key0",
			"key1",
			"starters0",
			"starters1",
		]);
	});

	test("both sides' fives on one graphic: up from the first side's turn to the end of the second's, not down between", () => {
		const up = (joined: boolean) => {
			const spans: [string | undefined, number][] = [];
			for (let t = OPEN_MS; t < OPEN_MS + 34_000; t += 25) {
				const g = waitGraphicAt(t, all, joined);
				const isStarters = g === "starters0" || g === "starters1";
				if (spans.at(-1)?.[0] !== (isStarters ? "s" : g)) {
					spans.push([isStarters ? "s" : g, t]);
				}
			}
			return spans.filter(([g]) => g === "s").length;
		};
		assert.strictEqual(up(false), 2);
		assert.strictEqual(up(true), 1);
		// (And over the 3D's own starters' shots.)
		const s0 = segAt(CORE_MS - 5600 - 1);
		assert.strictEqual(s0.kind, "starters0");
		assert.isUndefined(graphicAt(s0.t1 - 1));
		assert.strictEqual(graphicAt(s0.t1 - 1, true), "starters0");
		assert.strictEqual(graphicAt(s0.t1 + 1, true), "starters1");
	});

	test("a side with no key man going in: his turn left out, no gap for it", () => {
		const seen = new Set<string | undefined>();
		for (let t = OPEN_MS; t < OPEN_MS + 60_000; t += 50) {
			seen.add(waitGraphicAt(t, (g) => g !== "key1"));
		}
		assert.isFalse(seen.has("key1"));
		assert.isTrue(seen.has("key0"));
	});

	test("seen while it was built: the 3D's own from the look over the building, the matchup bar on it, then the game", () => {
		const { players } = fakeGame("lead-seen", 30);
		const starters = ([0, 1] as const).map((side) =>
			players
				.filter((p) => p.team === side)
				.slice(0, 5)
				.map((p) => p.pid),
		) as [number[], number[]];
		const plan = planShow(players, gidOf("lead-seen"), {
			starters,
			seen: true,
		});
		// Held at the look over the building while the picture is black.
		assert.strictEqual(leadInTime(plan, 3000, false), SEEN_FROM);
		assert.strictEqual(segAt(SEEN_FROM).kind, "wide");
		assert.strictEqual(graphicAt(leadInTime(plan, 5000, true)), "matchup");
		// No open, no starters again; over after the one look, the game in.
		for (let t = 3000; t < showEndsAt(0, plan); t += 100) {
			const g = graphicAt(leadInTime(plan, t, true));
			assert.isTrue(g === undefined || g === "matchup", `${t}: ${g}`);
		}
		assert.isBelow(showEndsAt(0, plan) - 3000, 6000);
	});
});
