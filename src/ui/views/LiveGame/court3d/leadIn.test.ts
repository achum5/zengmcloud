import { assert, describe, test } from "vitest";
import {
	CALL_MS,
	calledAt,
	CORE_MS,
	coreMs,
	graphicAt,
	OPEN_HOLD,
	OPEN_MS,
	SEEN_FROM,
	segAt,
	waitCalledAt,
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
		// (On a long lens: a good way off - 27 ft at the most from the middle of
		// where he goes in it, and him a few feet either way of that.)
		assert.isBelow(Math.hypot(at.x - man!.x, at.y - man!.y), 32);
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
				const g = waitGraphicAt(t, all, { joined });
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
		assert.strictEqual(graphicAt(s0.t1 - 1, { joined: true }), "starters0");
		assert.strictEqual(graphicAt(s0.t1 + 1, { joined: true }), "starters1");
	});

	test("story cards: each in turn between the others, a fresh one each time round, none without cards", () => {
		const order: string[] = [];
		for (let t = OPEN_MS; t < OPEN_MS + 3 * 70_000; t += 50) {
			const g = waitGraphicAt(t, all, { cards: 5 });
			if (g !== undefined && order.at(-1) !== g) {
				order.push(g);
			}
		}
		const cards = order.filter((g) => g.startsWith("card"));
		assert.deepEqual(cards.slice(0, 7), [
			"card0",
			"card1",
			"card2",
			"card3",
			"card4",
			"card0",
			"card1",
		]);
		assert.deepEqual(order.slice(0, 9), [
			"matchup",
			"card0",
			"key0",
			"key1",
			"card1",
			"starters0",
			"starters1",
			"card2",
			"matchup",
		]);
		// (One card: up once a round, not three times.)
		const one: string[] = [];
		// (A round: 9 + 8.5 + 6 + 6 + 6.5 + 6.5 s.)
		for (let t = OPEN_MS; t < OPEN_MS + 42_000; t += 50) {
			const g = waitGraphicAt(t, all, { cards: 1 });
			if (g !== undefined && one.at(-1) !== g) {
				one.push(g);
			}
		}
		assert.strictEqual(one.filter((g) => g === "card0").length, 1);
		for (let t = 0; t < 120_000; t += 100) {
			assert.isFalse(!!waitGraphicAt(t, all)?.startsWith("card"));
			assert.isFalse(!!graphicAt(t)?.startsWith("card"));
		}
	});

	test("over the 3D: the first card over the look from the corner, then the rest over the looks round the building", () => {
		const core: string[] = [];
		for (let t = 0; t < CORE_MS; t += 50) {
			const g = graphicAt(t, { cards: 3 });
			if (g?.startsWith("card") && core.at(-1) !== g) {
				core.push(g);
			}
		}
		assert.deepEqual(core, ["card0"]);
		const later: string[] = [];
		for (let t = CORE_MS; t < CORE_MS + 3 * 23_000; t += 50) {
			const g = graphicAt(t, { cards: 3 });
			if (g?.startsWith("card") && later.at(-1) !== g) {
				later.push(g);
			}
		}
		assert.deepEqual(later.slice(0, 4), ["card1", "card2", "card0", "card1"]);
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

describe("starters called out one by one", () => {
	const all = () => true;
	// Who is called, in order, as t goes (side:slot), and for how long each.
	const calls = (
		at: (t: number) => { side: number; slot: number } | undefined,
		from: number,
		to: number,
	) => {
		const order: [string, number][] = [];
		for (let t = from; t < to; t += 20) {
			const c = at(t);
			const k = c ? `${c.side}:${c.slot}` : "-";
			if (order.at(-1)?.[0] !== k) {
				order.push([k, 0]);
			}
			order.at(-1)![1] += 20;
		}
		return order;
	};
	const FIVES = [
		"0:0",
		"0:1",
		"0:2",
		"0:3",
		"0:4",
		"1:0",
		"1:1",
		"1:2",
		"1:3",
		"1:4",
	];

	test("over the 3D: each side's turn long enough for five calls, each man in turn", () => {
		assert.isAbove(coreMs(true), CORE_MS);
		const s0 = segAt(coreMs(true) - 1, true);
		assert.strictEqual(s0.kind, "starters1");
		assert.isAtLeast(s0.t1 - s0.t0, 5 * CALL_MS);
		const order = calls(
			(t) => calledAt(t, { calls: true }),
			0,
			coreMs(true) + 2000,
		);
		assert.deepEqual(
			order.map(([k]) => k).filter((k) => k !== "-"),
			FIVES,
		);
		for (const [k, ms] of order) {
			if (k !== "-") {
				assert.isAtLeast(ms, CALL_MS - 20, k);
			}
		}
		// (Not a broadcast that calls them: no one, and its turns as they were.)
		assert.isUndefined(calledAt(s0.t0 + 1000));
		assert.strictEqual(segAt(CORE_MS - 1).kind, "starters1");
		// Each side's graphic up over its own five's calls.
		for (let t = 0; t < coreMs(true); t += 50) {
			const c = calledAt(t, { calls: true });
			const g = graphicAt(t, { calls: true });
			if (c && g) {
				assert.strictEqual(g, c.side === 0 ? "starters0" : "starters1");
			}
		}
	});

	test("while a phone builds the game: the same five calls each side's turn", () => {
		const order = calls(
			(t) => waitCalledAt(t, all, { calls: true }),
			OPEN_MS,
			OPEN_MS + 9000 + 12_000 + 2 * (5 * CALL_MS + 800),
		);
		assert.deepEqual(
			order.map(([k]) => k).filter((k) => k !== "-"),
			FIVES,
		);
		assert.isUndefined(waitCalledAt(OPEN_MS + 30_000, all));
	});

	test("the cameras' starters shots as long as the calls", () => {
		const { players } = fakeGame("lead-calls", 30);
		const starters = ([0, 1] as const).map((side) =>
			players
				.filter((p) => p.team === side)
				.slice(0, 5)
				.map((p) => p.pid),
		) as [number[], number[]];
		const plan = planShow(players, gidOf("lead-calls"), {
			starters,
			calls: true,
		});
		assert.strictEqual(showEndsAt(0, plan), coreMs(true));
		const m = warmupMoment(
			plan.warm,
			warmAt(coreMs(true) - 100),
			() => ({}) as any,
		);
		assert.isOk(showAim(plan, coreMs(true) - 100, false, m));
	});
});
