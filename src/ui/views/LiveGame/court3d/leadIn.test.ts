import { assert, describe, test } from "vitest";
import {
	CALL_MS,
	calledAt,
	CORE_MS,
	coreMs,
	graphicAt,
	segAt,
	startersAt,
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
	test("the building, the matchup bar, each side's key man, then each side's starters", () => {
		assert.isUndefined(graphicAt(0));
		assert.strictEqual(segAt(0).kind, "wide");
		const seen = new Set<string | undefined>();
		for (let t = 0; t < CORE_MS; t += 100) {
			seen.add(graphicAt(t));
		}
		assert.deepEqual(
			[...seen],
			[undefined, "matchup", "key0", "key1", "starters0", "starters1"],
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

	test("not begun while the picture is still black, or what is before it still on over it", () => {
		const plan = leadIn("lead-b");
		assert.strictEqual(leadInTime(plan, 2000, false), 0);
		assert.strictEqual(leadInTime(plan, 9000, true, true), 0);
		assert.strictEqual(leadInTime(plan, 10_000, true), 1000);
		// (And its end with it.)
		assert.strictEqual(showEndsAt(0, plan), 9000 + CORE_MS);
	});

	test("what was up before the arena not up again: the matchup, the cards so far", () => {
		const ups = (upYet?: { matchup: boolean; cards: number }) => {
			const order: string[] = [];
			for (let t = 0; t < CORE_MS; t += 50) {
				const g = graphicAt(t, { cards: 3, ...(upYet ? { upYet } : {}) });
				if (g !== undefined && order.at(-1) !== g) {
					order.push(g);
				}
			}
			return order;
		};
		assert.deepEqual(ups(), [
			"matchup",
			"key0",
			"card0",
			"key1",
			"starters0",
			"starters1",
		]);
		assert.deepEqual(ups({ matchup: true, cards: 2 }), [
			"key0",
			"card2",
			"key1",
			"starters0",
			"starters1",
		]);
		assert.notInclude(ups({ matchup: true, cards: 3 }).join(), "card");
	});

	test("a brief one: the same looks in the same order, less the two down among the warm-ups", () => {
		for (const calls of [false, true]) {
			const kinds = (brief: boolean) => {
				const order: string[] = [];
				for (let t = 0; t < coreMs({ calls, brief }); t += 50) {
					const { kind } = segAt(t, { calls, brief });
					if (order.at(-1) !== kind) {
						order.push(kind);
					}
				}
				return order;
			};
			assert.deepEqual(
				kinds(true),
				kinds(false).filter((k) => k !== "floor" && k !== "corner"),
			);
			const at = startersAt({ calls, brief: true });
			assert.strictEqual(segAt(at, { calls, brief: true }).kind, "starters0");
			assert.notStrictEqual(
				segAt(at - 1, { calls, brief: true }).kind,
				"starters0",
			);
			// (The matchup down before the first close-up.)
			assert.isUndefined(
				graphicAt(segAt(0, { calls, brief: true }).t1 - 1, {
					calls,
					brief: true,
				}),
			);
		}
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

describe("its graphics", () => {
	test("both sides' fives on one graphic: up from the first side's turn to the end of the second's, not down between", () => {
		const s0 = segAt(CORE_MS - 5600 - 1);
		assert.strictEqual(s0.kind, "starters0");
		assert.isUndefined(graphicAt(s0.t1 - 1));
		assert.strictEqual(graphicAt(s0.t1 - 1, { joined: true }), "starters0");
		assert.strictEqual(graphicAt(s0.t1 + 1, { joined: true }), "starters1");
	});

	test("the first card over the look from the corner, then the rest over the looks round the building", () => {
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
		for (let t = 0; t < 120_000; t += 100) {
			assert.isFalse(!!graphicAt(t)?.startsWith("card"));
		}
	});
});

describe("starters called out one by one", () => {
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
		assert.isAbove(coreMs({ calls: true }), CORE_MS);
		const s0 = segAt(coreMs({ calls: true }) - 1, { calls: true });
		assert.strictEqual(s0.kind, "starters1");
		assert.isAtLeast(s0.t1 - s0.t0, 5 * CALL_MS);
		const order = calls(
			(t) => calledAt(t, { calls: true }),
			0,
			coreMs({ calls: true }) + 2000,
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
		for (let t = 0; t < coreMs({ calls: true }); t += 50) {
			const c = calledAt(t, { calls: true });
			const g = graphicAt(t, { calls: true });
			if (c && g) {
				assert.strictEqual(g, c.side === 0 ? "starters0" : "starters1");
			}
		}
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
			order: { calls: true },
		});
		assert.strictEqual(showEndsAt(0, plan), coreMs({ calls: true }));
		const m = warmupMoment(
			plan.warm,
			warmAt(coreMs({ calls: true }) - 100),
			() => ({}) as any,
		);
		assert.isOk(showAim(plan, coreMs({ calls: true }) - 100, false, m));
	});
});
