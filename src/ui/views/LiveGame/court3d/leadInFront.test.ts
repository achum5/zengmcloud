import { assert, describe, test } from "vitest";
import {
	coverOf,
	type Front,
	frontGraphic,
	frontOf,
	frontOn,
	type FrontSees,
	type FrontTurn,
	placeUp,
	skipFront,
	viewOf,
} from "./leadInFront.ts";

const STEP = 16;
// Run till it is gone (or `most` ms): the turns, in order, each with when it
// began; what is there told by the time.
const run = (
	sees: (t: number, f: Front) => Partial<FrontSees>,
	{
		skipAt,
		plain = false,
		most = 120_000,
	}: {
		skipAt?: number;
		plain?: boolean;
		most?: number;
	} = {},
) => {
	const f = frontOf(plain);
	const turns: [string, number][] = [];
	const say = () => {
		const now = f.turn === "card" ? `card${f.card}` : f.turn;
		if (turns.at(-1)?.[0] !== now) {
			turns.push([now, f.t]);
		}
	};
	say();
	while (f.turn !== "gone" && f.t < most) {
		if (skipAt !== undefined && f.t >= skipAt) {
			skipFront(f);
		}
		frontOn(f, STEP, {
			film: "here",
			cards: 3,
			ready: true,
			there: f.doors,
			...sees(f.t, f),
		});
		say();
	}
	const order = turns.map(([k]) => k);
	const from = (k: string) => turns.find(([x]) => x === k)![1];
	return { f, turns, order, from };
};

describe("the lead-in up to the arena", () => {
	test("a quick device: each of it once, the same order, under half a minute", () => {
		const { order, from } = run(() => ({}));
		assert.deepEqual(order, [
			"black",
			"place",
			"matchup",
			"card0",
			"title",
			"shut",
			"hold",
			"open",
			"gone",
		]);
		assert.isBelow(from("gone"), 24_000);
	});

	test("a slow one: more of the cards over the city till the game is there, then on - the card up long enough to read", () => {
		const { order, from } = run((t) => ({ ready: t > 33_000 }));
		assert.deepEqual(order.slice(0, 6), [
			"black",
			"place",
			"matchup",
			"card0",
			"card1",
			"card2",
		]);
		assert.deepEqual(order.slice(-5), [
			"title",
			"shut",
			"hold",
			"open",
			"gone",
		]);
		assert.isBelow(from("title"), 33_000 + 6000);
	});

	test("very slow, or no cards: round again, never two of the same in a row, never stuck on nothing", () => {
		for (const cards of [0, 1, 5]) {
			const { order } = run((t) => ({ cards, ready: t > 90_000 }), {
				most: 100_000,
			});
			const over = order.slice(1, order.indexOf("title"));
			assert.isAbove(over.length, 10, `${cards}`);
			for (const [i, k] of over.entries()) {
				assert.notStrictEqual(k, over[i - 1]);
			}
			assert.strictEqual(
				new Set(over.filter((k) => k.startsWith("card"))).size,
				cards,
			);
		}
	});

	test("the doors stay shut till the arena is up behind them", () => {
		const { from } = run((t) => ({ there: t > 40_000 }));
		assert.isAtLeast(from("open"), 40_000);
		assert.isBelow(from("open"), 40_000 + 500);
	});

	test("skipped: the doors shut at once, and open as soon as they can", () => {
		for (const skipAt of [500, 3000, 9000, 14_000, 19_000]) {
			const { order, from } = run(() => ({}), { skipAt });
			assert.isBelow(from("gone") - skipAt, 2600, `${skipAt}`);
			assert.deepEqual(order.slice(-3), ["hold", "open", "gone"]);
		}
	});

	test("no city: the title over the dark set, the cards over the doors while it is built", () => {
		const { order } = run((t) => ({ film: "none", ready: t > 22_000 }));
		assert.deepEqual(order, [
			"black",
			"title",
			"shut",
			"card0",
			"card1",
			"card2",
			"hold",
			"open",
			"gone",
		]);
	});

	test("no city and very slow: the cards round again, the doors on their own between", () => {
		const { order } = run((t) => ({
			film: "none",
			cards: 2,
			ready: t > 70_000,
			there: t > 72_000,
		}));
		const over = order.slice(3, -2);
		assert.deepEqual(over.slice(0, 7), [
			"card0",
			"card1",
			"hold",
			"card0",
			"hold",
			"card1",
			"hold",
		]);
		assert.strictEqual(order.at(-1), "gone");
	});

	test("a film late: the title first, not a black picture, and the title only once", () => {
		const { order, from } = run((t) => ({
			film: t > 3000 ? "here" : "coming",
		}));
		assert.isBelow(from("title"), 2300);
		assert.deepEqual(order, [
			"black",
			"title",
			"place",
			"matchup",
			"card0",
			"shut",
			"hold",
			"open",
			"gone",
		]);
	});

	test("a film lost on the way: on without it", () => {
		const { order } = run((t) => ({ film: t > 6000 ? "none" : "here" }));
		assert.deepEqual(order, [
			"black",
			"place",
			"matchup",
			"title",
			"shut",
			"hold",
			"open",
			"gone",
		]);
	});

	test("a game come to partway: the doors alone, open the moment it is up", () => {
		const { order, from } = run((t) => ({ there: t > 5000 }), { plain: true });
		assert.deepEqual(order, ["hold", "open", "gone"]);
		assert.isBelow(from("open"), 5500);
	});

	test("one that takes long to come up: the cards over its doors meanwhile, down the moment there is a game", () => {
		const { order, from } = run(
			(t) => ({ ready: t > 20_000, there: t > 21_000 }),
			{ plain: true },
		);
		assert.deepEqual(order, ["hold", "card0", "card1", "hold", "open", "gone"]);
		assert.isBelow(from("open"), 21_500);
	});

	test("the court behind it: nothing of it while anything moves, made ready behind shut doors, on as they open", () => {
		const f = frontOf();
		const seen: string[] = [];
		while (f.turn !== "gone") {
			frontOn(f, STEP, {
				film: "here",
				cards: 1,
				ready: true,
				there: f.doors && f.at > 3000,
			});
			const c = coverOf(f) ?? "none";
			if (seen.at(-1) !== c) {
				seen.push(c);
			}
			const still: FrontTurn[] = ["hold", "card"];
			assert.isTrue(c !== "still" || still.includes(f.turn));
		}
		assert.deepEqual(seen, ["moving", "still", "none"]);
	});

	test("one graphic at a time, each up and down inside its own turn", () => {
		const f = frontOf();
		let last: string | undefined;
		const ups: string[] = [];
		while (f.turn !== "gone") {
			frontOn(f, STEP, {
				film: "here",
				cards: 2,
				ready: f.t > 24_000,
				there: f.doors,
			});
			const g = placeUp(f) ? "place" : frontGraphic(f);
			assert.isFalse(placeUp(f) && frontGraphic(f) !== undefined);
			if (g !== last && g !== undefined) {
				assert.isUndefined(last);
				ups.push(g);
			}
			last = g;
		}
		assert.deepEqual(ups, ["place", "matchup", "card0", "card1"]);
	});

	test("the city's views: never the same one twice running, on from end to end, and never past it", () => {
		const f = frontOf();
		let was = viewOf(f, 2);
		let n = -1;
		while (f.t < 70_000) {
			frontOn(f, STEP, {
				film: "here",
				cards: 2,
				ready: false,
				there: false,
			});
			const v = viewOf(f, 2);
			assert.isTrue(v.u >= 0 && v.u <= 1);
			if (f.view.n !== n) {
				if (n >= 0) {
					assert.notStrictEqual(v.shot, was.shot);
				}
				n = f.view.n;
			} else {
				// (No jump along it.)
				assert.isBelow(Math.abs(v.u - was.u), 0.01);
			}
			was = v;
		}
	});
});
