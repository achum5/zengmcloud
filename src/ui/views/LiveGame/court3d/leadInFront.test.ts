import { assert, describe, test } from "vitest";
import {
	cityAt,
	coverOf,
	type Front,
	type FrontOwn,
	frontClear,
	frontGraphic,
	frontOf,
	frontOn,
	type FrontSees,
	frontShut,
	type FrontTurn,
	skipFront,
} from "./leadInFront.ts";

const STEP = 16;
// Run till it is gone (or `most` ms): the turns, in order, each with when it
// began; what is there told by the time.
const run = (
	sees: (t: number, f: Front) => Partial<FrontSees>,
	{
		skipAt,
		plain = false,
		own,
		most = 120_000,
	}: {
		skipAt?: number;
		plain?: boolean;
		own?: FrontOwn;
		most?: number;
	} = {},
) => {
	const f = frontOf(plain, own);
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
	test("a quick device: one short look at the city, straight on, on the arena in a dozen seconds", () => {
		const { order, from } = run(() => ({}));
		assert.deepEqual(order, [
			"black",
			"city",
			"title",
			"shut",
			"hold",
			"open",
			"gone",
		]);
		assert.isBelow(from("title") - from("city"), 4000);
		assert.isBelow(from("gone"), 12_000);
	});

	test("a slow one: the same, no more of the city however long it takes - the cards over the doors till the game is there, the last up long enough to read", () => {
		const { order, from } = run((t) => ({ ready: t > 26_000 }));
		assert.deepEqual(order, [
			"black",
			"city",
			"title",
			"shut",
			"card0",
			"card1",
			"card2",
			"hold",
			"open",
			"gone",
		]);
		assert.isAtLeast(from("hold") - from("card2"), 5200);
		assert.isBelow(from("hold"), 26_000 + 6000);
	});

	test("the doors stay shut till the arena is up behind them", () => {
		const { from } = run((t) => ({ there: t > 40_000 }));
		assert.isAtLeast(from("open"), 40_000);
		assert.isBelow(from("open"), 40_000 + 500);
	});

	test("skipped: the doors shut at once, and open as soon as they can", () => {
		for (const skipAt of [500, 2000, 4000, 6000, 8000]) {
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
			"city",
			"shut",
			"hold",
			"open",
			"gone",
		]);
	});

	test("a film lost on the way: on without it", () => {
		const { order, from } = run((t) => ({ film: t > 2000 ? "none" : "here" }));
		assert.deepEqual(order, [
			"black",
			"city",
			"title",
			"shut",
			"hold",
			"open",
			"gone",
		]);
		assert.isBelow(from("title"), 2100);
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

	test("a game's picture let go of for its next stretch: the doors shut across it, the cards over them till it is up again", () => {
		const f = frontOf(true, undefined, true);
		const turns: string[] = [f.turn];
		let clear = 0;
		let moving = 0;
		assert.isTrue(frontClear(f));
		while (f.turn !== "gone" && f.t < 60_000) {
			frontOn(f, STEP, {
				film: "none",
				cards: 3,
				ready: f.t > 12_000,
				there: f.t > 15_000,
			});
			const turn = f.turn as FrontTurn;
			if (turn !== turns.at(-1)) {
				turns.push(turn);
			}
			if (turn === "shut" && frontClear(f)) {
				clear = f.t;
			}
			if (!frontShut(f)) {
				moving = f.t;
			}
		}
		assert.deepEqual(turns, ["shut", "card", "hold", "open", "gone"]);
		// (The picture under it seen till they are across, and no longer.)
		assert.isAbove(clear, 400);
		assert.isBelow(clear, 600);
		// (And there till all that came in with them is still.)
		assert.isAbove(moving, 1000);
		assert.isBelow(moving, 1350);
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
			// (Or shutting, all that comes in with them landed.)
			assert.isTrue(
				c !== "still" ||
					still.includes(f.turn) ||
					(f.turn === "shut" && f.at >= 1100),
			);
		}
		assert.deepEqual(seen, ["moving", "shutting", "still", "none"]);
	});

	test("nothing over the city; one graphic at a time over the doors, each up and down inside its own turn", () => {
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
			const g = frontGraphic(f);
			assert.isFalse(f.city && g !== undefined);
			if (g !== last && g !== undefined) {
				assert.isUndefined(last);
				ups.push(g);
			}
			last = g;
		}
		assert.deepEqual(ups, ["card0", "card1"]);
	});

	test("the city: on the move all the while it is up, and gone for good under the title's ball", () => {
		const f = frontOf();
		let was = -1;
		let ups = 0;
		let up = false;
		while (f.t < 70_000) {
			frontOn(f, STEP, {
				film: "here",
				cards: 2,
				ready: false,
				there: false,
			});
			if (f.city) {
				const u = cityAt(f);
				assert.isTrue(u > was && u < 1);
				was = u;
			}
			ups += f.city && !up ? 1 : 0;
			up = f.city;
		}
		assert.strictEqual(ups, 1);
	});

	const own = { title: 2800, shut: 900, open: 500 };
	test("a broadcast's own opening: its title and its picture of the teams for as long as they take, the city cut away from", () => {
		const cityUp: string[] = [];
		const { order, from } = run(
			(_t, f) => {
				if (f.city) {
					cityUp.push(f.turn);
				}
				return {};
			},
			{ own },
		);
		assert.deepEqual(order, [
			"black",
			"city",
			"title",
			"shut",
			"hold",
			"open",
			"gone",
		]);
		assert.deepEqual([...new Set(cityUp)], ["city"]);
		assert.closeTo(from("shut") - from("title"), own.title, 2 * STEP);
		assert.closeTo(from("hold") - from("shut"), own.shut, 2 * STEP);
		assert.closeTo(from("gone") - from("open"), own.open, 2 * STEP);
	});

	test("one with no title: straight to its picture of the teams", () => {
		const { order } = run(() => ({ film: "none" }), {
			own: { ...own, title: 0 },
		});
		assert.deepEqual(order, ["black", "shut", "hold", "open", "gone"]);
	});

	test("its pictures on their way: black for them, but not for long", () => {
		const at = (here: number) =>
			run((t) => ({ film: "none", art: t > here ? "here" : "coming" }), {
				own,
			}).from("title");
		assert.closeTo(at(900), 900, 3 * STEP);
		assert.closeTo(at(9000), 2200, 3 * STEP);
	});

	test("skipped, its own: on the arena as soon", () => {
		for (const skipAt of [500, 4500, 6000, 8000]) {
			const { from } = run(() => ({}), { skipAt, own });
			assert.isBelow(from("gone") - skipAt, 2600, `${skipAt}`);
		}
	});
});
