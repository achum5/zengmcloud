import { assert, describe, test } from "vitest";
import { mergeWallets } from "../../../common/sportsbookWallets.ts";
import { mergeRows } from "./mergeRows.ts";

const merge = (base: unknown, mine: unknown, room: unknown) =>
	mergeRows("players", { x: base }, { x: mine }, { x: room } as any).x;

describe("a record two devices changed", () => {
	test("each one's fields", () => {
		assert.deepEqual(
			mergeRows(
				"players",
				{ tid: 1, note: "a", injury: { type: "Healthy", games: 0 }, hof: 1 },
				{ tid: 2, note: "a", injury: { type: "Healthy", games: 0 } },
				{ tid: 1, note: "b", injury: { type: "Knee", games: 9 }, hof: 1 },
			),
			{ tid: 2, note: "b", injury: { type: "Knee", games: 9 } } as any,
		);
		// The same field: this one's, which goes up after it.
		assert.strictEqual(merge(1, 2, 3), 2);
	});

	test("both added to a list", () => {
		// By number: two GMs who each picked a school.
		assert.deepEqual(merge([4], [4, 7], [4, 9]), [4, 9, 7]);
		assert.deepEqual(merge(undefined, [7], [9]), [9, 7]);
		assert.deepEqual(merge([4, 5], [5], [4, 5, 9]), [5, 9]);
		// By whose it is: two coaches after the same recruit.
		assert.deepEqual(
			merge(
				[{ sid: 1, interest: 5 }],
				[
					{ sid: 1, interest: 5 },
					{ sid: 2, interest: 1 },
				],
				[
					{ sid: 1, interest: 8 },
					{ sid: 3, interest: 2 },
				],
			),
			[
				{ sid: 1, interest: 8 },
				{ sid: 3, interest: 2 },
				{ sid: 2, interest: 1 },
			],
		);
		// By place: a log.
		const log = [{ week: 1, type: "offer", sid: 1 }];
		assert.deepEqual(
			merge(
				log,
				[...log, { week: 2, type: "offer", sid: 2 }],
				[...log, { week: 2, type: "offer", sid: 3 }],
			),
			[
				...log,
				{ week: 2, type: "offer", sid: 3 },
				{ week: 2, type: "offer", sid: 2 },
			],
		);
	});

	test("the same thing added by both is there once", () => {
		const stats = [{ season: 2025, tid: 4, playoffs: false, gp: 80 }];
		assert.deepEqual(
			merge(
				stats,
				[...stats, { season: 2026, tid: 4, playoffs: false, gp: 1 }],
				[...stats, { season: 2026, tid: 4, playoffs: false, gp: 0 }],
			),
			[...stats, { season: 2026, tid: 4, playoffs: false, gp: 1 }],
		);
	});

	test("one took something off a list that the other changed or added to", () => {
		const list = [
			{ pid: 1, priority: 2 },
			{ pid: 2, priority: 2 },
			{ pid: 3, priority: 2 },
		];
		assert.deepEqual(
			merge(
				list,
				[list[0], { pid: 2, priority: 3 }, list[2], { pid: 9, priority: 1 }],
				[list[1], list[2]],
			),
			[{ pid: 2, priority: 3 }, list[2], { pid: 9, priority: 1 }],
		);
	});

	test("values by place, and a list put in another order", () => {
		assert.deepEqual(merge([5, 3], [5, 4], [6, 3]), [6, 4]);
		assert.deepEqual(merge([7, 7, 7], [7, 7, 5], [7, 3, 7]), [7, 3, 5]);
		assert.deepEqual(merge([1, 2, 3], [3, 1, 2], [1, 2]), [3, 1, 2]);
	});

	test("something by somebody's number that wasn't there before", () => {
		assert.deepEqual(merge(undefined, { 4: { effort: 1 } }, { 9: { a: 2 } }), {
			4: { effort: 1 },
			9: { a: 2 },
		});
		assert.deepEqual(
			merge(undefined, { type: "a", n: 1 }, { type: "b", m: 1 }),
			{ type: "a", n: 1 },
		);
	});
});

describe("one wallet, changed on two devices", () => {
	const bet = (betID: number, stake: number, more = {}) =>
		({ betID, placedAt: betID * 100, stake, decimalOdds: 2, ...more }) as any;
	const base = { balance: 1000, bets: [bet(1, 100)], history: [] };
	const placed = {
		balance: 950,
		bets: [bet(1, 100), bet(2, 50)],
		history: [],
	};
	const paidOut = {
		balance: 1200,
		bets: [],
		history: [bet(1, 100, { result: "won", settledAt: 5 })],
	};

	test("a bet placed as another one is paid out, whichever is first", () => {
		const both = {
			balance: 1150,
			bets: [bet(2, 50)],
			history: paidOut.history,
		};
		assert.deepEqual(mergeWallets(base, placed, paidOut), both);
		assert.deepEqual(mergeWallets(base, paidOut, placed), both);
	});

	test("paid out on both: once", () => {
		assert.deepEqual(
			mergeWallets(
				base,
				{ ...paidOut, history: [...paidOut.history] },
				paidOut,
			),
			paidOut,
		);
		// One of them had another to settle as well.
		const two = {
			balance: 950,
			bets: [bet(1, 100), bet(2, 50)],
			history: [],
		};
		const one = {
			balance: 1150,
			bets: [bet(2, 50)],
			history: paidOut.history,
		};
		const all = {
			balance: 1150,
			bets: [],
			history: [bet(2, 50, { result: "lost" }), ...paidOut.history],
		};
		assert.deepEqual(mergeWallets(two, all, one), all);
		assert.deepEqual(mergeWallets(two, one, all), all);
	});

	test("two bets with the same number, and a new season's money", () => {
		const phone = { ...base, balance: 900, bets: [bet(1, 100), bet(2, 100)] };
		const computer = {
			...base,
			balance: 1_000_990,
			bets: [bet(1, 100), { ...bet(2, 10), placedAt: 7 }],
		};
		const merged = mergeWallets(base, computer, phone);
		assert.strictEqual(merged.balance, 1_000_890);
		assert.deepEqual(
			merged.bets!.map(({ betID, stake }) => [betID, stake]),
			[
				[1, 100],
				[2, 100],
				[3, 10],
			],
		);
	});
});
