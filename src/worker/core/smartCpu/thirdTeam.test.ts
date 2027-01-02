import { assert, beforeEach, test } from "vitest";
import type { DraftPick, Player } from "../../../common/types.ts";
import { dealsWithTooFew } from "../../../common/tradeSides.ts";
import { resetG } from "../../../test/helpers.ts";
import { g } from "../../util/index.ts";
import { createContract } from "../contract/index.ts";
import { retentionKey } from "../realisticFrontOffice/outlook.ts";
import { nextDeal, tradeOf, type Purses, type SmartDeal } from "./market.ts";
import { sidesOf, thirdTeamDeals, type DealSide } from "./thirdTeam.ts";
import type { Holdings, SmartView } from "./worth.ts";

const SELLER = 1;
const BUYER = 2;
const THIRD = 3;
const LEAST = 0.005;

// A league where what a piece does for a team is a number, and a package the sum
// of its pieces'.
type Made = { pid: number; amount: number; worth: Record<number, number> };
const league = (held: Record<number, Made[]>, room: number[] = []) => {
	const worth = new Map<Player, Record<number, number>>();
	const holdings = new Map<number, Holdings>();
	const stays = new Map<string, number>();
	for (const [tid, made] of Object.entries(held)) {
		const players = made.map(({ pid, amount, worth: of }) => {
			const p = {
				pid,
				tid: Number(tid),
				contracts: [
					createContract({
						contract: { amount, exp: g.get("season") + 2 },
						type: "unknown",
					}),
				],
			} as unknown as Player;
			worth.set(p, of);
			for (const team of Object.keys(held)) {
				stays.set(retentionKey(pid, Number(team)), 1);
			}
			return p;
		});
		holdings.set(Number(tid), { players, picks: [] });
	}
	const to = (tid: number, x: Player | DraftPick) =>
		worth.get(x as Player)![tid] ?? 0;
	const sum = (tid: number, h: Holdings) =>
		h.players.reduce((all, p) => all + to(tid, p), 0);
	const gain = (tid: number, _: unknown, give: Holdings, get: Holdings) =>
		sum(tid, get) - sum(tid, give);
	const changes = new Map<number, number>();
	const view = {
		outlook: { retention: stays },
		heldNow: (tid: number) => holdings.get(tid)!,
		tradePayroll: async (tid: number) =>
			g.get("salaryCap") + (room.includes(tid) ? -100_000 : 1000),
		dealWorth: async (...args: Parameters<typeof gain>) => gain(...args),
		sureWorthNow: gain,
		marginNow: () => 0,
		changesOf: (tid: number) => changes.get(tid) ?? 0,
	} as unknown as SmartView;
	const near = (use: number) => ({ use, past: 0, coming: 0 });
	const purses = {
		partsNear: (from: number, other: number, x: Player) => ({
			given: near(to(from, x)),
			got: near(to(other, x)),
		}),
	} as unknown as Purses;
	const [x] = holdings.get(SELLER)!.players;
	const looked = new Map<number, number>();
	return {
		looked,
		changes,
		find: (offered: number[]) =>
			thirdTeamDeals({
				view,
				cpu: new Set(Object.keys(held).map(Number)),
				tries: [
					{
						seller: SELLER,
						buyer: BUYER,
						x: x!,
						looked,
						out: { players: [x!], picks: [] },
						offer: {
							players: holdings
								.get(BUYER)!
								.players.filter((p) => offered.includes(p.pid)),
							picks: [],
						},
					},
				],
				purses,
				test: (_, all, sure) => Math.min(all, sure) - LEAST,
				least: LEAST,
			}),
		gainOf: ({ tid, partner, give, get }: DealSide) =>
			gain(tid, partner, give, get),
	};
};
const pidsOf = (h: Holdings) => h.players.map((p) => p.pid);

beforeEach(() => {
	resetG();
	g.setWithoutSavingToDB("salaryCapType", "soft");
	g.setWithoutSavingToDB("phase", 1);
});

// The buyer would gain the most from him, but has nothing his team wants. What
// it has is of use to another team, which has what his team wants.
const star: Made = {
	pid: 10,
	amount: 20_000,
	worth: { [SELLER]: 0.1, [BUYER]: 0.3 },
};
const buyers: Made = {
	pid: 20,
	amount: 20_000,
	worth: { [SELLER]: 0.02, [BUYER]: 0.05, [THIRD]: 0.2 },
};
const thirds: Made = {
	pid: 30,
	amount: 20_000,
	worth: { [SELLER]: 0.2, [BUYER]: 0.05, [THIRD]: 0.05 },
};

test("a third team makes a deal no two could", async () => {
	const { find, gainOf } = league({
		[SELLER]: [star],
		[BUYER]: [buyers],
		[THIRD]: [thirds],
	});
	const [deal, ...others] = await find([buyers.pid]);
	assert.lengthOf(others, 0);
	assert.strictEqual(deal!.third!.tid, THIRD);
	assert.deepStrictEqual(pidsOf(deal!.out), [star.pid]);
	assert.deepStrictEqual(pidsOf(deal!.offer), []);
	assert.deepStrictEqual(pidsOf(deal!.third!.gets), [buyers.pid]);
	assert.deepStrictEqual(pidsOf(deal!.third!.gives), [thirds.pid]);
	// Every one of them gains what a side of any deal has to.
	for (const side of sidesOf(deal!)) {
		assert.isAbove(gainOf(side), LEAST);
	}
	// As a trade, each piece goes where it was meant to, and each team deals with
	// both of the others.
	const teams = tradeOf({ ...deal!, sellerGain: 0, buyerGain: 0, bar: 0 });
	assert.deepStrictEqual(
		teams.map(({ tid, pids, to }) => [tid, pids, to?.pids]),
		[
			[SELLER, [star.pid], { [star.pid]: BUYER }],
			[BUYER, [buyers.pid], { [buyers.pid]: THIRD }],
			[THIRD, [thirds.pid], { [thirds.pid]: SELLER }],
		],
	);
	assert.isUndefined(dealsWithTooFew(teams));
});

test("a third team comes in only if it gains too", async () => {
	const own = { ...thirds.worth, [THIRD]: 0.25 };
	const { find, looked, changes } = league({
		[SELLER]: [star],
		[BUYER]: [buyers],
		[THIRD]: [{ ...thirds, worth: own }],
	});
	assert.lengthOf(await find([buyers.pid]), 0);
	// Asked already, it isn't asked again until it has dealt with somebody.
	assert.deepStrictEqual([...looked.keys()], [THIRD]);
	own[THIRD] = 0.05;
	assert.lengthOf(await find([buyers.pid]), 0);
	changes.set(THIRD, 1);
	assert.lengthOf(await find([buyers.pid]), 1);
});

test("every team keeps to the rules on salary", async () => {
	const held = {
		[SELLER]: [star],
		[BUYER]: [buyers],
		[THIRD]: [{ ...thirds, amount: 2000 }],
	};
	// The third team would take in ten times what it sends out.
	assert.lengthOf(await league(held).find([buyers.pid]), 0);
	// With cap room it may.
	assert.lengthOf(await league(held, [THIRD]).find([buyers.pid]), 1);
});

test("no third team in a deal the two can make alone", async () => {
	// Worth enough to his team that the two only fell short by what was offered.
	const good = {
		...buyers,
		pid: 21,
		worth: { ...buyers.worth, [SELLER]: 0.2 },
	};
	const { find } = league({
		[SELLER]: [star],
		[BUYER]: [buyers, good],
		[THIRD]: [thirds],
	});
	const [deal] = await find([good.pid]);
	assert.isDefined(deal);
	assert.isUndefined(deal!.third);
	assert.deepStrictEqual(pidsOf(deal!.offer), [good.pid]);
});

test("whom each piece goes to or comes from", () => {
	const piece = (pid: number) => ({ pid }) as Player;
	const h = (...players: Player[]): Holdings => ({ players, picks: [] });
	const [x, rest, sold, paid] = [1, 2, 3, 4].map(piece) as [
		Player,
		Player,
		Player,
		Player,
	];
	const sides = sidesOf({
		seller: SELLER,
		buyer: BUYER,
		out: h(x),
		offer: h(rest),
		third: { tid: THIRD, gets: h(sold), gives: h(paid) },
	});
	const withWhom = ({ partner }: DealSide, p: Player) =>
		typeof partner === "number" ? partner : partner(p);
	const [seller, buyer, third] = sides;
	assert.deepStrictEqual(
		[x, rest, paid].map((p) => withWhom(seller, p)),
		[BUYER, BUYER, THIRD],
	);
	assert.deepStrictEqual(
		[x, rest, sold].map((p) => withWhom(buyer, p)),
		[SELLER, SELLER, THIRD],
	);
	assert.deepStrictEqual(
		[sold, paid].map((p) => withWhom(third!, p)),
		[BUYER, SELLER],
	);
	assert.deepStrictEqual(pidsOf(seller.get), [2, 4]);
	assert.deepStrictEqual(pidsOf(buyer.give), [2, 3]);
});

test("a third team too takes the best deal it has open", () => {
	const none: Holdings = { players: [], picks: [] };
	const open = (
		seller: number,
		buyer: number,
		sure: number,
		third?: [tid: number, sure: number],
	): SmartDeal => ({
		seller,
		buyer,
		x: { pid: 0 } as Player,
		out: none,
		offer: none,
		sellerGain: sure,
		buyerGain: sure,
		sellerSure: sure,
		buyerSure: sure,
		bar: 0,
		...(third && {
			third: { tid: third[0], gets: none, gives: none, sure: third[1] },
		}),
	});
	const three = open(1, 2, 0.1, [3, 0.02]);
	const two = open(4, 3, 0.05);
	// The third team would rather sell to team 4.
	assert.strictEqual(nextDeal([three, two]), two);
	assert.strictEqual(nextDeal([three, open(4, 3, 0.01)]), three);
});
