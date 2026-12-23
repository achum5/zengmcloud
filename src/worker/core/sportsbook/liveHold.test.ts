import { assert, test } from "vitest";
import type { SportsbookBet, SportsbookMarket } from "../../../common/types.ts";
import { americanToDecimal } from "../../../common/sportsbook.ts";
import { PHASE } from "../../../common/constants.ts";
import {
	futuresOffWhileLive,
	offBoardWhileLive,
	scheduleGoingIn,
	walletBeforeLiveGames,
} from "./liveHold.ts";

const ml = (gid: number, pickTid = 1): SportsbookMarket => ({
	type: "gameMoneyline",
	gid,
	pickTid,
	homeTid: 1,
	awayTid: 2,
	day: 10,
});

const bet = (
	betID: number,
	extra: Partial<SportsbookBet> & Pick<SportsbookBet, "market">,
): SportsbookBet => ({
	betID,
	season: 2025,
	placedAt: 0,
	americanOdds: 100,
	decimalOdds: 2,
	stake: 10,
	label: `bet ${betID}`,
	...extra,
});

test("a bet graded on a live game is open again, its payout off the balance", () => {
	const won = bet(3, { market: ml(7), result: "won", settledAt: 5 });
	const pushed = bet(4, { market: ml(8), result: "push", settledAt: 5 });
	const lost = bet(5, { market: ml(7), result: "lost", settledAt: 5 });
	const other = bet(2, { market: ml(9), result: "won", settledAt: 4 });
	const open = bet(6, { market: ml(11) });
	const out = walletBeforeLiveGames(
		{ balance: 100, bets: [open], history: [won, pushed, lost, other] },
		new Set([7, 8]),
	);
	// 20 back for the win, 10 for the push, nothing for the loss.
	assert.strictEqual(out.balance, 70);
	assert.deepStrictEqual(
		out.bets.map((b) => b.betID),
		[3, 4, 5, 6],
	);
	for (const b of out.bets) {
		assert.strictEqual(b.result, undefined);
		assert.strictEqual(b.settledAt, undefined);
	}
	assert.deepStrictEqual(
		out.history.map((b) => b.betID),
		[2],
	);
});

test("a parlay: back to open at its full price, unless a finished leg sank it", () => {
	const legs = [
		{
			market: ml(7),
			americanOdds: 100,
			decimalOdds: 2,
			label: "a",
			result: "won" as const,
		},
		{
			market: ml(9),
			americanOdds: -110,
			decimalOdds: 1.909,
			label: "b",
			result: "push" as const,
		},
	];
	const paid = bet(3, {
		market: legs[0]!.market,
		legs,
		decimalOdds: 2,
		result: "won",
		settledAt: 5,
	});
	const sunk = bet(4, {
		market: legs[0]!.market,
		legs: [legs[0]!, { ...legs[1]!, result: "lost" }],
		result: "lost",
		settledAt: 5,
	});
	const out = walletBeforeLiveGames(
		{ balance: 100, bets: [] as SportsbookBet[], history: [paid, sunk] },
		new Set([7]),
	);
	assert.strictEqual(out.balance, 80);
	assert.strictEqual(out.bets.length, 1);
	const reopened = out.bets[0]!;
	assert.strictEqual(reopened.decimalOdds, 2 * americanToDecimal(-110));
	assert.deepStrictEqual(
		reopened.legs!.map((leg) => leg.result),
		[undefined, undefined],
	);
	// Lost whatever the live game does - only its leg is undecided again.
	assert.strictEqual(out.history.length, 1);
	assert.strictEqual(out.history[0]!.result, "lost");
	assert.deepStrictEqual(
		out.history[0]!.legs!.map((leg) => leg.result),
		[undefined, "lost"],
	);
});

test("futures the live game's tip-off settled by ending the season are open again", () => {
	const champion = bet(3, {
		market: { type: "champion", pickTid: 1, season: 2025 },
		result: "won",
		settledAt: 5,
	});
	const winTotal = bet(4, {
		market: {
			type: "winTotal",
			pickTid: 1,
			side: "over",
			line: 40.5,
			season: 2025,
		},
		result: "won",
		settledAt: 4,
	});
	const lastYear = bet(5, {
		market: { type: "champion", pickTid: 1, season: 2024 },
		result: "won",
		settledAt: 3,
	});
	const wallet = {
		balance: 100,
		bets: [] as SportsbookBet[],
		history: [champion, winTotal, lastYear],
	};

	// The Finals' last game: the title's futures, not the regular season's.
	const finals = walletBeforeLiveGames(wallet, new Set([7]), {
		phase: PHASE.PLAYOFFS,
		season: 2025,
	});
	assert.strictEqual(finals.balance, 80);
	assert.deepStrictEqual(
		finals.bets.map((b) => b.betID),
		[3],
	);

	// The regular season's last game: both.
	const last = walletBeforeLiveGames(wallet, new Set([7]), {
		phase: PHASE.REGULAR_SEASON,
		season: 2025,
	});
	assert.strictEqual(last.balance, 60);
	assert.deepStrictEqual(
		last.bets.map((b) => b.betID),
		[3, 4],
	);

	// No phase held: as they are.
	assert.strictEqual(walletBeforeLiveGames(wallet, new Set([7])).balance, 100);
});

test("nothing live, the wallet as stored", () => {
	const wallet = {
		balance: 50,
		bets: [],
		history: [bet(1, { market: ml(7), result: "won" })],
	};
	assert.strictEqual(walletBeforeLiveGames(wallet, new Set()), wallet);
	assert.strictEqual(walletBeforeLiveGames(wallet, new Set([99])), wallet);
});

test("game lines off the board while a game is live", () => {
	const gate = {
		hidden: new Set([7]),
		dayCutoff: 40,
		games: new Map([[7, { teams: [{ tid: 1 }, { tid: 2 }] } as any]]),
	};
	// The next game of a team still playing.
	assert.isTrue(offBoardWhileLive(gate, { day: 41, homeTid: 3, awayTid: 2 }));
	assert.isTrue(offBoardWhileLive(gate, { day: 40, homeTid: 1, awayTid: 5 }));
	// A playoff day drawn up after it.
	assert.isTrue(offBoardWhileLive(gate, { day: 41, homeTid: 3, awayTid: 4 }));
	assert.isFalse(offBoardWhileLive(gate, { day: 40, homeTid: 3, awayTid: 4 }));
	assert.isFalse(
		offBoardWhileLive(
			{ hidden: new Set(), dayCutoff: undefined, games: new Map() },
			{ day: 41, homeTid: 1, awayTid: 2 },
		),
	);
});

test("futures come off the board only from the regular season's last week", () => {
	const live = [{ day: 100 }];
	assert.isFalse(futuresOffWhileLive([], [], true));
	assert.isFalse(futuresOffWhileLive(live, [{ day: 107 }], false));
	assert.isTrue(futuresOffWhileLive(live, [{ day: 106 }], false));
	assert.isTrue(futuresOffWhileLive(live, [], false));
	assert.isTrue(futuresOffWhileLive(live, [{ day: 107 }], true));
	assert.isTrue(
		futuresOffWhileLive([{ day: 100, playoffs: true }], [{ day: 107 }], false),
	);
	// By the date, where there is one.
	const dated = [{ day: 100, date: "2027-04-04" }];
	assert.isFalse(
		futuresOffWhileLive(dated, [{ day: 105, date: "2027-04-11" }], false),
	);
	assert.isTrue(
		futuresOffWhileLive(dated, [{ day: 105, date: "2027-04-10" }], false),
	);
});

test("live games are still to play in the schedule going in", () => {
	const schedule = [{ gid: 3 }, { gid: 4 }];
	assert.deepStrictEqual(
		scheduleGoingIn(schedule, [{ gid: 2 }, { gid: 1 }, { gid: 3 }]),
		[{ gid: 1 }, { gid: 2 }, { gid: 3 }, { gid: 4 }],
	);
	assert.strictEqual(scheduleGoingIn(schedule, []), schedule);
});

test("a series decided by a live game is open again, with nothing to say so", () => {
	const market: SportsbookMarket = {
		type: "series",
		season: 2025,
		tids: [1, 2],
		pick: { on: "winner", tid: 1 },
	};
	const decided = { ...market, decidedGid: 7 };
	const won = bet(3, { market: decided, result: "won", settledAt: 5 });
	const leg = {
		market: decided,
		americanOdds: 100,
		decimalOdds: 2,
		label: "a",
		result: "won" as const,
	};
	const parlay = bet(4, {
		market: decided,
		legs: [leg, { ...leg, market: ml(9), result: "lost" }],
		result: "lost",
		settledAt: 5,
	});
	const wallet = {
		balance: 100,
		bets: [] as SportsbookBet[],
		history: [won, parlay],
	};
	const out = walletBeforeLiveGames(wallet, new Set([7]));
	assert.strictEqual(out.balance, 80);
	assert.deepStrictEqual(out.bets[0]!.market, market);
	assert.deepStrictEqual(out.history[0]!.legs![0]!.market, market);
	assert.isUndefined(out.history[0]!.legs![0]!.result);
	assert.strictEqual(walletBeforeLiveGames(wallet, new Set([8])), wallet);
});
