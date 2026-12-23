import {
	sameSeries,
	seriesPickWins,
	type SeriesPick,
	winsNeeded,
} from "../../../common/seriesBets.ts";
import { isCollegeGid } from "../../../common/college.ts";
import type { SeriesFinals } from "../../../common/sportsbookFutures.ts";
import type { LiveGate } from "../../util/liveGameGate.ts";
import { futuresOverround, holdBoard, priceHeld } from "./futuresPricing.ts";

// WHAT A PLAYOFF SERIES IS PRICED AT, off the chance of each final score it can
// still have (simulatePlayoffBracket's seriesFinals: the same worlds, injuries
// and home courts the title is priced on, so they can't contradict each other).

// The holds, off real boards. A series' winner, spread and number of games are
// two-way markets, held like one: 104.2% (OKC -700, IND +500, 2025 Finals;
// SAS -205, NYK +170, 2026 Finals), 104.8% (NYK +1.5 -140, SAS -1.5 +115),
// 104.6% (over 5.5 -170, under +140). An exact result pays the book more the
// more ways there are left: 116% on all eight before the 2026 Finals, 107.8%
// (ESPN BET) and 109.7% (FOX) on the four left in the 2024 Finals at 3-1.
// (Those are posted prices: rounding to the ladder adds the last few points,
// and this comes out at 116.5% and 109% posted.)
const TWO_WAY = futuresOverround(2, 0);
const EXACT_PER_RESULT = 0.015;
export const exactOverround = (results: number) =>
	TWO_WAY + EXACT_PER_RESULT * Math.max(0, results - 2);

// (A price as short as this is a result as good as known: see SETTLED_PRICE.)
const LONGEST_LAY = -9000;

// A market's prices in the order of its chances, or undefined once it's as
// good as decided.
const priceAll = (probs: number[], overround: number) => {
	if (probs.some((p) => p <= 0)) {
		return undefined;
	}
	const held = holdBoard(new Map(probs.entries()), overround);
	const prices = probs.map((_, i) => priceHeld(held.get(i)!));
	return prices.some((price) => price <= LONGEST_LAY) ? undefined : prices;
};

const closestToEven = <T extends { p: number }>(lines: T[]): T | undefined => {
	const open = lines.filter(({ p }) => p > 0 && p < 1);
	return open.length === 0
		? undefined
		: open.reduce((best, line) =>
				Math.abs(line.p - 0.5) < Math.abs(best.p - 0.5) ? line : best,
			);
};

export const priceSeries = ({ bestOf, finals, tids, won }: SeriesFinals) => {
	const chance = (pick: SeriesPick) =>
		finals.reduce(
			(sum, { prob, score }) =>
				seriesPickWins(pick, tids, score) ? sum + prob : sum,
			0,
		);
	const twoWay = (p: number) => priceAll([p, 1 - p], TWO_WAY);
	const need = winsNeeded(bestOf);

	// (Down to one game, it's that game's moneyline.)
	const lastGame = won[0] === need - 1 && won[1] === need - 1;

	const [home, away] = lastGame
		? []
		: (twoWay(chance({ on: "winner", tid: tids[0] })) ?? []);

	// The spread and the number of games: at the line nearest a coin flip.
	// (Half a game is the winner.)
	const spreads = [];
	for (let line = 1.5; line < need; line++) {
		for (const signed of [-line, line]) {
			spreads.push({
				line: signed,
				p: chance({ on: "spread", tid: tids[0], line: signed }),
			});
		}
	}
	const spread = lastGame ? undefined : closestToEven(spreads);
	const spreadPrices = spread && twoWay(spread.p);
	const totals = [];
	for (let line = need + 0.5; line < 2 * need - 1; line++) {
		totals.push({ line, p: chance({ on: "games", side: "over", line }) });
	}
	const games = closestToEven(totals);
	const gamesPrices = games && twoWay(games.p);

	const exact = lastGame
		? undefined
		: priceAll(
				finals.map(({ prob }) => prob),
				exactOverround(finals.length),
			);

	return {
		winner:
			home !== undefined && away !== undefined ? { home, away } : undefined,
		// (The home-court side's line, as a game's spread is the home team's.)
		spread: spreadPrices
			? { line: spread!.line, home: spreadPrices[0]!, away: spreadPrices[1]! }
			: undefined,
		games: gamesPrices
			? { line: games!.line, over: gamesPrices[0]!, under: gamesPrices[1]! }
			: undefined,
		exact: (exact ?? []).map((americanOdds, i) => {
			const [a, b] = finals[i]!.score;
			return { tid: tids[a > b ? 0 : 1], games: a + b, americanOdds };
		}),
	};
};

type SeriesPrices = ReturnType<typeof priceSeries>;

export const hasPrices = ({ exact, games, spread, winner }: SeriesPrices) =>
	!!winner || !!spread || !!games || exact.length > 0;

// What the board has this bet at now. undefined: it isn't on it.
export const seriesBoardOdds = (
	prices: SeriesPrices,
	tids: readonly [number, number],
	pick: SeriesPick,
): number | undefined => {
	if (pick.on === "exact") {
		return prices.exact.find(
			({ games, tid }) => tid === pick.tid && games === pick.games,
		)?.americanOdds;
	}
	if (pick.on === "games") {
		return prices.games?.line === pick.line
			? prices.games[pick.side]
			: undefined;
	}
	if (!tids.includes(pick.tid)) {
		return undefined;
	}
	const side = pick.tid === tids[0] ? "home" : "away";
	if (pick.on === "winner") {
		return prices.winner?.[side];
	}
	const { spread } = prices;
	return spread && (side === "home" ? spread.line : -spread.line) === pick.line
		? spread[side]
		: undefined;
};

// Which of a round's series to leave off the board while a game is live: the
// ones being played, whose score has the live game's result in it already. All
// of them if a live game isn't in this round's series at all (its tip-off drew
// the round up), or it can't be told what it is.
export const seriesLiveNow = (
	gate: Pick<LiveGate, "hidden" | "games">,
	round: readonly (readonly [number, number])[],
): ((tids: readonly [number, number]) => boolean) => {
	const live: [number, number][] = [];
	for (const gid of gate.hidden) {
		if (isCollegeGid(gid)) {
			continue;
		}
		const teams = gate.games.get(gid)?.teams;
		if (teams && (teams[0].tid < 0 || teams[1].tid < 0)) {
			continue; // The All-Star Game
		}
		const tids: [number, number] | undefined = teams && [
			teams[0].tid,
			teams[1].tid,
		];
		if (!tids || !round.some((series) => sameSeries(series, tids))) {
			return () => true;
		}
		live.push(tids);
	}
	return (tids) => live.some((one) => sameSeries(one, tids));
};
