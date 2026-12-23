import type { SportsbookMarket } from "./types.ts";

// BETS ON A PLAYOFF SERIES: who wins it, by how many games, in how many games,
// and exactly how it ends. Every one of them is a statement about the final
// score of the series, so there is one rule for all of them - which finals a
// pick wins on - and it both prices a pick (the chances of the finals it wins
// on, added up) and grades it (every final still possible agrees).

// Games won, in the order of the series' `tids`.
export type SeriesScore = [number, number];

export type SeriesMarket = Extract<SportsbookMarket, { type: "series" }>;
export type SeriesPick = SeriesMarket["pick"];

export const winsNeeded = (bestOf: number) => Math.ceil(bestOf / 2);

// Every way a series can still end from this score.
export const possibleFinals = (
	bestOf: number,
	won: SeriesScore,
): SeriesScore[] => {
	const need = winsNeeded(bestOf);
	if (won[0] >= need || won[1] >= need) {
		return [won];
	}
	const finals: SeriesScore[] = [];
	for (let lost = won[1]; lost < need; lost++) {
		finals.push([need, lost]);
	}
	for (let lost = won[0]; lost < need; lost++) {
		finals.push([lost, need]);
	}
	return finals;
};

// Whether a pick wins on a final. (The lines are all half games: no pushes.)
export const seriesPickWins = (
	pick: SeriesPick,
	tids: readonly [number, number],
	final: SeriesScore,
): boolean => {
	if (pick.on === "games") {
		return final[0] + final[1] > pick.line === (pick.side === "over");
	}
	const i = tids[0] === pick.tid ? 0 : 1;
	const margin = final[i] - final[1 - i]!;
	if (pick.on === "spread") {
		return margin + pick.line > 0;
	}
	return (
		margin > 0 && (pick.on === "winner" || final[0] + final[1] === pick.games)
	);
};

// How a pick stands at a score: decided as soon as every final left agrees (a
// series that goes to 3-3 has gone over 5.5 games already).
export const gradeSeriesPick = (
	pick: SeriesPick,
	tids: readonly [number, number],
	bestOf: number,
	won: SeriesScore,
): "won" | "lost" | undefined => {
	const outcomes = new Set(
		possibleFinals(bestOf, won).map((final) =>
			seriesPickWins(pick, tids, final),
		),
	);
	return outcomes.size > 1 ? undefined : outcomes.has(true) ? "won" : "lost";
};

// The two teams of a series, whichever order they come in.
export const sameSeries = (
	a: readonly [number, number],
	b: readonly [number, number],
) => (a[0] === b[0] && a[1] === b[1]) || (a[0] === b[1] && a[1] === b[0]);
