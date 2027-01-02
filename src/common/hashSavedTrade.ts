import {
	destinationOf,
	isMultiTeam,
	type TradeTeamLike,
} from "./tradeSides.ts";
import type { TradeTeams } from "./types.ts";

const inOrder = (ids: readonly number[]) => [...ids].sort((a, b) => a - b);

// A trade as a line of text: each team with the pieces it gives up, in order.
// Two teams, as it has always been, so what is saved still opens: [tid, pids,
// dpids, tid, pids, dpids]. More: a list for each team, [tid, pids, dpids,
// where each pid goes, where each dpid goes].
export const hashSavedTrade = (
	tradeTeams: readonly [TradeTeamLike, TradeTeamLike, ...TradeTeamLike[]],
) =>
	JSON.stringify(
		isMultiTeam(tradeTeams)
			? tradeTeams.map((t) => {
					const pids = inOrder(t.pids);
					const dpids = inOrder(t.dpids);
					return [
						t.tid,
						pids,
						dpids,
						pids.map((id) => destinationOf(tradeTeams, t, "pids", id)),
						dpids.map((id) => destinationOf(tradeTeams, t, "dpids", id)),
					];
				})
			: tradeTeams.flatMap(({ tid, pids, dpids }) => [
					tid,
					inOrder(pids),
					inOrder(dpids),
				]),
	);

const teamOf = (tid: number, pids: number[], dpids: number[]) => ({
	tid,
	pids,
	dpids,
	pidsExcluded: [],
	dpidsExcluded: [],
});

export const tradeTeamsOf = (hash: string): TradeTeams => {
	const values = JSON.parse(hash);

	if (Array.isArray(values[0])) {
		const to = (ids: number[], tids: number[]) =>
			Object.fromEntries(ids.map((id, i) => [id, tids[i]!]));
		return values.map(
			([tid, pids, dpids, pidsTo, dpidsTo]: [
				number,
				number[],
				number[],
				number[],
				number[],
			]) => ({
				...teamOf(tid, pids, dpids),
				to: { pids: to(pids, pidsTo), dpids: to(dpids, dpidsTo) },
			}),
		);
	}

	return [
		teamOf(values[0], values[1], values[2]),
		teamOf(values[3], values[4], values[5]),
	];
};

// The same trade, whichever team in it is first.
export const sameTradeKey = (hash: string) => {
	const [a, b, ...more] = tradeTeamsOf(hash).sort((x, y) => x.tid - y.tid);
	return hashSavedTrade([a!, b!, ...more]);
};
