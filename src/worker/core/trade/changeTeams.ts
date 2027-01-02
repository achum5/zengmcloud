import { idb } from "../../db/index.ts";
import type { Trade, TradeTeam, TradeTeams } from "../../../common/types.ts";
import get from "./get.ts";

const emptyTeam = (tid: number): TradeTeam => ({
	tid,
	pids: [],
	pidsExcluded: [],
	dpids: [],
	dpidsExcluded: [],
});

// The teams that could come into a trade: those of `tids` not in it, and not
// turned down for it, each with what has been ruled out of its own.
export const couldComeIn = (
	{ left = [], teams: inIt }: Pick<Trade, "left" | "teams">,
	teams: TradeTeams,
	tids: readonly number[],
): TradeTeam[] =>
	tids
		.filter(
			(tid) =>
				!teams.some((t) => t.tid === tid) &&
				!left.some((t) => t.tid === tid && t.out),
		)
		.map((tid) => {
			const before = [...inIt, ...left].find((t) => t.tid === tid);
			return {
				...emptyTeam(tid),
				pidsExcluded: before?.pidsExcluded ?? [],
				dpidsExcluded: before?.dpidsExcluded ?? [],
			};
		});

/**
 * The same trade with other teams in it, or other pieces: what was ruled out
 * of a team that isn't in it any more is kept.
 *
 * @param out Teams turned down for it, that aren't to be brought into it again.
 */
const changeTeams = async (teams: TradeTeams, out: readonly number[] = []) => {
	const tr = await get();
	const { left: left0 = [] } = tr;
	const tids = new Set([...tr.teams.slice(1), ...left0].map(({ tid }) => tid));
	const left = [];
	for (const tid of new Set([...tids, ...out])) {
		const isOut =
			out.includes(tid) || left0.some((t) => t.tid === tid && t.out);
		// (Of one that's in it, the trade has it.)
		const { pidsExcluded, dpidsExcluded } = teams.some((t) => t.tid === tid)
			? emptyTeam(tid)
			: ([...tr.teams, ...left0].find((t) => t.tid === tid) ?? emptyTeam(tid));
		if (isOut || pidsExcluded.length > 0 || dpidsExcluded.length > 0) {
			left.push({
				tid,
				pidsExcluded,
				dpidsExcluded,
				...(isOut ? { out: true as const } : undefined),
			});
		}
	}

	tr.teams = teams;
	delete tr.left;
	if (left.length > 0) {
		tr.left = left;
	}
	await idb.cache.trade.put(tr);
};

export default changeTeams;
