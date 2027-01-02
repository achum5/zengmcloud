import g from "./g.ts";
import { getTeamInfoBySeason } from "./getTeamInfoBySeason.ts";
import helpers from "./helpers.ts";
import { idb } from "../db/index.ts";
import { giverOf } from "../../common/tradeSides.ts";
import type { EventBBGM } from "../../common/types.ts";
import type {
	NewsDeal,
	NewsDealSide,
	NewsPerson,
	NewsSigning,
} from "./leagueNews.ts";
import { onceA, type FameScale } from "./newsFame.ts";

// What the league's news (leagueNews.ts, newsStories.ts) is told from, read
// off its events and players.

// How good he is, which is how big his news is: as he is now, or as he was
// that season.
export const personOf = async (
	pid: number,
	season: number,
	scale: FameScale,
): Promise<NewsPerson | undefined> => {
	const p = await idb.merged.players.get(pid);
	if (!p) {
		return undefined;
	}
	const then =
		season === g.get("season")
			? undefined
			: p.ratings.findLast((row) => row.season === season)?.ovr;
	const value = then ?? p.valueFuzz;
	const fame = scale(value);
	const past = onceA(p, fame, season);
	return {
		pid,
		name: `${p.firstName} ${p.lastName}`.trim(),
		value,
		fame: fame + (past?.fame ?? 0),
		...(past ? { once: past.once } : {}),
	};
};

export const clubNameOf = async (tid: number, season: number) =>
	(await getTeamInfoBySeason(tid, season))?.name ?? "";

export const dealOf = async (
	e: Extract<EventBBGM, { type: "trade" }>,
	scale: FameScale,
): Promise<NewsDeal | undefined> => {
	const { teams } = e;
	if (!teams) {
		return undefined;
	}
	const sides: NewsDealSide[] = [];
	for (const [i, tid] of e.tids.entries()) {
		const players: NewsDealSide["players"] = [];
		let picks = 0;
		for (const asset of teams[i]!.assets) {
			if ("pid" in asset) {
				const p = await personOf(asset.pid, e.season, scale);
				players.push({
					...(p ?? { pid: asset.pid, name: asset.name, value: 0, fame: 0 }),
					fromTid: giverOf(e.tids, i, asset),
				});
			} else {
				picks += 1;
			}
		}
		sides.push({ tid, team: await clubNameOf(tid, e.season), players, picks });
	}
	return {
		eid: e.eid,
		...(e.date ? { date: e.date } : {}),
		sides,
	};
};

export const signingOf = async (
	e: Extract<EventBBGM, { type: "freeAgent" | "reSigned" }>,
	scale: FameScale,
): Promise<NewsSigning | undefined> => {
	const man = await personOf(e.pids[0], e.season, scale);
	return man && !e.college
		? {
				eid: e.eid,
				...(e.date ? { date: e.date } : {}),
				tid: e.tids[0],
				team: await clubNameOf(e.tids[0], e.season),
				man,
				extension: e.type === "reSigned",
				...(e.contract
					? {
							contract: `${helpers.formatCurrency(e.contract.amount / 1000, "M")} a year through ${e.contract.exp}`,
						}
					: {}),
			}
		: undefined;
};
