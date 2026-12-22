import g from "./g.ts";
import { getTeamInfoBySeason } from "./getTeamInfoBySeason.ts";
import helpers from "./helpers.ts";
import { idb } from "../db/index.ts";
import type { EventBBGM } from "../../common/types.ts";
import type { NewsDeal, NewsDealSide, NewsSigning } from "./leagueNews.ts";

// What the league's news (leagueNews.ts, newsStories.ts) is told from, read
// off its events and players: for the Daily Schedule's headlines and the News
// Feed.

export type NewsPerson = { pid: number; name: string; value: number };

// How good he is, which is how big his news is: as he is now, or as he was
// that season.
export const personOf = async (
	pid: number,
	season = g.get("season"),
): Promise<NewsPerson | undefined> => {
	const p = await idb.merged.players.get(pid);
	if (!p) {
		return undefined;
	}
	const then =
		season === g.get("season")
			? undefined
			: p.ratings.findLast((row) => row.season === season)?.ovr;
	return {
		pid,
		name: `${p.firstName} ${p.lastName}`.trim(),
		value: then ?? p.valueFuzz,
	};
};

export const clubNameOf = async (tid: number, season: number) =>
	(await getTeamInfoBySeason(tid, season))?.name ?? "";

export const dealOf = async (
	e: Extract<EventBBGM, { type: "trade" }>,
	age = 0,
): Promise<NewsDeal | undefined> => {
	const { teams } = e;
	if (!teams) {
		return undefined;
	}
	const side = async (i: 0 | 1): Promise<NewsDealSide> => {
		const players: NewsDealSide["players"] = [];
		let picks = 0;
		for (const asset of teams[i].assets) {
			if ("pid" in asset) {
				const p = await personOf(asset.pid, e.season);
				players.push(p ?? { pid: asset.pid, name: asset.name, value: 0 });
			} else {
				picks += 1;
			}
		}
		const tid = e.tids[i];
		return { tid, team: await clubNameOf(tid, e.season), players, picks };
	};
	return {
		eid: e.eid,
		age,
		...(e.date ? { date: e.date } : {}),
		sides: [await side(0), await side(1)],
	};
};

export const signingOf = async (
	e: Extract<EventBBGM, { type: "freeAgent" | "reSigned" }>,
	age = 0,
): Promise<NewsSigning | undefined> => {
	const man = await personOf(e.pids[0], e.season);
	return man && !e.college
		? {
				eid: e.eid,
				age,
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
