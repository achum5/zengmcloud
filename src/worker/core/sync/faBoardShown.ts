import { PHASE, PLAYER } from "../../../common/constants.ts";
import type { FaDayResults, Player } from "../../../common/types.ts";
import { orderBy } from "../../../common/utils.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import { getContractDemand } from "../contract/index.ts";
import { isServed } from "./draftNight.ts";
import { faBoardActive, faBoardKnown, getMyFaBoard } from "./faBoard.ts";
import { mostLeft } from "./faSettle.ts";
import type { FaWants } from "./types.ts";

// This device's own team's board as the pages show it, in a league with a server
// of its own, while there are free agents to be had: whoever on it still is one.
// (No `wants`: the room hasn't said what's on it.)
export const faBoardShown = async (): Promise<
	{ wants?: FaWants } | undefined
> => {
	if (!isServed() || !faBoardActive()) {
		return;
	}
	if (!faBoardKnown()) {
		return {};
	}
	const mine = getMyFaBoard();
	const pids: number[] = [];
	const offers: NonNullable<FaWants["offers"]> = {};
	for (const pid of mine?.pids ?? []) {
		if ((await idb.cache.players.get(pid))?.tid === PLAYER.FREE_AGENT) {
			pids.push(pid);
			const offer = mine?.offers?.[pid];
			if (offer !== undefined) {
				offers[pid] = offer;
			}
		}
	}
	return { wants: { pids, offers, most: mine && (await mostLeft(mine)) } };
};

// What each asks for before his mood is in it, by pid.
export const normalPrices = (players: Player[]): Record<number, number> =>
	Object.fromEntries(
		players.map((p) => [p.pid, getContractDemand(p).amount] as const),
	);

// How the boards went, newest first: of the last free agency, and of the season
// since.
export const faResultsShown = async (): Promise<
	Pick<FaDayResults, "key" | "daysLeft" | "day" | "date" | "items">[]
> => {
	const season = g.get("season");
	const since = (row: FaDayResults) =>
		row.season === season
			? g.get("phase") < PHASE.PLAYOFFS || row.day === undefined
			: row.season === season - 1 &&
				g.get("phase") < PHASE.PLAYOFFS &&
				row.day === undefined;
	const byKey = new Map<string, FaDayResults>();
	for (const row of [
		...(((await (idb.league as any).getAll("faDayResults")) ??
			[]) as FaDayResults[]),
		...(await idb.cache.faDayResults.getAll()),
	]) {
		if (since(row) && row.items.length > 0) {
			byKey.set(row.key, row);
		}
	}
	return orderBy([...byKey.values()], "at", "desc").map(
		({ key, daysLeft, day, date, items }) => ({
			key,
			daysLeft,
			day,
			date,
			items,
		}),
	);
};
