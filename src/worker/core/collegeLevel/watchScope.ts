import { isSchoolTid } from "../../../common/college.ts";
import type { Player } from "../../../common/types.ts";
import { idb } from "../../db/index.ts";
import g from "../../util/g.ts";

// THE WATCH LIST ONLY SWITCH (collegeWatchOnly, per device - Alex 12-18): the
// college side as if the players flagged on this device's Watch List were
// all there is in college. Every college page that lists games or players
// asks this one place who is in it: the Daily Schedule's games, leaders and
// injuries, the scores bar, the ticker, League Leaders, the Top 25.
//
// A flagged player is in it while he plays college ball: a line for a school
// that season, or (this season) on a school's roster. His school's games are
// his: a game with one of them in it is a game of theirs, as a pro team's
// schedule is its players'. (A watch list is per device - sync/changeset.ts
// keeps each device's own flags - so the switch is too.)

export type WatchScope = {
	// The flagged players who play college ball (any season, for leader
	// boards over every season and careers).
	players: Player[];
	pids: Set<number>;
	// Their schools that season, and who of them at each.
	tids: Set<number>;
	byTid: Map<number, Player[]>;
};

export const collegeWatchOnly = () =>
	!!g.get("collegeLevel") && !!g.get("collegeWatchOnly");

// His schools in a season: the ones he has a line for, and this season the
// one he is on.
const schoolTidsOf = (p: Player, season: number) => {
	const tids = new Set<number>();
	for (const row of p.stats) {
		if (row.season === season && isSchoolTid(row.tid)) {
			tids.add(row.tid);
		}
	}
	if (
		season === g.get("season") &&
		isSchoolTid(p.tid) &&
		p.school !== undefined &&
		p.school.year0 <= season
	) {
		tids.add(p.tid);
	}
	return tids;
};

// The flagged players at schools, and their schools in `season` - or
// undefined with the switch off (everyone is in it).
export const collegeWatchScope = async (
	season: number = g.get("season"),
): Promise<WatchScope | undefined> =>
	collegeWatchOnly() ? await flaggedCollegePlayers(season) : undefined;

// The flagged players at schools, and their schools in `season`, the switch
// on or not (the Scouting Report's).
export const flaggedCollegePlayers = async (
	season: number = g.get("season"),
): Promise<WatchScope> => {
	const players: Player[] = [];
	const byTid = new Map<number, Player[]>();
	for (const p of await idb.merged.players.getAll({ watch: true })) {
		const collegeBall =
			p.stats.some((row) => isSchoolTid(row.tid)) || isSchoolTid(p.tid);
		if (!collegeBall) {
			continue;
		}
		players.push(p);
		for (const tid of schoolTidsOf(p, season)) {
			byTid.getOrInsertComputed(tid, () => []).push(p);
		}
	}
	return {
		players,
		pids: new Set(players.map((p) => p.pid)),
		tids: new Set(byTid.keys()),
		byTid,
	};
};

// A game of theirs: one of its sides is a flagged player's school.
export const inWatchScope = (
	scope: WatchScope | undefined,
	teams: readonly { tid: number }[],
) => !scope || teams.some((t) => scope.tids.has(t.tid));

// What a cached answer was built for: the switch and who is flagged.
export const watchScopeKey = (scope: WatchScope | undefined) =>
	scope
		? `w${[...scope.pids].sort((a, b) => a - b).join(",")}|${[...scope.tids]
				.sort((a, b) => a - b)
				.join(",")}`
		: "";
