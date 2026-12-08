import type {
	LegacySchoolSeason,
	SchoolSeason,
} from "../../common/collegeTypes.ts";
import { schoolTid } from "../../common/college.ts";
import { idb } from "../../worker/db/index.ts";
import { NUM_PRIOR_SEASONS_TEAM_SEASONS } from "../../worker/db/Cache.ts";
import { g } from "../../worker/util/index.ts";
import {
	legacySchoolSeasonRows,
	newSchoolSeason,
} from "../../worker/core/collegeLevel/seasonRows.ts";

// Tests' schools' seasons, written in the old one-row shape
// (LegacySchoolSeason: record, points and stat totals together) and saved as
// the pro rows a school's season is now (teamSeasons + teamStats), the way
// the database upgrade turns an old row into them.

export const legacyRid = (season: number, sid: number) => `${season}-${sid}`;

export const putLegacySchoolSeason = async (old: LegacySchoolSeason) => {
	const existing = await idb.cache.teamSeasons.indexGet(
		"teamSeasonsBySeasonTid",
		[old.season, schoolTid(old.sid)],
	);
	const { teamSeason, teamStats } = legacySchoolSeasonRows(
		old,
		await idb.cache.schools.get(old.sid),
	);
	if (existing) {
		(teamSeason as any).rid = existing.rid;
	}
	await idb.cache.teamSeasons.put(teamSeason as any);
	for (const row of teamStats) {
		const existingStats = await idb.cache.teamStats.indexGet(
			"teamStatsByPlayoffsTid",
			[row.playoffs, row.tid],
		);
		if (existingStats && existingStats.season === row.season) {
			row.rid = existingStats.rid;
		}
		await idb.cache.teamStats.put(row);
	}
};

// A school's row as saved now.
export const schoolSeasonOf = async (sid: number, season: number) =>
	(await idb.cache.teamSeasons.indexGet("teamSeasonsBySeasonTid", [
		season,
		schoolTid(sid),
	])) as unknown as SchoolSeason | undefined;

// An older season's row, saved in the database (and in the cache too when
// it's one of the seasons the cache holds, as filling it would).
export const putLegacySchoolSeasonInDb = async (old: LegacySchoolSeason) => {
	const { teamSeason, teamStats } = legacySchoolSeasonRows(
		old,
		await idb.cache.schools.get(old.sid),
	);
	// (Ids the cache hands out, so none is used twice.)
	const rid = (idb.cache._maxIds.teamSeasons += 1);
	await idb.league.put("teamSeasons", { ...teamSeason, rid } as any);
	const statsRids = [];
	for (const row of teamStats) {
		const statsRid = (idb.cache._maxIds.teamStats += 1);
		await idb.league.put("teamStats", { ...row, rid: statsRid });
		statsRids.push(statsRid);
	}
	if (old.season >= g.get("season") - NUM_PRIOR_SEASONS_TEAM_SEASONS) {
		await idb.cache.teamSeasons.put({ ...teamSeason, rid } as any);
	}
	if (old.season === g.get("season")) {
		for (const [i, row] of teamStats.entries()) {
			await idb.cache.teamStats.put({ ...row, rid: statsRids[i] });
		}
	}
};

// A school's fresh row for a season, as the season's start makes it.
export const freshSchoolSeason = (
	season: number,
	sid: number,
	cid: number,
	prestige: number,
) =>
	newSchoolSeason(
		{
			sid,
			cid,
			region: `School ${sid}`,
			name: "",
			abbrev: `S${sid}`,
			colors: ["#000000", "#cccccc", "#ffffff"],
			prestige,
			pop: 1,
			stadiumCapacity: 10000,
		},
		season,
	) as SchoolSeason;

export const putSchoolSeason = (ss: SchoolSeason) =>
	idb.cache.teamSeasons.put(ss as any);

// Schools for a test that plays college games: each one's row of the teams
// store and its row for the season, where it has none yet. A college game
// loads its schools as BBGM loads any team (game/loadTeams.ts), which needs
// both.
export const putTestSchools = async (
	sids: Iterable<number>,
	season: number = g.get("season"),
	cid = 0,
) => {
	for (const sid of new Set(sids)) {
		if (!(await idb.cache.schools.get(sid))) {
			await idb.cache.schools.put({
				sid,
				cid,
				region: `School ${sid}`,
				name: "",
				abbrev: `S${sid}`,
				colors: ["#000000", "#cccccc", "#ffffff"],
				state: "NY",
				prestige: 50,
				facilities: 50,
				pop: 1,
				stadiumCapacity: 10000,
			} as any);
		}
		if (!(await schoolSeasonOf(sid, season))) {
			await putSchoolSeason(freshSchoolSeason(season, sid, cid, 50));
		}
	}
};
