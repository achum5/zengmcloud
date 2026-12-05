import {
	collegeClassLabel,
	schoolTid,
	sidOfTid,
} from "../../common/college.ts";
import { decodeStatsRow } from "../../common/collegeBox.ts";
import {
	COLLEGE_BOX_STATS,
	type CollegeStatsRow,
} from "../../common/collegeTypes.ts";
import { PLAYER, PLAYER_STATS_TABLES } from "../../common/constants.ts";
import type {
	Player,
	PlayerAttr,
	PlayerRatingAttr,
	PlayerStatType,
} from "../../common/types.ts";
import { player } from "../core/index.ts";
import { getSchools } from "../core/collegeLevel/read.ts";
import { idb } from "../db/index.ts";
import { g } from "../util/index.ts";
import { processPlayerStats } from "../util/processPlayerStats.ts";

// The college level on the pro Player Ratings and Injuries pages
// (playerRatings.ts getPlayers): a season's college players, every school's
// or one's, formatted as those pages take a team's, with the school as the
// team and their college stat line (per game) as the season's stats.

// The season's stat lines, all schools or one.
export const collegeStatRows = async (
	season: number,
	sid?: number,
): Promise<CollegeStatsRow[]> => {
	if (season === g.get("season")) {
		return sid === undefined
			? idb.cache.collegeStats.getAll()
			: idb.cache.collegeStats.indexGetAll("collegeStatsBySeasonSid", [
					[season, sid],
					[season, sid],
				]);
	}
	return idb.league.getAllFromIndex(
		"collegeStats",
		"season, sid",
		sid === undefined
			? IDBKeyRange.bound([season], [season, Infinity])
			: IDBKeyRange.only([season, sid]),
	);
};

// A college player's school this season: where he is now, if he's still in
// college, or where his stat line was (a past season).
const schoolOf = (p: Player, season: number, statSid: number | undefined) => {
	if (statSid !== undefined) {
		return statSid;
	}
	if (season === g.get("season") && p.tid === PLAYER.COLLEGE) {
		return p.school?.sid;
	}
	return undefined;
};

export const getCollegePlayers = async <
	Attrs extends Readonly<PlayerAttr[]>,
	Ratings extends Readonly<PlayerRatingAttr[]>,
>(
	season: number,
	// A school, or all of them.
	tid: number | undefined,
	attrs: Attrs,
	ratings: Ratings,
	stats: readonly string[],
	// (Advanced Player Search takes per 36 and totals too.)
	statType: PlayerStatType = "perGame",
) => {
	const sid = tid === undefined ? undefined : sidOfTid(tid);
	const current = season === g.get("season");
	const statRows = await collegeStatRows(season, sid);
	const statByPid = new Map(statRows.map((row) => [row.pid, row]));

	let playersRaw: Player[];
	if (current) {
		// The rosters as they are now (not next season's signees), and anyone
		// who played this season and has since left.
		const onRosters = (
			await idb.cache.players.indexGetAll("playersByTid", PLAYER.COLLEGE)
		).filter(
			(p) =>
				p.school !== undefined &&
				p.school.year0 <= season &&
				(sid === undefined || p.school.sid === sid),
		);
		const have = new Set(onRosters.map((p) => p.pid));
		const left = await idb.merged.players.getAll({
			pids: statRows.map((row) => row.pid).filter((pid) => !have.has(pid)),
		});
		playersRaw = [...onRosters, ...left];
	} else {
		playersRaw = await idb.merged.players.getAll({
			pids: [...statByPid.keys()],
		});
	}

	const formatted = await player.formatAll(playersRaw, {
		attrs: [
			"pid",
			"firstName",
			"lastName",
			"age",
			"injury",
			"hof",
			"watch",
			"tid",
			"draft",
			"awards",
			...attrs,
		],
		ratings: ["ovr", "pot", "skills", "pos", ...ratings],
		season,
		showNoStats: true,
		showRookies: true,
		fuzz: true,
	});

	const schools = await getSchools();
	const rawByPid = new Map(playersRaw.map((p) => [p.pid, p]));
	const statsTable = PLAYER_STATS_TABLES.regular!.stats;

	const out = [];
	for (const p of formatted) {
		const pid = p.pid as number;
		const raw = rawByPid.get(pid)!;
		const row = statByPid.get(pid);
		const playerSid = schoolOf(raw, season, row?.sid);
		if (playerSid === undefined) {
			continue;
		}
		const school = schools.get(playerSid);
		const totals: Record<string, number> = { gp: 0, ba: 0 };
		if (row) {
			const line = decodeStatsRow(row);
			totals.gp = line.gp;
			for (const key of COLLEGE_BOX_STATS) {
				totals[key] = line[key];
			}
		}
		const processed = processPlayerStats(
			totals as any,
			statsTable.filter((stat) => stats.includes(stat)),
			statType,
		);
		const statsOut: Record<string, any> = {
			...processed,
			gp: totals.gp,
			abbrev: school?.abbrev ?? "",
			tid: schoolTid(playerSid),
			jerseyNumber: undefined,
		};
		for (const stat of stats) {
			statsOut[stat] ??= 0;
		}
		out.push({
			...p,
			// Still at this school: its tid, as a pro player's is his team's.
			tid:
				raw.tid === PLAYER.COLLEGE && raw.school?.sid === playerSid
					? schoolTid(playerSid)
					: raw.tid,
			abbrev: school?.abbrev ?? "",
			contract: { amount: 0, exp: season },
			classLabel: raw.school
				? collegeClassLabel({ collegeYear0: raw.school.year0 }, season)
				: "",
			// NIL this season (thousands), where a pro has a contract.
			nil: current && raw.tid === PLAYER.COLLEGE ? raw.school?.nil : undefined,
			stats: statsOut,
		});
	}
	return out;
};
