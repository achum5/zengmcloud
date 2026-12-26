import { idb } from "../db/index.ts";
import type { Player, PlayerStats } from "../../common/types.ts";
import { groupByUnique, last } from "../../common/utils.ts";
import { statsRowIsCurrent } from "../core/player/statsRowIsCurrent.ts";
import { processPlayerStats } from "./processPlayerStats.ts";
import helpers from "./helpers.ts";
import { bySport } from "../../common/sportFunctions.ts";
import { SCHOOL_TID_OFFSET } from "../../common/college.ts";

export const advStatsSave = async (
	players: any[],
	playersRaw: Player[],
	updatedStats: Record<string, number[] | number[][]>,
	{
		onlyPids,
		rows,
		seasonStats,
	}: {
		// Only these players' rows written (the rest still counted in the
		// league's numbers): the college level's after a night, those who
		// played, so the thousands of others aren't rewritten every night.
		onlyPids?: Set<number>;
		// The row each player's numbers came from (getPlayers), if not his
		// newest.
		rows?: PlayerStats[];
		// Stats that are the player's whole season whoever he played for, by
		// pid: they go on every row of a traded player's season.
		seasonStats?: ReadonlyMap<number, Record<string, number>>;
	} = {},
) => {
	const playersByPid = groupByUnique(playersRaw, (p) => p.pid);
	const playersToSave = [];
	const keys = Object.keys(updatedStats);
	for (const [i, { pid }] of players.entries()) {
		if (onlyPids && !onlyPids.has(pid)) {
			continue;
		}
		const p = playersByPid[pid];

		if (p) {
			const ps = rows ? rows[i] : p.stats.at(-1);

			if (ps) {
				// Advanced stats are written by dynamic keys, so treat the row as a generic record
				const psRecord: Record<string, unknown> = ps;
				for (const key of keys) {
					if (!Number.isNaN(updatedStats[key]![i])) {
						psRecord[key] = updatedStats[key]![i];
					}
				}

				const seasonLine = seasonStats?.get(pid);
				if (seasonLine) {
					for (const row of p.stats) {
						if (row.season === ps.season && row.playoffs === ps.playoffs) {
							Object.assign(row, seasonLine);
						}
					}
				}

				playersToSave.push(p);
			}
		}
	}
	await idb.cache.players.putAll(playersToSave);
};

export const PLAYER_STATS = bySport({
	baseball: [
		"h",
		"2b",
		"3b",
		"hr",
		"bb",
		"hbp",
		"ab",
		"sb",
		"cs",
		"gpF",
		"po",
		"poSo",
		"outs",
		"er",
		"bf",
		"pa",
		"gp",
		"gpPit",
	],
	basketball: [
		"min",
		"tp",
		"ast",
		"fg",
		"ft",
		"tov",
		"fga",
		"fta",
		"trb",
		"orb",
		"stl",
		"blk",
		"pf",
		"drb",
		"pts",
		"pm",
	],
	football: [
		"gp",
		"gs",
		"pss",
		"pssYds",
		"pssAdjYdsPerAtt",
		"rus",
		"rusYds",
		"rusYdsPerAtt",
		"rec",
		"recYds",
		"defSk",
		"defFmbRec",
		"defFmbFrc",
		"defInt",
		"defPssDef",
		"defIntTD",
		"defFmbTD",
		"defTck",
		"prTD",
		"krTD",
		"fg0",
		"fg20",
		"fg30",
		"fg40",
		"fg50",
		"fga0",
		"fga20",
		"fga30",
		"fga40",
		"fga50",
		"xp",
		"xpa",
		"pnt",
		"pntYds",
		"pntBlk",
		"pbw",
		"pba",
		"pbwr",
		"rbw",
		"rba",
		"rbwr",
	],
	hockey: ["gp", "min", "g", "a", "sa", "ga", "pm"],
});

// Since WAR uses current team's stats rather than mergedStats, we can avoid a player.formatAll call
export const getPlayers = async (
	playoffs: boolean,
	// The college level's players (on schools' rosters, at their tids)
	// instead of the pros'.
	college = false,
) => {
	const playersRaw = await idb.cache.players.indexGetAll("playersByTid", [
		college ? SCHOOL_TID_OFFSET : 0, // Active players have tid >= 0 (the pros' range stops short of the schools')
		Infinity,
	]);

	const players: {
		allLeagueTeam?: number;
		pid: number;
		ratings: {
			pos: string;
		};
		stats: unknown[];
		tid: number;
	}[] = [];
	const rows: PlayerStats[] = [];
	for (const p of playersRaw) {
		// (A school's regular season and postseason run at their own times,
		// beside the other schools', so a school player's row of this kind
		// this season counts wherever it is in his list - the league's
		// numbers take in every school's.)
		const ps = college
			? p.stats.findLast((row) => statsRowIsCurrent(row, p.tid, playoffs))
			: p.stats.at(-1);

		// Ignore players with no stats row, such as players signed/traded who haven't played a game yet, since we don't call addStatsRow when joining the roster now
		if (!ps || !statsRowIsCurrent(ps, p.tid, playoffs)) {
			continue;
		}

		const stats = processPlayerStats(ps, PLAYER_STATS, "totals");
		for (const key in stats) {
			const value = stats[key];
			if (value !== null && typeof value === "object") {
				stats[key] = helpers.deepCopy(value);
			}
		}
		players.push({
			pid: p.pid,
			ratings: { pos: last(p.ratings).pos },
			stats,
			tid: p.tid,
		});
		rows.push(ps);
	}

	return { players, playersRaw, rows };
};
