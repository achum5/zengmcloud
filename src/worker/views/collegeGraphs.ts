import { schoolTid } from "../../common/college.ts";
import { decodeStatsRow } from "../../common/collegeBox.ts";
import {
	COLLEGE_BOX_STATS,
	type CollegeStatsRow,
} from "../../common/collegeTypes.ts";
import { PLAYER_STATS_TABLES, RATINGS } from "../../common/constants.ts";
import type { PlayerStatType } from "../../common/types.ts";
import { player } from "../core/index.ts";
import { idb } from "../db/index.ts";
import { g } from "../util/index.ts";
import { processPlayerStats } from "../util/processPlayerStats.ts";
import { getCollegePlayers } from "./collegePlayers.ts";
import { collegePlayerStats, seasonStatRows } from "./collegeStats.ts";

// The college level on Player Graphs: an axis set to "College" plots a
// season's college players (or college careers) as the pro axes plot a
// season's pros, so a college stat can stand against a pro one for the same
// players. Box score stats (per game, per 36, totals), ratings and age.

export const COLLEGE_GRAPH_STAT_TYPES = [
	"bio",
	"ratings",
	"perGame",
	"per36",
	"totals",
];

const RATING_KEYS = ["ovr", "pot", ...RATINGS] as const;

// The pros' per game table, but blocks against (no college play-by-play).
const graphStats = () =>
	PLAYER_STATS_TABLES.regular!.stats.filter((stat) => stat !== "ba");

export const collegeGraphStats = (statType: string) => {
	if (statType === "ratings") {
		return [...RATING_KEYS];
	}
	if (statType === "bio") {
		return ["age"];
	}
	return graphStats();
};

type GraphRow = {
	pid: number;
	name: string;
	tid: number;
	draft: { round: number };
	age: number;
	ratings: Record<string, unknown> | undefined;
	stats: Record<string, unknown>;
};

const firstCollegeSeason = () =>
	Math.max(g.get("startingSeason"), g.get("collegeDraftFrom") ?? -Infinity);

// Every college stat line, a season at a time, summed by player.
const careerTotals = async () => {
	const byPid = new Map<
		number,
		{ totals: Record<string, number>; rows: CollegeStatsRow[] }
	>();
	for (let season = firstCollegeSeason(); season <= g.get("season"); season++) {
		for (const row of await seasonStatRows(season)) {
			if (row.gp === 0) {
				continue;
			}
			const entry = byPid.getOrInsertComputed(row.pid, () => ({
				totals: { gp: 0, ba: 0 },
				rows: [],
			}));
			entry.rows.push(row);
			const line = decodeStatsRow(row);
			entry.totals.gp! += line.gp;
			for (const key of COLLEGE_BOX_STATS) {
				entry.totals[key] = (entry.totals[key] ?? 0) + line[key];
			}
		}
	}
	return byPid;
};

const careerRows = async (
	statType: string,
	type: PlayerStatType,
): Promise<GraphRow[]> => {
	const byPid = await careerTotals();
	const players = await idb.merged.players.getAll({ pids: [...byPid.keys()] });
	const stats = PLAYER_STATS_TABLES.regular!.stats;

	const out: GraphRow[] = [];
	for (const p of players) {
		const entry = byPid.get(p.pid);
		if (!entry) {
			continue;
		}
		const lastRow = entry.rows.at(-1)!;
		let ratings: Record<string, unknown> | undefined;
		if (statType === "ratings") {
			// His best college season, as a pro career graph takes his best.
			const seasons = new Set(entry.rows.map((row) => row.season));
			let best: (typeof p.ratings)[number] | undefined;
			for (const row of p.ratings) {
				if (seasons.has(row.season) && (!best || row.ovr > best.ovr)) {
					best = row;
				}
			}
			if (best) {
				ratings = {};
				for (const key of RATING_KEYS) {
					ratings[key] = player.fuzzRating((best as any)[key], best.fuzz);
				}
			}
		}
		out.push({
			pid: p.pid,
			name: `${p.firstName} ${p.lastName}`,
			tid: schoolTid(lastRow.sid),
			draft: p.draft,
			age: g.get("season") - p.born.year,
			ratings,
			stats: {
				...processPlayerStats(entry.totals as any, stats, type),
				gp: entry.totals.gp,
			},
		});
	}
	return out;
};

export const collegeGraphPlayers = async (
	statType: string,
	season: number | "career",
): Promise<GraphRow[]> => {
	const type: PlayerStatType =
		statType === "per36" || statType === "totals" ? statType : "perGame";

	if (season === "career") {
		return careerRows(statType, type);
	}

	if (statType === "ratings") {
		const players = await getCollegePlayers(
			season,
			undefined,
			["name"],
			RATING_KEYS,
			["gp"],
		);
		return (players as any[]).map((p) => ({
			pid: p.pid,
			name: p.name,
			tid: p.stats.tid,
			draft: p.draft,
			age: p.age,
			ratings: { ...p.ratings },
			stats: { gp: p.stats.gp },
		}));
	}

	const { players } = await collegePlayerStats({
		season,
		statType: type,
		tid: undefined,
	});
	return players.map((p) => ({
		pid: p.pid,
		name: `${p.firstName} ${p.lastName}`,
		tid: p.stats.tid,
		draft: { round: 0 },
		age: p.age,
		ratings: undefined,
		stats: { ...p.stats },
	}));
};
