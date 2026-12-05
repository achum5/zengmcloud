import { schoolTid, sidOfTid } from "../../common/college.ts";
import { COLLEGE_BOX_STATS } from "../../common/collegeTypes.ts";
import { PLAYER_STATS_TABLES } from "../../common/constants.ts";
import type {
	PlayerAttr,
	PlayerRatingAttr,
	PlayerStatType,
} from "../../common/types.ts";
import { maxBy } from "../../common/utils.ts";
import { decodeStatsRow } from "../../common/collegeBox.ts";
import { player } from "../core/index.ts";
import { getSchools } from "../core/collegeLevel/read.ts";
import { idb } from "../db/index.ts";
import { processPlayerStats } from "../util/processPlayerStats.ts";
import { getCollegePlayers } from "./collegePlayers.ts";
import { seasonStatRows } from "./collegeStats.ts";

// The college level on Advanced Player Search (season type "College"): a
// season's college players (or their college lines summed over a range of
// seasons, with their best college ratings), shaped as the pro search's
// players so the same filters and columns apply. Box score stats only (no
// college play-by-play); NIL where a pro has his contract.

const nilContract = (nil: number | undefined) => ({
	// Millions, as a contract's amount.
	amount: nil ? nil / 1000 : 0,
	exp: undefined as number | undefined,
});

export const collegeSearchPlayers = async ({
	seasonStart,
	seasonEnd,
	totals,
	statType,
	tid,
	attrs,
	ratings,
	stats,
}: {
	seasonStart: number;
	seasonEnd: number;
	// Summed over the range, one row a player.
	totals: boolean;
	statType: PlayerStatType;
	// A school, or all of them.
	tid: number | undefined;
	attrs: PlayerAttr[];
	ratings: PlayerRatingAttr[];
	stats: string[];
}) => {
	const allAttrs = [...attrs, "ageAtDeath"] as PlayerAttr[];

	if (!totals) {
		const out = [];
		for (let season = seasonStart; season <= seasonEnd; season++) {
			const players = await getCollegePlayers(
				season,
				tid,
				allAttrs,
				ratings,
				stats,
				statType,
			);
			for (const p of players) {
				out.push({
					...p,
					contract: nilContract(p.nil),
					stats: {
						...p.stats,
						season,
						seasonStart: undefined,
						seasonEnd: undefined,
					},
				});
			}
		}
		return out;
	}

	// Every college line in the range (at the school, if one is picked),
	// summed by player.
	const sid = tid === undefined ? undefined : sidOfTid(tid);
	const byPid = new Map<
		number,
		{
			totals: Record<string, number>;
			seasons: number[];
			lastSid: number;
		}
	>();
	for (let season = seasonStart; season <= seasonEnd; season++) {
		for (const row of await seasonStatRows(season, sid)) {
			if (row.gp === 0) {
				continue;
			}
			const entry = byPid.getOrInsertComputed(row.pid, () => ({
				totals: { gp: 0, ba: 0 },
				seasons: [],
				lastSid: row.sid,
			}));
			entry.seasons.push(season);
			entry.lastSid = row.sid;
			const line = decodeStatsRow(row);
			entry.totals.gp! += line.gp;
			for (const key of COLLEGE_BOX_STATS) {
				entry.totals[key] = (entry.totals[key] ?? 0) + line[key];
			}
		}
	}
	const playersRaw = await idb.merged.players.getAll({
		pids: [...byPid.keys()],
	});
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
			...allAttrs,
		],
		ratings: ["ovr", "pot", "skills", "pos", "season", ...ratings],
		stats: [],
		seasonRange: [seasonStart, seasonEnd],
		showNoStats: true,
		showRookies: true,
		fuzz: true,
	});
	const schools = await getSchools();
	const statsTable = PLAYER_STATS_TABLES.regular!.stats.filter((stat) =>
		stats.includes(stat),
	);

	const out = [];
	for (const p of formatted) {
		const entry = byPid.get(p.pid as number)!;
		// His best college season's ratings, as the pro search takes his peak.
		const collegeRatings = (p.ratings as any[]).filter((row) =>
			entry.seasons.includes(row.season),
		);
		const best =
			maxBy(collegeRatings, (row) => row.ovr) ??
			maxBy(p.ratings as any[], (row) => row.ovr);
		const abbrev = schools.get(entry.lastSid)?.abbrev ?? "";
		out.push({
			...p,
			abbrev,
			contract: nilContract(undefined),
			nil: undefined,
			ratings: best,
			stats: {
				...processPlayerStats(entry.totals as any, statsTable, statType),
				gp: entry.totals.gp,
				abbrev,
				tid: schoolTid(entry.lastSid),
				jerseyNumber: undefined,
				seasonStart: entry.seasons[0],
				seasonEnd: entry.seasons.at(-1),
			},
		});
	}
	return out;
};
