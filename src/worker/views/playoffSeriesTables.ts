// A PLAYOFF SERIES' PLAYERS, ONE TEAM, IN EVERY TABLE PLAYER STATS HAS: per
// game, per 36, totals, shot locations and feats, advanced, game highs - the
// same columns, from the series' own stats rows (see playoffSeriesStats.ts),
// formatted the same way Player Stats formats one series.

import { getPlayerStatsTableStats } from "../../common/constants.ts";
import { dropdownKeys } from "../../common/dropdownKeys.ts";
import type { Player, PlayerInjury, SuperCol } from "../../common/types.ts";
import { player } from "../core/index.ts";
import { idb } from "../db/index.ts";
import { getPlayerStatsTable } from "./playerStats.ts";
import { seriesKey, seriesStatsRows } from "./playoffSeriesStats.ts";

export type SeriesTablePlayer = {
	pid: number;
	firstName: string;
	lastName: string;
	injury: PlayerInjury;
	watch: number | undefined;
	pos: string;
	skills: string[];
	stats: any;
};

export type SeriesTable = {
	stats: string[];
	superCols: SuperCol[] | undefined;
	players: SeriesTablePlayer[];
};

export const seriesPlayerTables = async ({
	tid,
	oppTid,
	round,
	gids,
	seasonNum,
}: {
	tid: number;
	oppTid: number;
	round: number;
	gids: number[] | undefined;
	seasonNum: number;
}): Promise<Record<string, SeriesTable> | undefined> => {
	const rows = await seriesStatsRows({
		tid,
		series: { key: seriesKey(round), round, oppTid, gids },
		seasonNum,
	});
	if (rows.size === 0) {
		return undefined;
	}
	const playersRaw = (await idb.merged.players.getAll({
		pids: [...rows.keys()],
	})) as Player[];

	const tables: Record<string, SeriesTable> = {};
	for (const statType of dropdownKeys.statTypesAdv) {
		const { playerStatType, statsTable } = getPlayerStatsTable(statType);
		const stats = getPlayerStatsTableStats(statsTable.stats);
		const formatOptions = {
			attrs: ["pid", "firstName", "lastName", "injury", "watch"],
			ratings: ["pos", "skills"],
			stats: ["abbrev", "tid", "jerseyNumber", "season", ...stats],
			season: seasonNum,
			tid,
			statType: playerStatType,
			seasonType: "playoffs",
			mergeStats: "totOnly",
		} as const;
		const abbrevs = await player.loadAbbrevs(formatOptions);
		const format = player.createFormatter(formatOptions, abbrevs);
		const players: SeriesTablePlayer[] = [];
		for (const pRaw of playersRaw) {
			const row = rows.get(pRaw.pid);
			if (!row) {
				continue;
			}
			// (The series is the only stats row he has here.)
			const p = format({ ...pRaw, stats: [row] });
			if (!p || !((p.stats.gp ?? 0) > 0)) {
				continue;
			}
			players.push({
				pid: p.pid,
				firstName: p.firstName,
				lastName: p.lastName,
				injury: p.injury,
				watch: p.watch,
				pos: p.ratings.pos,
				skills: p.ratings.skills,
				stats: p.stats,
			});
		}
		tables[statType] = {
			stats,
			superCols: statsTable.superCols
				? structuredClone(statsTable.superCols)
				: undefined,
			players,
		};
	}
	return tables;
};
