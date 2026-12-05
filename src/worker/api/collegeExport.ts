import { csvFormatRows } from "d3-dsv";
import { collegeClassLabel } from "../../common/college.ts";
import { decodeBoxTeam } from "../../common/collegeBox.ts";
import { COLLEGE_POSTSEASON_KINDS } from "../../common/collegeTypes.ts";
import { PLAYER_STATS_TABLES, RATINGS } from "../../common/constants.ts";
import { getCols } from "../../common/getCols.ts";
import type { Player } from "../../common/types.ts";
import { getSchools } from "../core/collegeLevel/read.ts";
import { idb } from "../db/index.ts";
import { g } from "../util/index.ts";
import { processPlayerStats } from "../util/processPlayerStats.ts";
import {
	firstCollegeSeason,
	seasonStatRows,
	totalsOf,
} from "../views/collegeStats.ts";

// Export Stats on the college side (export_stats/college): the pros' CSVs
// with college lines. Season averages from each season's stat lines (with
// that season's ratings row), individual games from the box scores kept
// (League Settings: College Box Scores). College lines have no blocks
// against or +/-, so those columns are left out.

const collegeSeasons = (season: number | "all") => {
	if (season !== "all") {
		return [season];
	}
	const out = [];
	for (let s = firstCollegeSeason(); s <= g.get("season"); s++) {
		out.push(s);
	}
	return out;
};

// His ratings row for a season: that season's, or the latest before it.
const ratingsFor = (p: Player, season: number) =>
	p.ratings.findLast((row) => row.season <= season) ?? p.ratings[0]!;

export const exportCollegeAveragesCsv = async (season: number | "all") => {
	const stats = (PLAYER_STATS_TABLES.regular?.stats ?? []).filter(
		(stat) => stat !== "ba",
	);
	const columns = [
		"pid",
		"Name",
		"Pos",
		"Class",
		"Age",
		"School",
		"Season",
		...getCols(stats.map((stat) => `stat:${stat}`)).map((col) => col.title),
		"Ovr",
		"Pot",
		...getCols(RATINGS.map((rating) => `rating:${rating}`)).map(
			(col) => col.title,
		),
	];

	const schools = await getSchools();
	const rows: (string | number)[][] = [];
	for (const s of collegeSeasons(season)) {
		const statRows = (await seasonStatRows(s)).filter((row) => row.gp > 0);
		const players = new Map(
			(
				await idb.merged.players.getAll({
					pids: statRows.map((row) => row.pid),
				})
			).map((p) => [p.pid, p]),
		);
		for (const row of statRows) {
			const p = players.get(row.pid);
			if (!p) {
				continue;
			}
			const { totals } = totalsOf(row);
			const processed = processPlayerStats(totals as any, stats, "perGame");
			const r = ratingsFor(p, s);
			rows.push([
				p.pid,
				`${p.firstName} ${p.lastName}`,
				r.pos,
				p.school ? collegeClassLabel({ collegeYear0: p.school.year0 }, s) : "",
				s - p.born.year,
				schools.get(row.sid)?.abbrev ?? "",
				s,
				...stats.map((stat) => processed[stat] ?? 0),
				r.ovr,
				r.pot,
				...RATINGS.map((rating) => (r as any)[rating]),
			]);
		}
	}
	return csvFormatRows([columns, ...rows.map((row) => row.map(String))]);
};

export const exportCollegeGamesCsv = async (season: number | "all") => {
	const columns = [
		"gid",
		"pid",
		"Name",
		"Pos",
		"School",
		"Opp",
		"Score",
		"WL",
		"Season",
		"Postseason",
		"Min",
		"FGM",
		"FGA",
		"FG%",
		"3PM",
		"3PA",
		"3P%",
		"FTM",
		"FTA",
		"FT%",
		"ORB",
		"DRB",
		"TRB",
		"AST",
		"TO",
		"STL",
		"BLK",
		"PF",
		"PTS",
	];
	const pct = (made: number, att: number) =>
		att > 0 ? Math.round((1000 * made) / att) / 10 : 0;

	await idb.cache.flush();
	const schools = await getSchools();
	const rows: (string | number | boolean)[][] = [];
	for (const s of collegeSeasons(season)) {
		const games = await idb.league.getAllFromIndex(
			"collegeGames",
			"season",
			s,
		);
		for (const game of games) {
			const teams = game.teams.map(decodeBoxTeam);
			for (const i of [0, 1] as const) {
				const t = teams[i]!;
				const t2 = teams[i === 0 ? 1 : 0]!;
				const wl = t.sid === game.won.sid ? "W" : "L";
				for (const p of t.players ?? []) {
					if (p.min <= 0) {
						continue;
					}
					rows.push([
						game.gid,
						p.pid,
						p.name,
						p.pos,
						schools.get(t.sid)?.abbrev ?? "",
						schools.get(t2.sid)?.abbrev ?? "",
						`${game.teams[i].pts}-${game.teams[i === 0 ? 1 : 0].pts}`,
						wl,
						s,
						COLLEGE_POSTSEASON_KINDS.has(game.kind),
						p.min,
						p.fg,
						p.fga,
						pct(p.fg, p.fga),
						p.tp,
						p.tpa,
						pct(p.tp, p.tpa),
						p.ft,
						p.fta,
						pct(p.ft, p.fta),
						p.orb,
						p.drb,
						p.orb + p.drb,
						p.ast,
						p.tov,
						p.stl,
						p.blk,
						p.pf,
						p.pts,
					]);
				}
			}
		}
	}
	return csvFormatRows([columns, ...rows.map((row) => row.map(String))]);
};
