import { isSchoolTid } from "../../../common/college.ts";
import type { Player, PlayerStats } from "../../../common/types.ts";
import { last } from "../../../common/utils.ts";
import { idb } from "../../db/index.ts";
import {
	ADV_TEAM_STATS,
	computeAdvStats,
} from "../../util/advStats.basketball.ts";
import { PLAYER_STATS } from "../../util/advStatsCommon.ts";
import { processPlayerStats } from "../../util/processPlayerStats.ts";
import { player, team } from "../index.ts";
import { withCollegeRules } from "./sim.ts";

// College players' advanced stats (PER, EWA, ratings, win shares, BPM...)
// on their college lines, by the pro math (util/advStats.basketball.ts):
// their schools' team stats rows as the teams, every school's as the
// league, under the college game's rules (40 minutes). Regular season and
// postseason lines each against their own rows, as a pro's playoffs.
//
// players must be everyone who played college ball this season (PER is
// scaled to the whole league's minutes); only those in writeTo (all if not
// given) have their rows written: after each college night the players who
// played (their rows are being saved anyway), everyone when the season
// ends.
export const collegeAdvStats = async (
	season: number,
	players: Player[],
	writeTo?: Set<number>,
) => {
	if (players.length === 0) {
		return;
	}
	const rows = await idb.merged.teamStats.getAll({ collegeSeason: season });
	for (const playoffs of [false, true]) {
		const teams = rows
			.filter((row) => row.playoffs === playoffs && row.gp > 0)
			.map((row) => ({
				tid: row.tid,
				stats: team.processStats(row, ADV_TEAM_STATS, playoffs, "totals"),
			}));
		if (teams.length === 0) {
			continue;
		}
		const tids = new Set(teams.map((t) => t.tid));

		const list: {
			pid: number;
			ratings: { pos: string };
			stats: Record<string, unknown>;
			tid: number;
		}[] = [];
		const targets: PlayerStats[] = [];
		for (const p of players) {
			const ps = p.stats.findLast(
				(row) =>
					row.season === season &&
					row.playoffs === playoffs &&
					isSchoolTid(row.tid),
			);
			if (!ps || !tids.has(ps.tid) || !((ps.gp ?? 0) > 0)) {
				continue;
			}
			list.push({
				pid: p.pid,
				ratings: { pos: last(p.ratings).pos },
				stats: processPlayerStats(ps, PLAYER_STATS, "totals"),
				tid: ps.tid,
			});
			targets.push(ps);
		}
		if (list.length === 0) {
			continue;
		}

		const updated = withCollegeRules(() =>
			computeAdvStats(list, teams as never),
		);
		if (!updated) {
			continue;
		}
		for (const [i, ps] of targets.entries()) {
			if (writeTo && !writeTo.has(list[i]!.pid)) {
				continue;
			}
			const record: Record<string, unknown> = ps;
			for (const [key, values] of Object.entries(updated)) {
				const value = values[i];
				if (typeof value === "number" && !Number.isNaN(value)) {
					record[key] = value;
				}
			}
		}
	}
};

// Everyone's, for the season just played (when it ends).
export const collegeAdvStatsSeason = async (season: number) => {
	const players = await idb.merged.players.getAll({ collegeSeason: season });
	await collegeAdvStats(season, players);
	for (const p of players) {
		await idb.cache.players.put(p);
	}
};

// Each school's average age and team rating kept on its season row when the
// season ends, as newPhasePlayoffs does for a pro team's.
export const keepSchoolSeasonEnd = async (season: number) => {
	const rows = await idb.merged.teamSeasons.getAll({ collegeSeason: season });
	const players = await idb.merged.players.getAll({ collegeSeason: season });
	for (const ts of rows) {
		const roster = players.filter((p) =>
			p.stats.some((row) => row.season === season && row.tid === ts.tid),
		);
		const formatted = await player.formatAll(roster, {
			attrs: ["age", "injury", "value"],
			fuzz: true,
			stats: ["gp", "min"],
			ratings: ["ovr", "pos", "ovrs"],
			season,
			tid: ts.tid,
			coarsenRatings: false,
			level: "college",
		});
		ts.avgAge = team.avgAge(formatted);
		ts.ovrEnd = team.ovr(formatted);
		await idb.cache.teamSeasons.put(ts);
	}
};
