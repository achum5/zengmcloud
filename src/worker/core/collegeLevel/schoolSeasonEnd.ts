import { idb } from "../../db/index.ts";
import { player, team } from "../index.ts";

// Each school's average age and team rating kept on its season row when the
// season ends, as newPhasePlayoffs does for a pro team's.
export const keepSchoolSeasonEnd = async (season: number) => {
	const rows = await idb.merged.teamSeasons.getAll({ collegeSeason: season });
	const players = await idb.merged.players.getAll({ collegeSeason: season });
	// Each school's players that season (anyone with a line for it).
	const rosters = new Map<number, typeof players>();
	for (const p of players) {
		const tids = new Set<number>();
		for (const row of p.stats) {
			if (row.season === season) {
				tids.add(row.tid);
			}
		}
		for (const tid of tids) {
			rosters.getOrInsert(tid, []).push(p);
		}
	}
	for (const ts of rows) {
		const roster = rosters.get(ts.tid) ?? [];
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
