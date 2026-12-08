import { schoolTid } from "../../common/college.ts";
import type { PlayerStats } from "../../common/types.ts";
import { newStatsRow } from "../../worker/core/player/newStatsRow.ts";
import { idb } from "../../worker/db/index.ts";

// Tests: a college stat line put in a player's own stats, as a row with his
// school's tid (collegeLevel/stats.ts). The player must already be saved
// (the cache or the database, wherever he is).
export const putCollegeLine = async ({
	pid,
	sid,
	season,
	values,
	playoffs = false,
}: {
	pid: number;
	sid: number;
	season: number;
	values: Record<string, number>;
	playoffs?: boolean;
}) => {
	const cached = await idb.cache.players.get(pid);
	const p = cached ?? (await idb.league.get("players", pid));
	if (!p) {
		throw new Error(`putCollegeLine: no player ${pid}`);
	}
	const row = newStatsRow(season, schoolTid(sid), playoffs) as PlayerStats;
	Object.assign(row, values);
	p.stats = [
		...p.stats.filter(
			(ps) =>
				!(
					ps.season === season &&
					ps.tid === row.tid &&
					ps.playoffs === playoffs
				),
		),
		row,
	].sort(
		(a, b) => a.season - b.season || Number(a.playoffs) - Number(b.playoffs),
	);
	if (!p.statsTids.includes(row.tid)) {
		p.statsTids.push(row.tid);
	}
	if (cached) {
		await idb.cache.players.put(p);
	} else {
		await idb.league.put("players", p);
	}
	return row;
};

// Tests: the advanced stats a line of box score totals is kept with
// (collegeLevel/advStats.ts writes the real ones), made up in proportion to
// its numbers - for BBGM's award formulas, which read them.
export const madeUpAdvanced = (values: Record<string, number>) => {
	const v = (key: string) => values[key] ?? 0;
	const ewa = 0.015 * (v("pts") + v("orb") + v("drb") + v("ast"));
	return {
		ows: 0.02 * (v("pts") + v("ast")),
		dws: 0.02 * (v("drb") + 2 * v("blk") + 2 * v("stl")),
		ewa,
		vorp: ewa / 2,
	};
};
