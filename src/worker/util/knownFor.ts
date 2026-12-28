import { atLevel, type StatsLevel } from "../../common/college.ts";
import { bySport } from "../../common/sportFunctions.ts";
import type { Player } from "../../common/types.ts";

// THE TEAM A PLAYER IS KNOWN FOR: the one he did the most for, in the best
// season he had for it. What he is drawn in wherever no season is asked for
// and he is on no team any more (his card and page, the Hall of Fame, the
// Pantheon...) - never just the last team he passed through.

type StatsRow = Player["stats"][number];

// What a season was worth: the Hall of Fame's measure (madeHof).
export const rowValue = (row: StatsRow): number =>
	bySport({
		baseball: row.war ?? 0,
		basketball: ((row.ows ?? 0) + (row.dws ?? 0) + (row.ewa ?? 0)) / 2,
		football: row.av ?? 0,
		hockey: (row.ops ?? 0) + (row.dps ?? 0) + (row.gps ?? 0),
	});

// Of a career's seasons, one line each.
export const knownForLine = <
	T extends { season: number; tid: number; value: number },
>(
	lines: readonly T[],
): T | undefined => {
	const teams = new Map<number, number>();
	for (const { tid, value } of lines) {
		teams.set(tid, (teams.get(tid) ?? 0) + value);
	}
	let best: T | undefined;
	for (const line of lines) {
		const more = best ? teams.get(line.tid)! - teams.get(best.tid)! : 1;
		if (!best || more > 0 || (more === 0 && line.value > best.value)) {
			best = line;
		}
	}
	return best;
};

// Undefined: he never played a game. (Traded during a season: it goes with
// the team he ended it on, as everywhere a face is asked for by season.)
export const knownFor = (
	pRaw: Pick<Player, "stats">,
	level: StatsLevel = "pro",
): { season: number; tid: number } | undefined => {
	const rows = atLevel(pRaw, level).stats.filter(
		(row) => row.tid >= 0 && (row.gp || row.min),
	);
	const regular = rows.filter((row) => !row.playoffs);
	const lines = new Map<
		number,
		{ season: number; tid: number; value: number }
	>();
	for (const row of regular.length > 0 ? regular : rows) {
		const line = lines.get(row.season);
		if (line) {
			line.tid = row.tid;
			line.value += rowValue(row);
		} else {
			lines.set(row.season, {
				season: row.season,
				tid: row.tid,
				value: rowValue(row),
			});
		}
	}
	const best = knownForLine([...lines.values()]);
	return best && { season: best.season, tid: best.tid };
};
