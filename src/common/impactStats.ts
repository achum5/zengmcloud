// The stats worked out from who was on the floor together (RAPM, EPM, DARKO:
// worker/util/impactStats.basketball.ts). Pros only: a college season's games
// are too many to go through after every night.
export const SAVED_IMPACT_STATS = [
	"orapm",
	"drapm",
	"oepm",
	"depm",
	"odarko",
	"ddarko",
] as const;

const IMPACT_STATS: ReadonlySet<string> = new Set([
	...SAVED_IMPACT_STATS,
	"rapm",
	"epm",
	"darko",
]);

export const isImpactStat = (stat: string) => IMPACT_STATS.has(stat);

// A table's columns, less these when none of its rows has them: a college
// table, or seasons from before they were kept.
export const withoutMissingImpactStats = <Stat extends string>(
	stats: readonly Stat[],
	rows: readonly (Record<string, any> | undefined)[],
): Stat[] =>
	stats.filter(
		(stat) =>
			!isImpactStat(stat) ||
			rows.length === 0 ||
			rows.some((row) => row?.[stat] !== undefined),
	);
