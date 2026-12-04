import type { TeamSeason } from "../../common/types.ts";

// THE LOOK A TEAM WORE IN A PAST SEASON, as its season rows keep it
// (realLooks: what Apply Team Info had it wear that season, or the look it
// ended a season in before its next one came - see newPhasePreseason): that
// season's own, or else the next later season's that has one, since a look
// is worn until it changes. Undefined: nothing kept from then on, so today's.
// (`rows`: the team's season rows, any order.)
export const realLooksThen = (
	rows: readonly Pick<TeamSeason, "season" | "realLooks">[],
	season: number,
): TeamSeason["realLooks"] => {
	let best: Pick<TeamSeason, "season" | "realLooks"> | undefined;
	for (const row of rows) {
		if (
			row.realLooks &&
			row.season >= season &&
			(!best || row.season < best.season)
		) {
			best = row;
		}
	}
	return best?.realLooks;
};
