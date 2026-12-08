import { sidOfTid } from "../../common/college.ts";
import { schoolLogo } from "../../common/collegeLogo.ts";
import type { Game } from "../../common/types.ts";
import { idb } from "../db/index.ts";

// Each school's branding that season (its season row's, its letter mark if
// it has no logo), for the score boxes and calendars: pages look pro teams
// up by tid.
export const schoolBrandings = async (season: number) => {
	const brandings = new Map<number, Game["teams"][number]["branding"]>();
	for (const ts of await idb.merged.teamSeasons.getAll({
		collegeSeason: season,
	})) {
		brandings.set(ts.tid, {
			region: ts.region,
			name: ts.name,
			abbrev: ts.abbrev,
			imgURL: schoolLogo({
				sid: sidOfTid(ts.tid),
				abbrev: ts.abbrev,
				imgURL: ts.imgURL,
			}),
			imgURLSmall: ts.imgURLSmall,
			colors: ts.colors,
		});
	}
	return brandings;
};
