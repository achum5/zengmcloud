import type { ConfTiebreak } from "../../../common/college.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import { collegeEfficiency } from "./efficiency.ts";
import { getSchoolSeasons } from "./read.ts";

// What a conference's ties are broken with (common/college.ts
// orderConference), so the standings, a school's place on its roster and
// dashboard, and the conference tournament's seeds all agree: the season's
// regular season head-to-head, and the efficiency margin (this season's as
// it stands, a past one's as saved when it ended).
export const confTiebreak = async (season: number): Promise<ConfTiebreak> => {
	const regular = (await idb.merged.headToHeads.get(season))?.regularSeason;
	const ratings = new Map<number, number>();
	if (season === g.get("season")) {
		for (const [tid, r] of (await collegeEfficiency(season)).ratings) {
			ratings.set(tid, r.o - r.d);
		}
	} else {
		for (const ss of await getSchoolSeasons(season)) {
			if (ss.eff) {
				ratings.set(ss.tid, ss.eff.o - ss.eff.d);
			}
		}
	}
	return {
		h2h: (a, b) => {
			const r = regular?.[Math.min(a, b)]?.[Math.max(a, b)];
			if (!r) {
				return;
			}
			// (Overtime wins and losses count, if the pros keep them apart.)
			const won = r.won + r.otw;
			const lost = r.lost + r.otl;
			return a < b ? [won, lost] : [lost, won];
		},
		rating: (tid) => ratings.get(tid),
	};
};
