import { collegeClassLabel } from "../../common/college.ts";
import { decodeStatsRow } from "../../common/collegeBox.ts";
import type { CollegeConf } from "../../common/collegeTypes.ts";
import { PLAYER } from "../../common/constants.ts";
import type { Player } from "../../common/types.ts";
import { g } from "../util/index.ts";
import {
	getPlayerCollegeStats,
	getSchools,
	getSchoolSeasons,
} from "../core/collegeLevel/read.ts";

// What every college page needs: the schools, their conferences, and each
// school's latest Top 25 rank in the season shown.
export const schoolPageData = async (season: number) => {
	const schools = await getSchools();
	const confs = new Map<number, CollegeConf>(
		(g.get("collegeConfs") ?? []).map((conf) => [conf.cid, conf]),
	);
	const ranks = new Map<number, number>();
	const polls = g.get("schoolPolls");
	if (polls?.season === season && polls.weeks.length > 0) {
		for (const [i, sid] of polls.weeks.at(-1)!.sids.entries()) {
			ranks.set(sid, i + 1);
		}
	} else {
		for (const ss of await getSchoolSeasons(season)) {
			if (ss.rank !== undefined) {
				ranks.set(ss.sid, ss.rank);
			}
		}
	}
	return { schools, confs, ranks };
};

// A player's college career for his page: each season's stat line, and the
// school he's at now if he's still in college. Undefined if he never played
// at the college level.
export const playerCollege = async (p: Player) => {
	if (!p.school) {
		return undefined;
	}
	const schools = await getSchools();
	const rows = await getPlayerCollegeStats(p.pid);
	const school = schools.get(p.school.sid);
	return {
		current:
			p.tid === PLAYER.COLLEGE && school
				? {
						sid: school.sid,
						abbrev: school.abbrev,
						region: school.region,
						name: school.name,
						classLabel: collegeClassLabel(
							{ collegeYear0: p.school.year0 },
							g.get("season"),
						),
					}
				: undefined,
		seasons: rows.map((row) => {
			const s = schools.get(row.sid);
			return {
				...decodeStatsRow(row),
				abbrev: s?.abbrev ?? "",
				region: s?.region ?? "",
				classLabel: collegeClassLabel(
					{ collegeYear0: p.school!.year0 },
					row.season,
				),
			};
		}),
	};
};
