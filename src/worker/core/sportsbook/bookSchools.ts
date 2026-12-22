import { sidOfTid } from "../../../common/college.ts";
import { schoolLogo } from "../../../common/collegeLogo.ts";
import { idb } from "../../db/index.ts";
import type { SportsbookTeamInfo } from "./getLines.ts";

// Who these schools are, for a page of the book (they aren't in the UI's
// teamInfoCache).
export const bookSchools = async (
	tids: readonly number[],
): Promise<SportsbookTeamInfo> => {
	const out: SportsbookTeamInfo = {};
	for (const tid of tids) {
		const school = await idb.cache.schools.get(sidOfTid(tid));
		if (school) {
			out[tid] = {
				abbrev: school.abbrev,
				region: school.region,
				name: school.name,
				imgURL: schoolLogo(school),
				colors: school.colors,
			};
		}
	}
	return out;
};
