import { schoolLogo } from "../../../common/collegeLogo.ts";
import { orderBy } from "../../../common/utils.ts";
import { getMetaAttribute } from "../../db/metaAttributes.ts";
import { league } from "../index.ts";
import { collegeBoardAction } from "./actions.ts";
import { applySchoolInfoTo } from "./schoolInfo.ts";
import { makeSchools } from "./setup.ts";
import { enableCollegeLevelNow } from "./season.ts";

// A new college league (New League's college page): the schools to pick
// from, as the league will make them (School Info's names if Global Settings
// has it), and the league made: a pro league with its college level on from
// the start, and the school the user picked his to coach.

export const newLeagueSchools = async () => {
	const { confs, schools } = makeSchools();
	const info = await getMetaAttribute("realSchoolInfo");
	if (info) {
		applySchoolInfoTo(info, schools, confs);
	}
	const confName = new Map(confs.map((conf) => [conf.cid, conf.name]));
	const prestigeRank = new Map(
		orderBy(schools, "prestige", "desc").map((s, i) => [s.sid, i + 1]),
	);
	return schools.map((s) => ({
		sid: s.sid,
		region: s.region,
		name: s.name,
		abbrev: s.abbrev,
		conf: confName.get(s.cid) ?? "",
		prestige: s.prestige,
		prestigeRank: prestigeRank.get(s.sid)!,
		imgURL: schoolLogo(s),
	}));
};

// Run once the new league is made and open (api createLeague): it starts in
// a preseason, so the schools and their rosters arrive at once. No sid: the
// user coaches no school (New League's College switch with no school).
export const startCollegeLeague = async (sid: number | undefined) => {
	await league.setGameAttributes({ collegeLevel: true });
	await enableCollegeLevelNow();
	if (sid === undefined) {
		return;
	}
	const result = await collegeBoardAction({ type: "coach", sid });
	if (result.error) {
		throw new Error(result.error);
	}
};
