import { schoolTid } from "../../common/college.ts";
import { schoolLogo } from "../../common/collegeLogo.ts";
import { DEFAULT_JERSEY } from "../../common/constants.ts";
import { orderBy } from "../../common/utils.ts";
import { getSchools, getSchoolSeasons } from "../core/collegeLevel/read.ts";
import { g } from "../util/index.ts";

// Manage Confs and Manage Teams for the college level (/college): the
// schools in the shape those pages take for teams, each conference its
// own one division (did = cid), which the pages leave out.

const schoolRows = async () => {
	const schools = await getSchools();
	return [...schools.values()].map((s) => ({
		tid: schoolTid(s.sid),
		region: s.region,
		name: s.name,
		abbrev: s.abbrev,
		// The built-in letter mark shows when the school has no logo of its
		// own; the field stays empty for it.
		imgURL: s.imgURL ?? "",
		imgURLSmall: s.imgURLSmall ?? "",
		logo: schoolLogo(s),
		colors: s.colors,
		jersey: DEFAULT_JERSEY,
		pop: s.pop,
		stadiumCapacity: s.stadiumCapacity,
		prestige: s.prestige,
		cid: s.cid,
		did: s.cid,
		disabled: false,
		homeCity: "",
	}));
};

const activeConfs = () =>
	(g.get("collegeConfs") ?? [])
		.filter((conf) => !conf.retired)
		.map((conf) => ({
			cid: conf.cid,
			name: conf.name,
			abbrev: conf.abbrev,
			imgURL: conf.imgURL,
			tier: conf.tier,
		}));

// The season under way keeps its conferences (manage.ts).
const confChangesNextSeason = async () =>
	(await getSchoolSeasons(g.get("season"))).length > 0;

export const collegeManageConfs = async () => {
	const confs = activeConfs();
	const all = g.get("collegeConfs") ?? [];
	return {
		college: true as const,
		confChangesNextSeason: await confChangesNextSeason(),
		// A conference added gets a cid no conference ever had.
		firstFreeCid: Math.max(-1, ...all.map((conf) => conf.cid)) + 1,
		initialConfs: confs,
		initialDivs: confs.map((conf) => ({
			did: conf.cid,
			cid: conf.cid,
			name: conf.name,
		})),
		initialTeams: orderBy(await schoolRows(), ["region", "name"]),
	};
};

export const collegeManageTeams = async () => {
	const confs = activeConfs();
	return {
		college: true as const,
		confChangesNextSeason: await confChangesNextSeason(),
		confs,
		divs: confs.map((conf) => ({
			did: conf.cid,
			cid: conf.cid,
			name: conf.name,
		})),
		teams: orderBy(await schoolRows(), ["region", "name"]),
	};
};
