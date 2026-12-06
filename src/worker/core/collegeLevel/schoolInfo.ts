import { schoolInfoCacheOf } from "../../../common/college.ts";
import { BUILT_IN_ABBREVS } from "../../../common/collegeLogo.ts";
import { COLLEGE_CONFERENCES } from "../../../common/collegeSchools.ts";
import type { CollegeConf, School } from "../../../common/collegeTypes.ts";
import type { RealSchoolInfo } from "../../../common/types.ts";
import { idb } from "../../db/index.ts";
import { getMetaAttribute } from "../../db/metaAttributes.ts";
import { g } from "../../util/index.ts";
import { league } from "../index.ts";
import { rivalriesFromFile } from "./rivalries.ts";

// SCHOOL INFO, Team Info for the college level (Alex 12-04: made-up names
// built in, real ones only from a file). Global Settings keeps the file;
// it reaches a league when the college level arrives (setup.ts) and when
// League Settings' Apply School Info is pressed, like Team Info's button.
// Schools and conferences are keyed by their BUILT-IN abbreviation, which
// stays theirs by sid/cid whatever the file renames them to. Only what the
// file lists is written. Its rivalries (pairs of built-in abbreviations,
// with a name, a usual weekend and a neutral floor if it has them) replace
// the built-in ones.

const SCHOOL_FIELDS = [
	"region",
	"name",
	"abbrev",
	"colors",
	"imgURL",
	"imgURLSmall",
] as const;

const BUILT_IN_CONF_ABBREVS = COLLEGE_CONFERENCES.map((conf) => conf.abbrev);

const schoolEntry = (info: RealSchoolInfo, sid: number) => {
	const key = BUILT_IN_ABBREVS[sid];
	return key === undefined ? undefined : info.schools?.[key];
};

const confEntry = (info: RealSchoolInfo, cid: number) => {
	const key = BUILT_IN_CONF_ABBREVS[cid];
	return key === undefined ? undefined : info.conferences?.[key];
};

// In place: the schools and conferences the file lists. How many of each
// changed.
export const applySchoolInfoTo = (
	info: RealSchoolInfo,
	schools: School[],
	confs: CollegeConf[],
) => {
	const changedSchools: School[] = [];
	for (const s of schools) {
		const entry = schoolEntry(info, s.sid);
		if (!entry) {
			continue;
		}
		let changed = false;
		for (const key of SCHOOL_FIELDS) {
			const value = entry[key];
			if (
				value !== undefined &&
				JSON.stringify(value) !== JSON.stringify(s[key])
			) {
				(s as any)[key] = value;
				changed = true;
			}
		}
		if (changed) {
			changedSchools.push(s);
		}
	}
	let changedConfs = 0;
	for (const conf of confs) {
		const entry = confEntry(info, conf.cid);
		if (!entry) {
			continue;
		}
		let changed = false;
		for (const key of ["name", "abbrev"] as const) {
			const value = entry[key];
			if (value !== undefined && value !== conf[key]) {
				conf[key] = value;
				changed = true;
			}
		}
		if (changed) {
			changedConfs += 1;
		}
	}
	return { changedSchools, changedConfs };
};

// How many of this league's schools and conferences the file lists.
export const schoolInfoListed = async () => {
	if (!g.get("collegeLevel")) {
		return 0;
	}
	const info = await getMetaAttribute("realSchoolInfo");
	if (!info) {
		return 0;
	}
	const schools = await idb.cache.schools.getAll();
	const confs = g.get("collegeConfs") ?? [];
	return (
		schools.filter((s) => schoolEntry(info, s.sid)).length +
		confs.filter((c) => confEntry(info, c.cid)).length +
		(info.rivalries?.length ?? 0)
	);
};

// Puts the file on this league's schools and conferences now.
export const applySchoolInfo = async (info?: RealSchoolInfo) => {
	info ??= await getMetaAttribute("realSchoolInfo");
	if (!info) {
		return { schools: 0, conferences: 0, rivalries: 0 };
	}
	const schools = await idb.cache.schools.getAll();
	const confs = (g.get("collegeConfs") ?? []).map((conf) => ({ ...conf }));
	const { changedSchools, changedConfs } = applySchoolInfoTo(
		info,
		schools,
		confs,
	);
	for (const s of changedSchools) {
		await idb.cache.schools.put(s);
	}
	// Its rivalries, if it lists any, from next season's schedule on.
	let rivalries = 0;
	if (info.rivalries && info.rivalries.length > 0) {
		const list = rivalriesFromFile(info.rivalries);
		rivalries = list.length;
		await league.setGameAttributes({ collegeRivalries: list });
	}
	if (changedSchools.length > 0 || changedConfs > 0) {
		await league.setGameAttributes({
			collegeConfs: confs,
			schoolInfoCache: schoolInfoCacheOf(schools),
		});
	}
	return {
		schools: changedSchools.length,
		conferences: changedConfs,
		rivalries,
	};
};
