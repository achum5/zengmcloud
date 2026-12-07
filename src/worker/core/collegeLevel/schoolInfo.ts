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
import { backfillHighSchools } from "./highSchools.ts";
import { renameSeasonTournaments } from "./postseason.ts";
import type { CollegeTourneyNames } from "../../../common/collegeTourneyNames.ts";
import { parseCollegeNetworks } from "../../../common/collegeNetworks.ts";
import { collegeBrandsOf } from "../../../common/collegeBrands.ts";
import {
	applyCollegeNetworks,
	lookPictureIds,
	prunePictures,
	putRealLooks,
} from "../../util/courtPictures.ts";

// SCHOOL INFO, Team Info for the college level (Alex 12-04: made-up names
// built in, real ones only from a file). Global Settings keeps the file;
// it reaches a league when the college level arrives (setup.ts) and when
// League Settings' Apply Team Info is pressed (with the pro teams' part).
// Schools and conferences are keyed by their BUILT-IN abbreviation, which
// stays theirs by sid/cid whatever the file renames them to. Only what the
// file lists is written. Its rivalries (pairs of built-in abbreviations,
// with a name, a usual weekend and a neutral floor if it has them) replace
// the built-in ones. A school's conf moves it (now, as Manage Teams does:
// the season being played keeps the conference it started in); a
// conference keyed by anything but a built-in abbreviation is added.

const SCHOOL_FIELDS = [
	"region",
	"name",
	"abbrev",
	"colors",
	"imgURL",
	"imgURLSmall",
	"state",
	"location",
	"stadiumCapacity",
	"arena",
] as const;

const CONF_FIELDS = [
	"name",
	"abbrev",
	"tier",
	"imgURL",
	"tourney",
	"tourneySite",
	"tourneySites",
] as const;

const BUILT_IN_CONF_ABBREVS = COLLEGE_CONFERENCES.map((conf) => conf.key);

const schoolEntry = (info: RealSchoolInfo, sid: number) => {
	const key = BUILT_IN_ABBREVS[sid];
	return key === undefined ? undefined : info.schools?.[key];
};

const confEntry = (info: RealSchoolInfo, cid: number) => {
	const key = BUILT_IN_CONF_ABBREVS[cid];
	return key === undefined ? undefined : info.conferences?.[key];
};

// The conferences the file adds (keys that aren't built-in ones), each
// with a name and a tier.
const addedConfKeys = (info: RealSchoolInfo) =>
	Object.entries(info.conferences ?? {})
		.filter(
			([key, entry]) =>
				!BUILT_IN_CONF_ABBREVS.includes(key) &&
				entry.name !== undefined &&
				entry.tier !== undefined,
		)
		.map(([key]) => key);

// In place: the schools and conferences the file lists (conferences it adds
// pushed onto confs). How many of each changed.
export const applySchoolInfoTo = (
	info: RealSchoolInfo,
	schools: School[],
	confs: CollegeConf[],
) => {
	let changedConfs = 0;
	for (const key of addedConfKeys(info)) {
		if (!confs.some((conf) => conf.key === key && !conf.retired)) {
			const entry = info.conferences![key]!;
			confs.push({
				cid: Math.max(-1, ...confs.map((conf) => conf.cid)) + 1,
				name: entry.name!,
				abbrev: entry.abbrev ?? entry.name!,
				tier: entry.tier!,
				key,
			});
			changedConfs += 1;
		}
	}
	for (const conf of confs) {
		const entry =
			conf.key !== undefined
				? conf.retired
					? undefined
					: info.conferences?.[conf.key]
				: confEntry(info, conf.cid);
		if (!entry) {
			continue;
		}
		let changed = false;
		for (const key of CONF_FIELDS) {
			const value = entry[key];
			if (
				value !== undefined &&
				JSON.stringify(value) !== JSON.stringify(conf[key])
			) {
				(conf as any)[key] = value;
				changed = true;
			}
		}
		if (changed) {
			changedConfs += 1;
		}
	}
	const cidOfKey = (key: string) => {
		const added = confs.find((conf) => conf.key === key && !conf.retired);
		if (added) {
			return added.cid;
		}
		const cid = BUILT_IN_CONF_ABBREVS.indexOf(key);
		return cid >= 0 && confs.some((conf) => conf.cid === cid && !conf.retired)
			? cid
			: undefined;
	};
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
		const cid = entry.conf === undefined ? undefined : cidOfKey(entry.conf);
		if (cid !== undefined && cid !== s.cid) {
			s.cid = cid;
			changed = true;
		}
		if (changed) {
			changedSchools.push(s);
		}
	}
	return { changedSchools, changedConfs };
};

// The uniforms and floors the file lists put on its schools (in place, a
// part not listed left as it is), as Apply Team Info does a pro team's: a
// link stays a link, a picture written in is kept in the league. The
// schools that changed, and the pictures they wore before (for the caller
// to let go once they are saved, see prunePictures).
export const putSchoolLooks = async (
	info: RealSchoolInfo,
	schools: School[],
) => {
	const changed: School[] = [];
	const letGo: string[] = [];
	for (const s of schools) {
		const entry = schoolEntry(info, s.sid);
		if (!entry || (!entry.jerseySkins && !entry.court)) {
			continue;
		}
		const before = JSON.stringify([s.jerseySkins, s.court]);
		const ids = lookPictureIds(s);
		await putRealLooks(s, {
			...(entry.jerseySkins ? { jerseySkins: entry.jerseySkins } : {}),
			...(entry.court ? { court: entry.court } : {}),
		});
		if (JSON.stringify([s.jerseySkins, s.court]) !== before) {
			changed.push(s);
			letGo.push(...ids);
		}
	}
	return { changed, letGo };
};

// What the file calls the tournaments' rounds and regions, the events and
// challenges (common/collegeTourneyNames.ts): undefined, the game's own.
export const collegeTourneyNamesOf = (
	info: RealSchoolInfo,
): CollegeTourneyNames | undefined => {
	const { national, second, ...rest } = info.tourneyNames ?? {};
	return Object.keys(rest).length > 0
		? (rest as CollegeTourneyNames)
		: undefined;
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
		confs.filter((c) => c.key === undefined && confEntry(info, c.cid)).length +
		addedConfKeys(info).length +
		(info.rivalries?.length ?? 0) +
		(info.tourneyNames ? 1 : 0) +
		(info.brands ? 1 : 0) +
		(info.highSchools ? 1 : 0) +
		(info.networks?.length ?? 0)
	);
};

// The file's TV networks for college games (common/collegeNetworks.ts), if
// it lists any, put on this league: how many. `again`: even if they are the
// list last put on. A list that doesn't check out throws.
export const putCollegeNetworks = async (
	info: RealSchoolInfo,
	{ again = false }: { again?: boolean } = {},
) => {
	if (!info.networks) {
		return 0;
	}
	const networks = parseCollegeNetworks(info.networks);
	if (typeof networks === "string") {
		throw new Error(`School Info networks: ${networks}`);
	}
	await applyCollegeNetworks(networks, league.setGameAttributes, { again });
	return networks.length;
};

// Puts the file on this league's schools and conferences now.
export const applySchoolInfo = async (info?: RealSchoolInfo) => {
	info ??= await getMetaAttribute("realSchoolInfo");
	if (!info) {
		return {
			schools: 0,
			conferences: 0,
			rivalries: 0,
			networks: 0,
			highSchools: 0,
		};
	}
	const schools = await idb.cache.schools.getAll();
	const confs = (g.get("collegeConfs") ?? []).map((conf) => ({ ...conf }));
	const { changedSchools, changedConfs } = applySchoolInfoTo(
		info,
		schools,
		confs,
	);
	const looks = await putSchoolLooks(info, schools);
	for (const s of looks.changed) {
		if (!changedSchools.includes(s)) {
			changedSchools.push(s);
		}
	}
	for (const s of changedSchools) {
		await idb.cache.schools.put(s);
	}
	if (looks.letGo.length > 0) {
		await prunePictures(looks.letGo);
	}
	// Its rivalries, if it lists any, from next season's schedule on.
	let rivalries = 0;
	if (info.rivalries && info.rivalries.length > 0) {
		const list = rivalriesFromFile(info.rivalries);
		rivalries = list.length;
		await league.setGameAttributes({ collegeRivalries: list });
	}
	const { national, second } = info.tourneyNames ?? {};
	if (info.tourneyNames) {
		await league.setGameAttributes({
			...(national ? { collegeTourneyName: national } : {}),
			...(second ? { collegeSecondTourneyName: second } : {}),
			collegeTourneyNames: collegeTourneyNamesOf(info),
		});
	}
	// The real names and logos of the pages, poll and national awards.
	if (info.brands) {
		await league.setGameAttributes({
			collegeBrands: collegeBrandsOf(info.brands),
		});
	}
	// The real high schools: everyone at a school or headed to one gets a
	// real one in place of a made-up one (or none yet).
	let highSchools = 0;
	if (info.highSchools) {
		await league.setGameAttributes({ collegeHighSchools: info.highSchools });
		highSchools = await backfillHighSchools({ again: true });
	}
	if (changedSchools.length > 0 || changedConfs > 0) {
		await league.setGameAttributes({
			collegeConfs: confs,
			schoolInfoCache: schoolInfoCacheOf(schools),
		});
	}
	// This season's tournaments and events go by the names now too (past
	// seasons keep theirs).
	await renameSeasonTournaments(g.get("season"));
	// Its TV networks' score bugs, for college games.
	const networks = await putCollegeNetworks(info, { again: true });
	return {
		schools: changedSchools.length,
		conferences: changedConfs,
		rivalries,
		networks,
		highSchools,
	};
};
