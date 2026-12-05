import { schoolInfoCacheOf, sidOfTid } from "../../../common/college.ts";
import type { CollegeConf, School } from "../../../common/collegeTypes.ts";
import { idb } from "../../db/index.ts";
import { g, helpers } from "../../util/index.ts";
import { league } from "../index.ts";

// BBGM's Manage Teams and Manage Confs pages for the college level: a
// school's name, colors, logo, conference and size, and the conferences
// themselves. A school's conference changes now; the season it's playing
// keeps the conference it started in (its schoolSeasons row), so a move
// counts from the next season, as realignment's do.

export type SchoolEdit = {
	tid: number;
	region: string;
	name: string;
	abbrev: string;
	imgURL?: string;
	imgURLSmall?: string;
	colors: [string, string, string];
	pop: number | string;
	stadiumCapacity: number | string;
	prestige?: number | string;
	// Its conference (Manage Confs, or Manage Teams' Conference column).
	cid?: number;
	did?: number;
};

const TIERS = new Set([1, 2, 3, 4]);

const toNumber = (value: number | string) =>
	typeof value === "number" ? value : helpers.localeParseFloat(value);

export const updateSchools = async (
	edits: SchoolEdit[],
	confs: CollegeConf[] = g.get("collegeConfs") ?? [],
) => {
	const activeCids = new Set(
		confs.filter((conf) => !conf.retired).map((conf) => conf.cid),
	);
	for (const edit of edits) {
		const s = await idb.cache.schools.get(sidOfTid(edit.tid));
		if (!s) {
			throw new Error(`No school with tid ${edit.tid}`);
		}
		const next: School = {
			...s,
			region: edit.region,
			name: edit.name,
			abbrev: edit.abbrev,
			colors: edit.colors,
		};
		for (const key of ["imgURL", "imgURLSmall"] as const) {
			const value = edit[key]?.trim();
			if (value) {
				next[key] = value;
			} else {
				delete next[key];
			}
		}
		const pop = toNumber(edit.pop);
		if (Number.isFinite(pop) && pop > 0) {
			next.pop = pop;
		}
		const capacity = Math.round(toNumber(edit.stadiumCapacity));
		if (Number.isFinite(capacity) && capacity > 0) {
			next.stadiumCapacity = capacity;
		}
		if (edit.prestige !== undefined) {
			const prestige = toNumber(edit.prestige);
			if (Number.isFinite(prestige)) {
				next.prestige = helpers.bound(Math.round(prestige), 1, 100);
			}
		}
		const cid = edit.cid ?? edit.did;
		if (cid !== undefined) {
			if (!activeCids.has(cid)) {
				throw new Error(`No conference with id ${cid}`);
			}
			next.cid = cid;
		}
		if (JSON.stringify(next) !== JSON.stringify(s)) {
			await idb.cache.schools.put(next);
		}
	}
	await league.setGameAttributes({
		schoolInfoCache: schoolInfoCacheOf(await idb.cache.schools.getAll()),
	});
};

// The conferences as Manage Confs leaves them, in its order. A conference
// it no longer lists is kept as retired, for the seasons it was played; one
// it added gets a cid never used before.
export const planConfs = (
	current: CollegeConf[],
	edited: (Omit<CollegeConf, "tier"> & { tier: number })[],
) => {
	const byCid = new Map(current.map((conf) => [conf.cid, conf]));
	let nextCid = Math.max(-1, ...current.map((conf) => conf.cid)) + 1;
	// cid in the editor -> cid saved.
	const cidMap = new Map<number, number>();
	const confs: CollegeConf[] = [];
	for (const conf of edited) {
		const name = conf.name.trim();
		if (name === "") {
			throw new Error("Every conference needs a name.");
		}
		if (!TIERS.has(conf.tier)) {
			throw new Error(`Invalid tier for ${name}.`);
		}
		const old = byCid.get(conf.cid);
		const isNew = !old || old.retired || cidMap.has(conf.cid);
		const cid = isNew ? nextCid++ : conf.cid;
		cidMap.set(conf.cid, cid);
		const next: CollegeConf = {
			cid,
			name,
			abbrev: conf.abbrev?.trim() || name,
			tier: conf.tier as CollegeConf["tier"],
		};
		const imgURL = conf.imgURL?.trim();
		if (imgURL) {
			next.imgURL = imgURL;
		}
		confs.push(next);
	}
	if (confs.length === 0) {
		throw new Error("There must be at least one conference.");
	}
	const kept = new Set(confs.map((conf) => conf.cid));
	for (const conf of current) {
		if (!kept.has(conf.cid)) {
			confs.push({ ...conf, retired: true });
		}
	}
	return { confs, cidMap };
};

export const updateCollegeConfs = async ({
	confs: edited,
	schools,
}: {
	confs: (Omit<CollegeConf, "tier"> & { tier: number })[];
	schools: SchoolEdit[];
}) => {
	const { confs, cidMap } = planConfs(g.get("collegeConfs") ?? [], edited);
	const edits = schools.map((edit) => {
		const cid = edit.cid ?? edit.did;
		const saved = cid === undefined ? undefined : cidMap.get(cid);
		if (saved === undefined) {
			throw new Error(`${edit.region} ${edit.name} has no conference.`);
		}
		return { ...edit, cid: saved, did: undefined };
	});
	const all = await idb.cache.schools.getAll();
	const listed = new Set(edits.map((edit) => sidOfTid(edit.tid)));
	if (all.some((s) => !listed.has(s.sid))) {
		throw new Error("Inconsistent schools");
	}
	await league.setGameAttributes({ collegeConfs: confs });
	await updateSchools(edits, confs);
};
