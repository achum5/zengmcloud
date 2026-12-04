import { COLLEGE_CONFERENCES } from "../../../common/collegeSchools.ts";
import { COLLEGE_SEASONS, schoolInfoCacheOf } from "../../../common/college.ts";
import { PLAYER } from "../../../common/constants.ts";
import type { CollegeConf, School } from "../../../common/collegeTypes.ts";
import type { PlayerWithoutKey } from "../../../common/types.ts";
import { realGauss } from "../../../common/random.ts";
import { last } from "../../../common/utils.ts";
import { idb } from "../../db/index.ts";
import { g, helpers } from "../../util/index.ts";
import { league, player } from "../index.ts";
import limitRating from "../player/limitRating.ts";
import { declareChance, proReadiness } from "../college/offseason.ts";
import { collegeStarsForPercentile } from "../college/util.ts";
import type { Player } from "../../../common/types.ts";

// Setting up a pro league's college level: the schools in their conferences
// and five classes of players on every roster.

export const ROSTER_SIZE = 14;

// High school seniors a year: about four per school, more than there are
// scholarships, so the bottom of a class goes unsigned.
export const classSizeFor = (numSchools: number) => numSchools * 4;

export const makeSchools = () => {
	const confs: CollegeConf[] = [];
	const schools: School[] = [];
	for (const [cid, conf] of COLLEGE_CONFERENCES.entries()) {
		confs.push({ cid, name: conf.name, abbrev: conf.abbrev, tier: conf.tier });
		for (const s of conf.schools) {
			schools.push({
				sid: schools.length,
				cid,
				region: s.region,
				name: s.name,
				abbrev: s.abbrev,
				colors: s.colors,
				state: s.state,
				prestige: s.prestige,
				facilities: Math.round(
					helpers.bound(s.prestige + realGauss(0, 8), 5, 99),
				),
				pop: Math.round((0.3 + s.prestige / 25) * 100) / 100,
				stadiumCapacity: Math.round(2500 + s.prestige * 180),
			});
		}
	}
	return { confs, schools };
};

const RATING_SKIP = new Set(["hgt", "ovr", "pot", "season", "fuzz", "pos"]);

const lowerRatings = (p: PlayerWithoutKey, by: number) => {
	const ratings = last(p.ratings) as unknown as Record<string, unknown>;
	for (const [key, value] of Object.entries(ratings)) {
		if (typeof value === "number" && !RATING_SKIP.has(key)) {
			ratings[key] = limitRating(value - by);
		}
	}
};

// A player who enrolled `classIndex` seasons ago (0 = freshman).
const genPlayer = async (classIndex: number, scoutingLevel: number) => {
	const season = g.get("season");
	const name = await player.name();
	const p = player.generate(
		PLAYER.COLLEGE,
		18,
		season - classIndex + COLLEGE_SEASONS - 1,
		true,
		scoutingLevel,
		name,
	);
	p.college = "";
	await player.develop(p, 0);
	return p;
};

// Players generated the normal way are all pro prospects: a pro draft class
// is about 70 deep, a high school class twenty times that. Beyond the top of
// the class, ratings drop off down to walk-on level at the bottom.
export const calibrateClass = async (players: PlayerWithoutKey[]) => {
	for (const p of players) {
		p.value = player.value(p, { ovrMean: 47, ovrStd: 10 });
	}
	const sorted = [...players].sort((a, b) => b.value - a.value);
	const top = 40;
	const n = sorted.length;
	for (const [i, p] of sorted.entries()) {
		if (i < top) {
			continue;
		}
		lowerRatings(p, 20 * ((i - top) / Math.max(1, n - top)) ** 0.4);
		await player.develop(p, 0);
		p.value = player.value(p, { ovrMean: 47, ovrStd: 10 });
	}
};

const pickWeighted = <T>(items: T[], weight: (item: T) => number) => {
	let total = 0;
	const weights = items.map((item) => {
		const w = Math.max(0, weight(item));
		total += w;
		return w;
	});
	let r = Math.random() * total;
	for (let i = 0; i < items.length; i++) {
		r -= weights[i]!;
		if (r <= 0) {
			return items[i]!;
		}
	}
	return items.at(-1)!;
};

// Spreads a ranked class over the schools with open spots, the best players
// landing at the biggest programs more often than not.
export const placeClass = (
	ranked: PlayerWithoutKey[],
	schools: Pick<School, "sid" | "prestige">[],
	openSpots: Map<number, number>,
	year0: number,
) => {
	const placed: PlayerWithoutKey[] = [];
	for (const [rank, p] of ranked.entries()) {
		const open = schools.filter((s) => (openSpots.get(s.sid) ?? 0) > 0);
		if (open.length === 0) {
			break;
		}
		const s = pickWeighted(open, (s2) => Math.exp(s2.prestige / 15));
		openSpots.set(s.sid, openSpots.get(s.sid)! - 1);
		p.tid = PLAYER.COLLEGE;
		p.school = {
			sid: s.sid,
			year0,
			stars: collegeStarsForPercentile(rank / ranked.length),
		};
		placed.push(p);
	}
	return placed;
};

// Five classes on every roster, as if the league had always been running:
// older classes have already lost their pro prospects to the draft.
export const genRosters = async (schools: School[]) => {
	const season = g.get("season");
	const classSize = classSizeFor(schools.length);
	const perClass = [3, 3, 3, 3, 2];
	const players: PlayerWithoutKey[] = [];
	for (let classIndex = 0; classIndex < COLLEGE_SEASONS; classIndex++) {
		const pool: PlayerWithoutKey[] = [];
		const poolSize = Math.round(
			Math.min(classSize, perClass[classIndex]! * schools.length * 1.25),
		);
		for (let i = 0; i < poolSize; i++) {
			pool.push(await genPlayer(classIndex, 0));
		}
		await calibrateClass(pool);
		for (const p of pool) {
			await player.develop(p, classIndex, true);
			p.value = player.value(p, { ovrMean: 47, ovrStd: 10 });
		}
		const stayed = pool.filter(
			(p) =>
				classIndex === 0 ||
				Math.random() >=
					Math.min(
						0.98,
						declareChance(proReadiness(p as Player), classIndex) * classIndex,
					),
		);
		stayed.sort((a, b) => b.value - a.value);
		const openSpots = new Map(
			schools.map((s) => [s.sid, perClass[classIndex]!]),
		);
		players.push(
			...placeClass(stayed, schools, openSpots, season - classIndex),
		);
	}
	return players;
};

// Turns the college level on in this league: the schools and their rosters.
// Run at a preseason (newPhasePreseason), so the college season starts with
// the next pro regular season. Does nothing if the schools are already there.
export const enableCollegeLevel = async () => {
	if ((await idb.cache.schools.getAll()).length > 0) {
		return;
	}
	const { confs, schools } = makeSchools();
	await league.setGameAttributes({
		collegeConfs: confs,
		schoolInfoCache: schoolInfoCacheOf(schools),
	});
	for (const s of schools) {
		await idb.cache.schools.put(s);
	}
	const players = await genRosters(schools);
	for (const p of players) {
		await player.updateValues(p as Player);
		await idb.cache.players.add(p);
	}
};
