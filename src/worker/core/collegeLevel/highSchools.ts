import { homeState, stateName } from "../../../common/college.ts";
import { PLAYER } from "../../../common/constants.ts";
import {
	D1_HOME_STATES,
	type HighSchool,
	type HighSchoolList,
	parseHighSchoolList,
} from "../../../common/highSchools.ts";
import type { Player, PlayerWithoutKey } from "../../../common/types.ts";
import { idb } from "../../db/index.ts";
import { getMetaAttribute, putMetaAttribute } from "../../db/metaAttributes.ts";
import { g } from "../../util/index.ts";
import { starsForRank } from "../college/util.ts";
import { collegeLevelPlayers } from "./players.ts";

// HIGH SCHOOLS (Alex 2026-12-07): every recruit comes out of a high school,
// picked the way real D1 players' are spread.
//
// - A US-born recruit's home state goes by where real D1 players are from
//   (common/highSchools.ts D1_HOME_STATES), not by population.
// - The best go to the national prep programs (Montverde, IMG...) far more:
//   31% of McDonald's All-Americans 2015-2026 did (the file's
//   mcdonalds.csv), so 5 stars 31%; 4 stars and below fewer (a guess
//   tapering to almost none).
// - The rest go to a high school in their home state, a big one more often
//   than a small one (by its boys in grades 9-12), and a school that turns
//   out top players (its "power") more often for the better recruits.
// - Born abroad: some at a US prep program (a guess), the rest from home
//   (no US high school: highSchool null).
//
// The real list comes from the file the league's School Info names
// (collegeHighSchools, a link: kept on the device once fetched); without
// one, made-up schools in each state.

const PREP_SHARE: Record<number, number> = {
	5: 0.31,
	4: 0.15,
	3: 0.05,
	2: 0.015,
	1: 0.005,
};
const POWER_BOOST: Record<number, number> = {
	5: 4,
	4: 2,
	3: 0.6,
	2: 0.15,
	1: 0,
};
const ABROAD_PREP_SHARE: Record<number, number> = {
	5: 0.35,
	4: 0.3,
	3: 0.2,
	2: 0.1,
	1: 0.05,
};

const pick = <T>(items: readonly T[], weight: (item: T) => number) => {
	let total = 0;
	for (const item of items) {
		total += Math.max(0, weight(item));
	}
	let r = Math.random() * total;
	for (const item of items) {
		r -= Math.max(0, weight(item));
		if (r <= 0) {
			return item;
		}
	}
	return items.at(-1)!;
};

const STATE_KEYS = Object.keys(D1_HOME_STATES);
const pickHomeState = () => pick(STATE_KEYS, (st) => D1_HOME_STATES[st]!);

// MADE-UP SCHOOLS, the same in every league: 30 to 60 a state and a few
// prep programs, named from generic words.
const mulberry32 = (seed: number) => () => {
	seed |= 0;
	seed = (seed + 0x6d2b79f5) | 0;
	let t = Math.imul(seed ^ (seed >>> 15), 1 | seed);
	t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
	return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
};
const hash = (text: string) => {
	let h = 2166136261;
	for (let i = 0; i < text.length; i++) {
		h = Math.imul(h ^ text.charCodeAt(i), 16777619);
	}
	return h >>> 0;
};

const NATURE = [
	"Cedar",
	"Oak",
	"Pine",
	"Maple",
	"Willow",
	"Elm",
	"Birch",
	"Hickory",
	"Walnut",
	"Aspen",
	"River",
	"Lake",
	"Brook",
	"Spring",
	"Meadow",
	"Prairie",
	"Valley",
	"Stone",
	"Iron",
	"Silver",
	"Eagle",
	"Falcon",
	"Hawk",
	"Fox",
	"Deer",
	"Clear",
	"Fair",
	"Green",
	"High",
	"Glen",
	"Summit",
	"Harbor",
	"Mill",
	"Shadow",
	"Sun",
];
const ENDS = [
	"view",
	"wood",
	"field",
	"dale",
	"crest",
	"ridge",
	"brook",
	"land",
	"mont",
	"haven",
	"ford",
	"vale",
	"gate",
	"side",
];
const SECOND = [
	"Ridge",
	"Creek",
	"Valley",
	"Hills",
	"Grove",
	"Park",
	"Point",
	"Springs",
	"Lake",
	"Heights",
	"Run",
	"Hollow",
];
const PEOPLE = [
	"Lincoln",
	"Washington",
	"Jefferson",
	"Franklin",
	"Roosevelt",
	"Kennedy",
	"Madison",
	"Monroe",
	"Jackson",
	"Grant",
	"Adams",
	"Wilson",
	"Douglass",
	"Carver",
	"Hamilton",
	"Truman",
	"Marshall",
	"Edison",
];
const SAINTS = [
	"Joseph",
	"Mary",
	"Francis",
	"Anthony",
	"Patrick",
	"Thomas",
	"John",
	"Michael",
	"Benedict",
	"Augustine",
	"Ignatius",
	"Vincent",
	"Raymond",
	"Dominic",
	"Pius",
	"Jude",
];
const DIRECTIONS = ["North", "South", "East", "West", "Central"];

const madeUpName = (rand: () => number) => {
	const of = <T>(list: readonly T[]) => list[Math.floor(rand() * list.length)]!;
	const r = rand();
	let base;
	if (r < 0.3) {
		base = `${of(NATURE)}${of(ENDS)}`;
	} else if (r < 0.55) {
		base = `${of(NATURE)} ${of(SECOND)}`;
	} else if (r < 0.68) {
		base = `${of(DIRECTIONS)} ${of(NATURE)}${of(ENDS)}`;
	} else if (r < 0.8) {
		base = of(PEOPLE);
	} else if (r < 0.9) {
		return `St. ${of(SAINTS)} ${of(["Catholic High School", "Academy", "Prep", "High School"])}`;
	} else {
		return `${of(NATURE)}${of(ENDS)} Christian Academy`;
	}
	return `${base} ${rand() < 0.88 ? "High School" : of(["Academy", "Prep"])}`;
};

let madeUpCache: HighSchoolList | undefined;
const madeUpList = (): HighSchoolList => {
	if (madeUpCache) {
		return madeUpCache;
	}
	const states: HighSchoolList["states"] = {};
	for (const st of STATE_KEYS) {
		const rand = mulberry32(hash(st));
		const n = 30 + Math.round(rand() * 30);
		const names = new Set<string>();
		const rows: [string, string, number, number][] = [];
		for (let i = 0; names.size < n && i < n * 5; i++) {
			const name = madeUpName(rand);
			if (!names.has(name)) {
				names.add(name);
				// Bigger and smaller schools, and one in eight a power.
				rows.push([
					name,
					"",
					Math.round(50 + 1500 * rand() ** 2),
					rand() < 0.125 ? Math.round(rand() * 30) / 10 : 0,
				]);
			}
		}
		states[st] = rows;
	}
	const rand = mulberry32(hash("preps"));
	const preps: HighSchoolList["preps"] = [];
	for (const st of [
		"FL",
		"FL",
		"VA",
		"CA",
		"IN",
		"KS",
		"MO",
		"AZ",
		"NH",
		"UT",
	]) {
		preps.push([
			`${of2(rand, NATURE)}${of2(rand, ENDS)} ${of2(rand, ["Academy", "Prep", "Prep Academy"])}`,
			"",
			st,
			Math.round((1 + rand() * 12) * 10) / 10,
		]);
	}
	madeUpCache = { version: 1, preps, states };
	return madeUpCache;
};
const of2 = <T>(rand: () => number, list: readonly T[]) =>
	list[Math.floor(rand() * list.length)]!;

// THE REAL LIST, if the league's School Info named one: fetched once a
// device, then kept (meta attribute highSchoolList).
let realCache: { url: string; list: HighSchoolList } | undefined;
const realList = async (): Promise<HighSchoolList | undefined> => {
	const url = g.get("collegeHighSchools");
	if (!url) {
		return undefined;
	}
	if (realCache?.url === url) {
		return realCache.list;
	}
	// (Kept on the device: a device that can't keep it fetches it again.)
	const kept = await getMetaAttribute("highSchoolList").catch(() => undefined);
	if (kept?.url === url) {
		const list = parseHighSchoolList(kept.list);
		if (list) {
			realCache = { url, list };
			return list;
		}
	}
	try {
		const response = await fetch(url);
		if (!response.ok) {
			throw new Error(`${response.status} ${response.statusText}`);
		}
		const list = parseHighSchoolList(await response.json());
		if (!list) {
			throw new Error("not a high school list");
		}
		realCache = { url, list };
		await putMetaAttribute("highSchoolList", { url, list }).catch(
			(error: unknown) => console.error(error),
		);
		return list;
	} catch (error) {
		// Made-up ones, till it can be fetched.
		console.error(`High schools ${url}:`, error);
		return undefined;
	}
};

// A picker for this league's list: picks (and sets) a recruit's high school
// and, born in the US, his home state.
export const highSchoolPicker = async () => {
	const real = await realList();
	const list = real ?? madeUpList();
	const madeUp = real === undefined;
	const school = (
		row: readonly [string, string, ...unknown[]],
		state: string,
	): HighSchool => ({
		name: row[0],
		...(row[1] ? { town: row[1] } : {}),
		state,
		...(madeUp ? { madeUp: true as const } : {}),
	});
	const prep = () => {
		const row = pick(list.preps, (row) => row[3]);
		return school(row, row[2]);
	};

	// keepHome: his home state stays (a player already being recruited or
	// at school, whose home counted for where he went).
	return (p: PlayerWithoutKey, stars: number, keepHome = false) => {
		if (p.real) {
			return;
		}
		const s = Math.max(1, Math.min(5, Math.round(stars)));
		const bornHere = homeState(p.born.loc) !== undefined;
		if (!bornHere) {
			p.highSchool = Math.random() < ABROAD_PREP_SHARE[s]! ? prep() : null;
			return;
		}
		const home = keepHome ? homeState(p.born.loc)! : pickHomeState();
		const name = stateName(home);
		if (name && !keepHome) {
			p.born.loc = `${name}, USA`;
		}
		const rows = list.states[home];
		if (Math.random() < PREP_SHARE[s]! || !rows || rows.length === 0) {
			p.highSchool = prep();
			return;
		}
		const boost = POWER_BOOST[s]!;
		const row = pick(rows, (row) => row[2] * (1 + boost * (row[3] ?? 0)));
		p.highSchool = school(row, home);
	};
};

// A class, best first: each his high school, by his rank's stars (or all
// `stars`).
export const giveHighSchools = async (
	players: PlayerWithoutKey[],
	stars?: number,
) => {
	const give = await highSchoolPicker();
	for (const [i, p] of players.entries()) {
		give(p, stars ?? starsForRank(i + 1, players.length));
	}
};

// Everyone at a school or headed to one without a high school yet (leagues
// from before 2026-12-07), and with `again`, those given a made-up one (a
// real list has arrived): theirs. How many.
export const backfillHighSchools = async ({ again = false } = {}) => {
	const give = await highSchoolPicker();
	const committed = (
		await idb.cache.players.indexGetAll("playersByTid", PLAYER.UNDRAFTED)
	).filter((p) => p.school && p.school.exit === undefined);
	let count = 0;
	for (const p of [...(await collegeLevelPlayers()), ...committed]) {
		if (
			p.real ||
			(p.highSchool !== undefined && !(again && p.highSchool?.madeUp))
		) {
			continue;
		}
		const stars = p.recruit?.stars ?? p.school?.stars ?? p.collegeStars ?? 2;
		give(p, stars, true);
		await idb.cache.players.put(p as Player);
		count += 1;
	}
	return count;
};
