import type {
	CollegeTourneyNames,
	NationalSites,
} from "./collegeTourneyNames.ts";
import type { GameSite } from "./types.ts";

// NEUTRAL FLOORS (see GameSite): where the college level's games that
// neither school hosts are played - the national tournament's rounds, a
// conference tournament's neutral rounds, the November events, the neutral
// regular-season games. Real ones work this way (researched 12-07, the
// NCAA's site lists, attendance books and championship manuals - project
// files college/neutral-sites/research):
// - The national tournament: an opening round in two arenas (Dayton,
//   Wichita in 2027), the first weekend in eight pro arenas - four play the
//   first two nights, four the next two, each with two groups of four (the
//   1/16/8/9 group, ...), the top seeds sent to the one nearest them - then
//   a region a city, and the semifinals and title game in a football dome
//   (70,000).
// - Conference tournaments mostly in one city every year (the power ones in
//   pro arenas); November events in pro arenas, college gyms and resort
//   ballrooms (Maui, Atlantis).
// The game names cities only - their buildings' names (and the real site
// lists by season) come from a School Info file (CollegeTourneyNames.sites,
// a conference's tourneySite, an event's site).

const site = (
	city: string,
	state: string,
	seats: number,
	latitude: number,
	longitude: number,
	kind: GameSite["kind"] = "arena",
): GameSite => ({ city, state, seats, latitude, longitude, kind });

// The cities that host the first weekend, in turn (real hosts 2022-28,
// their arenas' seats for basketball).
const FIRST_POOL: GameSite[] = [
	site("Pittsburgh", "PA", 19000, 40.44, -79.99),
	site("Omaha", "NE", 17500, 41.26, -95.93),
	site("Fort Worth", "TX", 14000, 32.75, -97.33),
	site("Spokane", "WA", 12200, 47.66, -117.42),
	site("Charlotte", "NC", 19000, 35.23, -80.84),
	site("Minneapolis", "MN", 19000, 44.98, -93.27),
	site("Louisville", "KY", 22000, 38.25, -85.76),
	site("Sacramento", "CA", 17600, 38.58, -121.49),
	site("Tulsa", "OK", 19000, 36.15, -95.99),
	site("Orlando", "FL", 18800, 28.54, -81.38),
	site("Columbus", "OH", 19500, 39.96, -83.0),
	site("Salt Lake City", "UT", 18300, 40.76, -111.89),
	site("Brooklyn", "NY", 17700, 40.68, -73.98),
	site("Des Moines", "IA", 16100, 41.59, -93.62),
	site("Birmingham", "AL", 17000, 33.52, -86.81),
	site("Seattle", "WA", 18100, 47.61, -122.33),
	site("Buffalo", "NY", 19000, 42.89, -78.88),
	site("Oklahoma City", "OK", 18200, 35.47, -97.52),
	site("Philadelphia", "PA", 20500, 39.95, -75.17),
	site("St. Louis", "MO", 19000, 38.63, -90.2),
	site("Greenville", "SC", 15000, 34.85, -82.4),
	site("Portland", "OR", 19400, 45.52, -122.68),
	site("San Diego", "CA", 12400, 32.72, -117.16),
	site("Tampa", "FL", 19500, 27.95, -82.46),
	site("Providence", "RI", 12400, 41.82, -71.41),
	site("Raleigh", "NC", 19700, 35.78, -78.64),
	site("Cleveland", "OH", 19400, 41.5, -81.69),
	site("Denver", "CO", 19500, 39.74, -104.99),
	site("Indianapolis", "IN", 17300, 39.77, -86.16),
	site("Albany", "NY", 15200, 42.65, -73.75),
	site("Greensboro", "NC", 22000, 36.07, -79.79),
	site("Jacksonville", "FL", 14000, 30.33, -81.66),
];

// Each region's city, in turn (East, West, South, Midwest - the game's
// own regions' order, common/collegePlayoffSeries.ts REGION_NAMES).
const REGIONAL_POOL: GameSite[][] = [
	[
		site("New York", "NY", 19800, 40.75, -73.99),
		site("Boston", "MA", 19600, 42.37, -71.06),
		site("Washington", "DC", 20300, 38.9, -77.02),
		site("Newark", "NJ", 17600, 40.73, -74.17),
		site("Philadelphia", "PA", 20500, 39.95, -75.17),
		site("Raleigh", "NC", 19700, 35.78, -78.64),
		site("Brooklyn", "NY", 17700, 40.68, -73.98),
	],
	[
		site("Los Angeles", "CA", 19000, 34.04, -118.27),
		site("San Francisco", "CA", 18100, 37.77, -122.39),
		site("Las Vegas", "NV", 17500, 36.1, -115.18),
		site("San Jose", "CA", 17500, 37.33, -121.9),
		site("Denver", "CO", 19500, 39.74, -104.99),
		site("Anaheim", "CA", 17200, 33.81, -117.88),
		site("Phoenix", "AZ", 17100, 33.45, -112.07),
	],
	[
		site("San Antonio", "TX", 18400, 29.43, -98.44),
		site("Dallas", "TX", 19200, 32.79, -96.81),
		site("Houston", "TX", 18100, 29.75, -95.36),
		site("Atlanta", "GA", 17000, 33.76, -84.4),
		site("Memphis", "TN", 17800, 35.14, -90.05),
		site("Louisville", "KY", 22000, 38.25, -85.76),
		site("New Orleans", "LA", 16900, 29.95, -90.08),
	],
	[
		site("Kansas City", "MO", 18900, 39.1, -94.58),
		site("Detroit", "MI", 20300, 42.34, -83.06),
		site("Chicago", "IL", 20900, 41.88, -87.67),
		site("Indianapolis", "IN", 17300, 39.77, -86.16),
		site("Omaha", "NE", 17500, 41.26, -95.93),
		site("St. Louis", "MO", 19000, 38.63, -90.2),
		site("Minneapolis", "MN", 19000, 44.98, -93.27),
	],
];

// The semifinals' and title game's: a football dome, seated for basketball.
const FINAL_POOL: GameSite[] = [
	site("Indianapolis", "IN", 70000, 39.76, -86.16, "dome"),
	site("Detroit", "MI", 70000, 42.34, -83.05, "dome"),
	site("Las Vegas", "NV", 70000, 36.09, -115.18, "dome"),
	site("Arlington", "TX", 75000, 32.75, -97.09, "dome"),
	site("Atlanta", "GA", 72000, 33.76, -84.4, "dome"),
	site("Houston", "TX", 72000, 29.68, -95.41, "dome"),
	site("San Antonio", "TX", 68000, 29.42, -98.48, "dome"),
	site("Glendale", "AZ", 72000, 33.53, -112.26, "dome"),
	site("New Orleans", "LA", 72000, 29.95, -90.08, "dome"),
	site("Minneapolis", "MN", 72000, 44.97, -93.26, "dome"),
];

const OPENING_POOL: GameSite[] = [
	site("Dayton", "OH", 13400, 39.74, -84.18),
	site("Wichita", "KS", 15000, 37.68, -97.33),
];

// The second tournament's semifinals and final: an old college fieldhouse
// in Indianapolis (2025-26).
const SECOND_SITE = site("Indianapolis", "IN", 9100, 39.84, -86.17, "gym");
// 2027: the final alone (the semifinals on campus), hosted by Detroit Mercy
// in Final Four week.
const SECOND_SITE_2027 = site("Detroit", "MI", 8295, 42.41, -83.14, "gym");

// The real seasons' (announced): their cities, by season.
const BUILT_IN_SEASONS: Record<number, Required<NationalSites>> = {
	// (2026: the First Four in Dayton only.)
	2026: {
		opening: [OPENING_POOL[0]!],
		first: [16, 20, 17, 21, 23, 18, 22, 19].map((i) =>
			i === 18 ? { ...FIRST_POOL[i]!, building: "philadelphia" } : FIRST_POOL[i]!,
		),
		regional: [
			{ ...REGIONAL_POOL[0]![2]!, building: "washington" },
			REGIONAL_POOL[1]![3]!,
			REGIONAL_POOL[2]![2]!,
			REGIONAL_POOL[3]![2]!,
		],
		final: FINAL_POOL[0]!,
		second: SECOND_SITE,
	},
	2027: {
		opening: [OPENING_POOL[0]!, OPENING_POOL[1]!],
		first: [0, 1, 2, 3, 4, 5, 6, 7].map((i) => FIRST_POOL[i]!),
		regional: [
			REGIONAL_POOL[0]![0]!,
			REGIONAL_POOL[1]![0]!,
			REGIONAL_POOL[2]![0]!,
			REGIONAL_POOL[3]![0]!,
		],
		final: FINAL_POOL[1]!,
		second: SECOND_SITE_2027,
	},
	2028: {
		opening: [OPENING_POOL[0]!, OPENING_POOL[1]!],
		first: [8, 9, 10, 11, 12, 13, 14, 15].map((i) => FIRST_POOL[i]!),
		regional: [
			REGIONAL_POOL[0]![5]!,
			REGIONAL_POOL[1]![1]!,
			REGIONAL_POOL[2]![1]!,
			REGIONAL_POOL[3]![1]!,
		],
		final: FINAL_POOL[2]!,
		second: SECOND_SITE,
	},
};
// The title games named after that (2029 Indianapolis, 2030 Arlington,
// 2031 Atlanta).
const FINAL_SEASONS: Record<number, GameSite> = {
	2029: FINAL_POOL[0]!,
	2030: FINAL_POOL[3]!,
	2031: FINAL_POOL[4]!,
};

const turn = <T>(list: readonly T[], season: number, step = 1): T =>
	list[(((season * step) % list.length) + list.length) % list.length]!;

// A season's sites: the file's for that season, else from the file's pool in
// turn, else the game's own.
export const nationalSitesFor = (
	season: number,
	names: CollegeTourneyNames | undefined,
): Required<NationalSites> => {
	const own = names?.sites?.seasons?.[String(season)];
	const pool = names?.sites?.pool;
	const builtIn = BUILT_IN_SEASONS[season];
	// (Eight first-weekend cities from a pool, each season the next eight.)
	const eight = (list: readonly GameSite[]) =>
		[0, 1, 2, 3, 4, 5, 6, 7].map((i) => turn(list, season * 8 + i));
	const opening =
		own?.opening ??
		(pool?.opening && pool.opening.length > 0 ? pool.opening : undefined) ??
		builtIn?.opening ??
		OPENING_POOL;
	const first =
		own?.first ??
		(pool?.first && pool.first.length >= 8 ? eight(pool.first) : undefined) ??
		builtIn?.first ??
		eight(FIRST_POOL);
	const regional =
		own?.regional ??
		(pool?.regional && pool.regional.length > 0
			? [0, 1, 2, 3].map((i) => turn(pool.regional!, season * 4 + i))
			: undefined) ??
		builtIn?.regional ??
		REGIONAL_POOL.map((list, i) => turn(list, season + i));
	const final =
		own?.final ??
		(pool?.finals && pool.finals.length > 0
			? turn(pool.finals, season)
			: undefined) ??
		pool?.final ??
		builtIn?.final ??
		FINAL_SEASONS[season] ??
		turn(FINAL_POOL, season);
	const second = own?.second ?? pool?.second ?? builtIn?.second ?? SECOND_SITE;
	return { opening, first, regional, final, second };
};

// How far apart two places are (miles).
export const milesBetween = (
	a: { latitude: number; longitude: number },
	b: { latitude: number; longitude: number },
) => {
	const rad = Math.PI / 180;
	const dLat = (b.latitude - a.latitude) * rad;
	const dLon = (b.longitude - a.longitude) * rad;
	const h =
		Math.sin(dLat / 2) ** 2 +
		Math.cos(a.latitude * rad) *
			Math.cos(b.latitude * rad) *
			Math.sin(dLon / 2) ** 2;
	return 3959 * 2 * Math.asin(Math.min(1, Math.sqrt(h)));
};
type Place = { latitude: number; longitude: number };
const placeOf = (s: GameSite): Place | undefined =>
	s.latitude !== undefined && s.longitude !== undefined
		? { latitude: s.latitude, longitude: s.longitude }
		: undefined;

// THE FIRST WEEKEND'S GROUPS OF FOUR, EACH TO A CITY: the best seeds first
// (the 1 seeds by their overall place, then the 2s, ...), each to the
// nearest city of its two nights with room left (two groups a city). `sites`
// as NationalSites.first: the first half the first two nights'. Each group:
// its top seed's line, its place on that line (0 the best), which half of
// the bracket's nights it plays (0 the first), where its top seed is. Each
// group's city, as an index into `sites`.
export const firstWeekendSites = (
	sites: readonly GameSite[],
	groups: readonly {
		line: number;
		order: number;
		half: 0 | 1;
		home?: Place;
	}[],
): number[] => {
	const out = groups.map(() => -1);
	const used = sites.map(() => 0);
	const halfOf = (i: number) =>
		sites.length >= 2 ? (i < sites.length / 2 ? 0 : 1) : 0;
	const order = groups
		.map((g, i) => ({ g, i }))
		.sort((a, b) => a.g.line - b.g.line || a.g.order - b.g.order);
	for (const { g, i } of order) {
		let best = -1;
		let bestMiles = Infinity;
		for (const pass of [0, 1]) {
			for (const [k, s] of sites.entries()) {
				// (Two groups a city; its own nights - unless none is left.)
				if (used[k]! >= 2 || (pass === 0 && halfOf(k) !== g.half)) {
					continue;
				}
				const at = placeOf(s);
				const miles = g.home && at ? milesBetween(g.home, at) : k;
				if (miles < bestMiles) {
					bestMiles = miles;
					best = k;
				}
			}
			if (best >= 0) {
				break;
			}
		}
		if (best < 0) {
			best = sites.length > 0 ? i % sites.length : -1;
		}
		if (best >= 0) {
			used[best]! += 1;
		}
		out[i] = best;
	}
	return out;
};

// THE CITIES A CONFERENCE TOURNAMENT OR A NEUTRAL GAME CAN BE IN, with
// arenas of each size: the pro cities above and the cities real smaller
// conferences play theirs in.
const HOST_CITIES: GameSite[] = [
	...FIRST_POOL,
	...REGIONAL_POOL.flat(),
	site("Asheville", "NC", 7600, 35.6, -82.55),
	site("Sioux Falls", "SD", 12000, 43.55, -96.73),
	site("Huntsville", "AL", 9000, 34.73, -86.59),
	site("Pensacola", "FL", 8000, 30.41, -87.21),
	site("Boise", "ID", 5000, 43.62, -116.2),
	site("Evansville", "IN", 11000, 37.97, -87.57),
	site("Henderson", "NV", 6000, 36.03, -114.98),
	site("Atlantic City", "NJ", 10500, 39.36, -74.43),
	site("Norfolk", "VA", 8600, 36.85, -76.29),
	site("Lake Charles", "LA", 7500, 30.21, -93.2),
	site("Johnson City", "TN", 6100, 36.31, -82.35),
	site("Frisco", "TX", 4500, 33.15, -96.82),
	site("Fort Myers", "FL", 4600, 26.64, -81.87),
	site("Knoxville", "TN", 9000, 35.96, -83.92),
	site("Little Rock", "AR", 18000, 34.75, -92.29),
	site("Milwaukee", "WI", 17500, 43.04, -87.92),
	site("Cincinnati", "OH", 17000, 39.1, -84.51),
	site("Baltimore", "MD", 14000, 39.29, -76.62),
	site("Richmond", "VA", 7500, 37.54, -77.44),
	site("Fresno", "CA", 15500, 36.74, -119.79),
	site("Albuquerque", "NM", 15400, 35.08, -106.65),
	site("El Paso", "TX", 12200, 31.77, -106.44),
	site("Reno", "NV", 7000, 39.53, -119.81),
	site("Uncasville", "CT", 9300, 41.48, -72.09),
];

// The seats a neutral round of a conference's tournament wants, by its
// tier (1 power .. 4 low-major): a pro arena for the power ones (real 2026:
// 12,700 to 19,800 a session), a mid-sized one below (A-10 7,300, MWC
// 5,600, low-majors 1,100 to 3,900).
const CONF_SEATS = [19000, 12500, 8000, 6000];

// Where a conference's tournament is played, the game's own pick (a School
// Info file's tourneySite wins - CollegeConf.tourneySite): the city nearest
// the middle of its schools with an arena of its size, no bigger than it
// needs (a low-major's in a pro city, the smaller building there).
export const confTourneySite = (
	tier: number,
	homes: readonly Place[],
	cid = 0,
): GameSite => {
	const want = CONF_SEATS[Math.min(CONF_SEATS.length, Math.max(1, tier)) - 1]!;
	const unique = new Map(HOST_CITIES.map((s) => [s.city, s]));
	const cities = [...unique.values()];
	if (homes.length === 0) {
		const s = cities[cid % cities.length]!;
		return { ...s, seats: Math.min(s.seats, want) };
	}
	const middle = {
		latitude: homes.reduce((sum, h) => sum + h.latitude, 0) / homes.length,
		longitude: homes.reduce((sum, h) => sum + h.longitude, 0) / homes.length,
	};
	let best = cities[0]!;
	let bestCost = Infinity;
	for (const s of cities) {
		const at = placeOf(s)!;
		// (Big enough, or near enough: a small arena counts against it.)
		const short = Math.max(0, want - s.seats) / 1000;
		const cost = milesBetween(middle, at) + 60 * short;
		if (cost < bestCost) {
			bestCost = cost;
			best = s;
		}
	}
	return {
		...best,
		seats: Math.min(best.seats, want),
		...(best.seats > want * 1.6 ? { kind: "arena" as const } : {}),
	};
};

// THE NOVEMBER EVENTS' PLACES, the most prestigious event's first (as the
// file lists its events, the best schools to the first): Maui's civic
// center, Atlantis's ballroom, a Las Vegas arena, a Bahamas convention
// hall, an Orlando fieldhouse, ... (real 2026-27).
const EVENT_SITES: GameSite[] = [
	site("Lahaina", "HI", 2400, 20.88, -156.68, "gym"),
	site("Paradise Island", "Bahamas", 3500, 25.09, -77.32, "ballroom"),
	site("Las Vegas", "NV", 16800, 36.1, -115.17),
	site("Nassau", "Bahamas", 3000, 25.07, -77.4, "ballroom"),
	site("Orlando", "FL", 5000, 28.34, -81.56, "gym"),
	site("Thousand Palms", "CA", 11000, 33.83, -116.4),
	site("Charlotte Amalie", "Virgin Islands", 3000, 18.34, -64.93, "gym"),
	site("Fort Myers", "FL", 4600, 26.64, -81.87, "gym"),
	site("Cancún", "Mexico", 1500, 21.16, -86.85, "ballroom"),
	site("San Diego", "CA", 5100, 32.77, -117.19, "gym"),
	site("Brooklyn", "NY", 17700, 40.68, -73.98),
	site("Las Vegas", "NV", 12000, 36.1, -115.17),
	site("Anaheim", "CA", 17200, 33.81, -117.88),
	site("Frisco", "TX", 4500, 33.15, -96.82, "gym"),
	site("Niceville", "FL", 3500, 30.52, -86.48, "gym"),
	site("Honolulu", "HI", 10300, 21.3, -157.82),
];

// An early-season event's place: the file's (the event of that name), else
// the game's for its place in the season's list.
export const eventSite = (
	slot: number,
	name: string,
	names: CollegeTourneyNames | undefined,
): GameSite =>
	names?.events?.find((e) => e.name === name)?.site ??
	EVENT_SITES[Math.max(0, slot) % EVENT_SITES.length]!;

// A neutral regular-season game's (a showcase, a rivalry played on a
// neutral floor, a big December game): the pro city nearest halfway between
// the two - the file's showcase cities, where it names them.
export const neutralGameSite = (
	a: Place | undefined,
	b: Place | undefined,
	which = 0,
): GameSite => {
	const big = [...new Map(HOST_CITIES.map((s) => [s.city, s])).values()].filter(
		(s) => s.seats >= 15000,
	);
	if (!a || !b) {
		return big[which % big.length]!;
	}
	const middle = {
		latitude: (a.latitude + b.latitude) / 2,
		longitude: (a.longitude + b.longitude) / 2,
	};
	let best = big[0]!;
	let bestMiles = Infinity;
	for (const s of big) {
		const miles = milesBetween(middle, placeOf(s)!);
		if (miles < bestMiles) {
			bestMiles = miles;
			best = s;
		}
	}
	return best;
};

// THE CROWD AT A NEUTRAL FLOOR: how many came (of its seats), how many of
// them for each side, how loud.
//
// Real 2026 (the NCAA's attendance book): the opening round 88-94% of
// Dayton's 13,400; the first weekend 62-100% (most 85-95%); the regions
// 85-100%; the semifinals and final ~71,000. Conference tournaments: the
// power ones 12,700-19,800 a session, mid-majors a third to half of a big
// arena, low-majors 1,100-3,900; other neutral games 4,800 on average - a
// resort gym sold out, a Las Vegas arena a third full.
//
// `stage`: which round, as how deep a run it is (0 the first night of it,
// 1 its last). `draws`: each school's pull (0..1, from its prestige - the
// home side first, as in the box score), `miles` how far each comes.
export type NeutralKind =
	| "opening"
	| "first"
	| "regional"
	| "final"
	| "second"
	| "conf"
	| "event"
	| "game";
export const neutralCrowd = ({
	kind,
	stage,
	seats,
	draws,
	miles,
	confTier = 2,
	luck,
}: {
	kind: NeutralKind;
	stage: number;
	seats: number;
	draws: [number, number];
	miles: [number | undefined, number | undefined];
	confTier?: number;
	// 0..1, the night's own luck.
	luck: number;
}) => {
	const pull = Math.max(...draws);
	const both = (draws[0] + draws[1]) / 2;
	const small = seats < 6000;
	const base =
		kind === "final"
			? 0.99
			: kind === "regional"
				? 0.88 + 0.05 * stage
				: kind === "first"
					? 0.78 + 0.05 * stage
					: kind === "opening"
						? 0.84
						: kind === "second"
							? 0.45 + 0.15 * stage
							: kind === "conf"
								? ([0.62, 0.38, 0.32, 0.28][
										Math.min(3, Math.max(0, confTier - 1))
									] ?? 0.3) +
									0.3 * stage
								: kind === "event"
									? small
										? 0.82
										: 0.28 + 0.12 * stage
									: 0.62;
	const fill = Math.min(
		1,
		Math.max(
			0.12,
			base + 0.22 * (pull - 0.5) + 0.08 * (both - 0.5) + 0.1 * (luck - 0.5),
		),
	);
	const att = Math.round(fill * seats);
	// Each side's share in its colors: its pull, and how near it is (a
	// school down the road fills half the building; one across the country
	// brings its few hundred) - the semifinals' big building a smaller share
	// each, a small gym a bigger one.
	const share = (draw: number, away: number | undefined) => {
		const near = away === undefined ? 0.5 : 1 / (1 + away / 500);
		const raw = (0.25 + 0.75 * draw) * (0.35 + 0.65 * near);
		const scale = kind === "final" ? 0.75 : small ? 1.2 : 1;
		return Math.min(0.45, Math.max(0.05, (0.05 + 0.33 * raw) * scale));
	};
	let fans: [number, number] = [
		share(draws[0], miles[0]),
		share(draws[1], miles[1]),
	];
	const total = fans[0] + fans[1];
	if (total > 0.8) {
		fans = [(0.8 * fans[0]) / total, (0.8 * fans[1]) / total];
	}
	// How loud: the deeper the round, the louder (the semifinals as loud as it
	// gets) - and the bigger the names, the louder.
	const depth =
		kind === "final"
			? 1
			: kind === "regional"
				? 0.88 + 0.06 * stage
				: kind === "first"
					? 0.74 + 0.08 * stage
					: kind === "opening"
						? 0.62
						: kind === "conf"
							? 0.45 + 0.35 * stage
							: kind === "second"
								? 0.45 + 0.2 * stage
								: kind === "event"
									? 0.42 + 0.15 * stage
									: 0.55;
	const energy = Math.min(1, Math.max(0, depth + 0.12 * (pull - 0.5)));
	return {
		att,
		fans: fans.map((f) => Math.round(f * 1000) / 1000) as [number, number],
		energy: Math.round(energy * 1000) / 1000,
	};
};

// What the box score says of it: "Ford Field, Detroit, MI", or the city.
export const siteLine = (s: GameSite) =>
	[s.arena, s.city, s.state].filter((x) => x && x !== "").join(", ");
