import { atPanAm } from "./panAm.ts";
import { atKohl } from "./kohl.ts";
import { atMackey } from "./mackey.ts";
import { atRupp } from "./rupp.ts";
import { BUILT_IN_ABBREVS } from "../../../../common/collegeLogo.ts";
import type {
	ArenaLooks,
	CourtStyle,
	GameSite,
} from "../../../../common/types.ts";
import { schoolSideSid } from "../../../../common/college.ts";
import {
	ARENA_BOWLS,
	arenaBowlKey,
	COLLEGE_BOWLS,
	collegeBowlKey,
	DEFAULT_ARENA,
	homeBenchLeft,
} from "./bowlData.ts";

// A NEUTRAL FLOOR'S BUILDING (see GameSite: a college tournament's, an
// early-season event's, a showcase's): nobody's home. As real ones are
// (the NCAA's championship manuals, researched 12-07 - project files
// college/neutral-sites/research): the same floor at every site, natural
// wood with dark borders, the host city lettered on it and no school's
// logo; the boards and the table the tournament's and its sponsors', never
// a school's cheers; no banners in the rafters; no color-out. The two
// schools' fans in their own sections (see bowlFans.ts), the rest neutral.

// The tournament's colors: a dark navy, white lettering.
export const NEUTRAL_COLORS: [string, string, string] = [
	"#14233d",
	"#ffffff",
	"#8a9bb5",
];

// Its floor: the file's picture of the real one there, if it has one; else
// natural wood, the lane unpainted, dark borders - the city on one rail,
// what's played there on the other.
export const neutralFloor = (site: GameSite): CourtStyle => ({
	floor: "#cfa168",
	lines: "#f8f5f0",
	// (No paint in the lane: "" over a school floor's own color.)
	paint: "",
	apron: NEUTRAL_COLORS[0],
	apronText: "#ffffff",
	railText: site.city.toUpperCase(),
	railText2: (site.event ?? site.city).toUpperCase(),
	...(site.court?.floorImageURL
		? {
				floorImageURL: site.court.floorImageURL,
				...(site.court.floorLines ? { floorLines: site.court.floorLines } : {}),
				// (The two teams' logos on it, where it has places for them.)
				...(site.court.decals?.length ? { decals: site.court.decals } : {}),
			}
		: {}),
});

// The building's "home team" (whose name its boards and floor carry): the
// event, in the city - for everything of the building's own; the two teams
// keep their benches, uniforms and fans.
export type NeutralHost = {
	tid: number;
	name: string;
	region: string;
	colors: [string, string, string];
	court: CourtStyle;
	arena?: string;
	neutral: true;
};
export const neutralHost = (tid: number, site: GameSite): NeutralHost => ({
	tid,
	name: site.event ?? site.city,
	region: site.city,
	colors: NEUTRAL_COLORS,
	court: neutralFloor(site),
	...(site.arena ? { arena: site.arena } : {}),
	neutral: true,
});

// The site of a game's building, if it is a neutral floor's.
export const siteOf = (arena: ArenaLooks | undefined): GameSite | undefined =>
	arena?.site;

// The game's building for it (bowlData.ts): the one the file names, a pro
// arena's for a big one (and, till one is built, a dome's), else a college
// one its size - never a school's own.
const PRO_SEATS = 15500;
export const neutralBowlKey = (site: GameSite): string => {
	const named = site.building;
	if (
		named !== undefined &&
		(Object.hasOwn(ARENA_BOWLS, named) || Object.hasOwn(COLLEGE_BOWLS, named))
	) {
		return named;
	}
	if (site.kind === "dome" || site.seats >= PRO_SEATS) {
		return DEFAULT_ARENA;
	}
	// (Sites the same size spread over that size's buildings by city.)
	let k = 0;
	for (const ch of site.city) {
		k = (k * 31 + ch.charCodeAt(0)) % 9973;
	}
	return collegeBowlKey(site.seats, k);
};

// THE BUILDING A GAME IS PLAYED IN (its key: see bowlData.ts): a neutral
// floor's, or the home team's own - a school's, by its seats that night.
export const gameBowlKey = (
	home:
		| { tid?: number; sid?: number; abbrev?: string; region?: string }
		| undefined,
	season: number | undefined,
	arena: ArenaLooks | undefined,
): string => {
	const site = siteOf(arena);
	const sid = schoolSideSid(home);
	if (
		!site && !arena?.own && arena?.phillyHome && season === 2027 &&
		sid !== undefined && BUILT_IN_ABBREVS[sid] === "MLN" &&
		home?.abbrev === "MLN" &&
		(home.region === "Main Line" || home.region === "Villanova")
	) {
		return "philadelphia";
	}
	if (
		!site && !arena?.own && (arena?.conferenceHome || arena?.gardenHome) && season === 2027 &&
		sid !== undefined && BUILT_IN_ABBREVS[sid] === "QNS" &&
		home?.abbrev === "QNS" &&
		(home.region === "Queens" || home.region === "St. John's" || home.region === "St. John’s")
	) {
		return "newyork";
	}
	return site
		? neutralBowlKey(site)
		: arenaBowlKey(
				home,
				season,
				sid !== undefined
					? {
							seats: arena?.capacity,
							sid,
							own: arena?.own,
						}
					: undefined,
			);
};
// Whether its home team's bench is the left one (see geometry.ts), for the
// game to be staged so. (A scrimmage in the team's own gym is in no arena:
// as ever.)
export const homeLeftOf = (
	home: Parameters<typeof gameBowlKey>[0],
	boxScore:
		| { season?: number; arena?: ArenaLooks; practiceGym?: unknown }
		| undefined,
): { homeLeft?: true } =>
	!boxScore?.practiceGym &&
	homeBenchLeft(gameBowlKey(home, boxScore?.season, boxScore?.arena))
		? { homeLeft: true }
		: {};

// The opening card and live board use the same name. Keep the season
// on the game: an older replay must not inherit a later naming agreement.
export const gameVenueName = (
	home: Parameters<typeof gameBowlKey>[0],
	season: number | undefined,
	arena: ArenaLooks | undefined,
): ArenaLooks["named"] => {
	if (arena?.site || arena?.named || arena?.own) {
		return arena?.named;
	}
	if (atPanAm(home, schoolSideSid(home), season)) {
		return { name: "Pan American Center", city: "Las Cruces", state: "NM" };
	}
	if (atKohl(home, schoolSideSid(home), season)) {
		return { name: "Kohl Center", city: "Madison", state: "WI" };
	}
	if (atMackey(home, schoolSideSid(home), season)) {
		return { name: "Mackey Arena", city: "West Lafayette", state: "IN" };
	}
	if (atRupp(home, schoolSideSid(home), season)) {
		return { name: "Rupp Arena", city: "Lexington", state: "KY" };
	}
	if (arena?.phillyHome && home?.abbrev === "MLN" &&
		gameBowlKey(home, season, arena) === "philadelphia") {
		return { name: "Xfinity Mobile Arena", city: "Philadelphia", state: "PA" };
	}
	if (home?.abbrev === "QNS" && schoolSideSid(home) !== undefined &&
		gameBowlKey(home, season, arena) === "newyork") {
		return { name: "Madison Square Garden", city: "New York", state: "NY" };
	}
	if (season === 2027 && schoolSideSid(home) !== undefined &&
		home?.abbrev === "WAS" && gameBowlKey(home, season, arena) === "washington") {
		return { name: "Capital One Arena", city: "Washington", state: "DC" };
	}
	if (season === 2026 && schoolSideSid(home) !== undefined &&
		home?.abbrev === "MEM" && gameBowlKey(home, season, arena) === "memphis") {
		return { name: "FedExForum", city: "Memphis", state: "TN" };
	}
	if (season === 2026 && schoolSideSid(home) !== undefined &&
		home?.abbrev === "MIL" && gameBowlKey(home, season, arena) === "milwaukee") {
		return { name: "Fiserv Forum", city: "Milwaukee", state: "WI" };
	}
	if (
		(season === 2026 || season === 2027) &&
		home?.abbrev === "MIN" &&
		gameBowlKey(home, season, arena) === "barn"
	) {
		return {
			name:
				season === 2026
					? "Williams Arena"
					: "The Barn by Blue Cross and Blue Shield of Minnesota",
			city: "Minneapolis",
			state: "MN",
		};
	}
	return undefined;
};
