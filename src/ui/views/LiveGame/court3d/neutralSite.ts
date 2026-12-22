import type {
	ArenaLooks,
	CourtStyle,
	GameSite,
} from "../../../../common/types.ts";
import {
	ARENA_BOWLS,
	COLLEGE_BOWLS,
	collegeBowlKey,
	DEFAULT_ARENA,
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
