import {
	addDays,
	daysBetween,
	makeDate,
	seasonStartYear,
} from "./calendarDates.ts";
import {
	cityLocation,
	findCity,
	teamLocation,
	teamTimeZone,
	type HomeCity,
	type TeamLocation,
} from "./teamLocation.ts";
import { offsetFromEt } from "./tipTimes.ts";

// THE LOOK OVER THE CITY a 3D game's broadcast begins with (see
// court3d/city/CityFilm.tsx): which city's file it is (public/img/cities,
// made by tools/court3d-city), and the moment it is shot at - the game's own
// tip, so the sun is where it is over that city then.

// (`v`: up one when a city's file is made again, so nobody is left with the
// one they had.)
const FILES: Record<string, { key: string; v: number }> = {
	Albuquerque: { key: "abq", v: 1 },
	Amsterdam: { key: "ams", v: 1 },
	Anchorage: { key: "anc", v: 1 },
	Athens: { key: "ath", v: 1 },
	Atlanta: { key: "atl", v: 2 },
	Austin: { key: "aus", v: 1 },
	Baltimore: { key: "bal", v: 1 },
	Beijing: { key: "bei", v: 1 },
	Belgrade: { key: "beg", v: 1 },
	Berlin: { key: "ber", v: 1 },
	Bogota: { key: "bog", v: 1 },
	Boise: { key: "boi", v: 1 },
	Boston: { key: "bos", v: 2 },
	Brooklyn: { key: "bkn", v: 2 },
	Brussels: { key: "bru", v: 1 },
	"Buenos Aires": { key: "bue", v: 1 },
	Buffalo: { key: "buf", v: 1 },
	Cairo: { key: "cai", v: 1 },
	Calgary: { key: "cgy", v: 1 },
	Charlotte: { key: "cha", v: 2 },
	Chicago: { key: "chi", v: 2 },
	Cincinnati: { key: "cin", v: 1 },
	Cleveland: { key: "cle", v: 2 },
	Columbus: { key: "cbus", v: 1 },
	Copenhagen: { key: "cph", v: 1 },
	Dallas: { key: "dal", v: 2 },
	Delhi: { key: "dlh", v: 1 },
	Denver: { key: "den", v: 3 },
	Detroit: { key: "det", v: 2 },
	Edmonton: { key: "edm", v: 1 },
	Honolulu: { key: "hnl", v: 1 },
	Houston: { key: "hou", v: 2 },
	Indianapolis: { key: "ind", v: 2 },
	Istanbul: { key: "ist", v: 1 },
	Jacksonville: { key: "jax", v: 1 },
	Jakarta: { key: "jkt", v: 1 },
	Johannesburg: { key: "joh", v: 1 },
	"Kansas City": { key: "kc", v: 1 },
	Kaunas: { key: "kau", v: 1 },
	Kyiv: { key: "kyi", v: 1 },
	Lagos: { key: "lag", v: 1 },
	"Las Vegas": { key: "lv", v: 1 },
	Lima: { key: "lim", v: 1 },
	Lisbon: { key: "lis", v: 1 },
	London: { key: "lon", v: 1 },
	"Los Angeles": { key: "la", v: 2 },
	Louisville: { key: "lou", v: 1 },
	Madrid: { key: "mad", v: 1 },
	Manila: { key: "mnl", v: 1 },
	"McMurdo Station": { key: "mcm", v: 1 },
	Melbourne: { key: "mel", v: 1 },
	Memphis: { key: "mem", v: 2 },
	"Mexico City": { key: "mex", v: 1 },
	Miami: { key: "mia", v: 2 },
	Milwaukee: { key: "mil", v: 2 },
	Minneapolis: { key: "min", v: 2 },
	Montreal: { key: "mtl", v: 1 },
	Moscow: { key: "mos", v: 1 },
	Nashville: { key: "nash", v: 1 },
	"New Orleans": { key: "nola", v: 2 },
	"New York": { key: "nyc", v: 3 },
	Newark: { key: "nwk", v: 1 },
	Oakland: { key: "oak", v: 1 },
	"Oklahoma City": { key: "okc", v: 2 },
	Omaha: { key: "oma", v: 1 },
	Orlando: { key: "orl", v: 2 },
	Ottawa: { key: "ott", v: 1 },
	Paris: { key: "par", v: 1 },
	Philadelphia: { key: "phi", v: 2 },
	Phoenix: { key: "phx", v: 2 },
	Pittsburgh: { key: "pit", v: 1 },
	Portland: { key: "pdx", v: 2 },
	Providence: { key: "prov", v: 1 },
	"Quebec City": { key: "que", v: 1 },
	Raleigh: { key: "ral", v: 1 },
	"Rio de Janeiro": { key: "rio", v: 1 },
	Riyadh: { key: "riy", v: 1 },
	Rome: { key: "rom", v: 1 },
	Sacramento: { key: "sac", v: 2 },
	"Salt Lake City": { key: "slc", v: 2 },
	"San Antonio": { key: "sat", v: 2 },
	"San Diego": { key: "sd", v: 1 },
	"San Francisco": { key: "sf", v: 3 },
	"San Jose": { key: "sj", v: 1 },
	Santiago: { key: "san", v: 1 },
	Seattle: { key: "sea", v: 1 },
	Seoul: { key: "seo", v: 1 },
	Singapore: { key: "sin", v: 1 },
	"St. Louis": { key: "stl", v: 1 },
	Stockholm: { key: "sto", v: 1 },
	Sydney: { key: "syd", v: 1 },
	Taipei: { key: "tpe", v: 1 },
	Tampa: { key: "tam", v: 1 },
	Tehran: { key: "teh", v: 1 },
	"Tel Aviv": { key: "tlv", v: 1 },
	Tokyo: { key: "tyo", v: 1 },
	Toronto: { key: "tor", v: 2 },
	Vancouver: { key: "van", v: 1 },
	"Virginia Beach": { key: "vb", v: 1 },
	Warsaw: { key: "war", v: 1 },
	Washington: { key: "was", v: 2 },
	Winnipeg: { key: "wpg", v: 1 },
};

export type CityFilmOf = {
	key: string;
	v: number;
	// The game's tip (UTC ms).
	at: number;
};

// (With no tip time kept: 7:30 in the evening there.)
const EVENING = 19 * 60 + 30;

// The nearest one a town is right by ("Anaheim", "Long Island"), as its
// broadcasts would show it.
const NEAR_KM = 60;
const nearest = (place: TeamLocation | undefined) => {
	if (!place) {
		return undefined;
	}
	let best: { file: (typeof FILES)[string]; km: number } | undefined;
	for (const [name, file] of Object.entries(FILES)) {
		const city = cityLocation(name);
		if (city) {
			const north = (city.latitude - place.latitude) * 111.1;
			const east =
				(city.longitude - place.longitude) *
				111.3 *
				Math.cos((place.latitude * Math.PI) / 180);
			const km = Math.hypot(north, east);
			if (km < (best?.km ?? NEAR_KM)) {
				best = { file, km };
			}
		}
	}
	return best?.file;
};

// THE NIGHT IT IS PLAYED: its own, on a calendar - in a league of numbered
// days, as far through an NBA season (opening night to the last one in April)
// as its teams are through theirs, a playoff game by its round.
const OPENING = [10, 21] as const;
const LAST = [4, 12] as const;
const PLAYOFFS = [4, 18] as const;
const ROUND_DAYS = 15;
export type FilmGame = {
	season: number;
	date?: string;
	tip?: number;
	playoffs?: boolean;
	teams?: readonly {
		won?: number;
		lost?: number;
		tied?: number;
		otl?: number;
		playoffs?: { won: number; lost: number };
	}[];
};
export const filmNight = (
	game: FilmGame,
	// Games a team plays, and which of the playoffs' rounds it is (from 0).
	{ numGames = 82, round = 0 }: { numGames?: number; round?: number } = {},
): string => {
	const { season, date, teams = [] } = game;
	if (date !== undefined) {
		return date;
	}
	const most = (of: (t: (typeof teams)[number]) => number) =>
		Math.max(0, ...teams.map(of));
	if (game.playoffs) {
		const played = most(
			(t) => (t.playoffs?.won ?? 0) + (t.playoffs?.lost ?? 0),
		);
		return addDays(
			makeDate(season, ...PLAYOFFS),
			round * ROUND_DAYS + Math.max(0, played - 1) * 2,
		);
	}
	const played = most(
		(t) => (t.won ?? 0) + (t.lost ?? 0) + (t.tied ?? 0) + (t.otl ?? 0),
	);
	if (played === 0) {
		// (From before its teams' records were kept.)
		return makeDate(season, 1, 15);
	}
	const opening = makeDate(seasonStartYear(season), ...OPENING);
	return addDays(
		opening,
		Math.round(
			Math.min(1, (played - 1) / Math.max(1, numGames - 1)) *
				daysBetween(opening, makeDate(season, ...LAST)),
		),
	);
};

export const cityFilmOf = (
	team: { region?: string; homeCity?: HomeCity },
	// The town the building is in, if it is known (Team Info's venue).
	town: string | undefined,
	game: FilmGame,
	season?: { numGames?: number; round?: number },
): CityFilmOf | undefined => {
	// (Brooklyn has its own, though it is New York on the map.)
	const own =
		team.homeCity?.region === team.region ? team.homeCity?.city : team.region;
	const file =
		FILES[town ?? ""] ??
		FILES[findCity(town) ?? ""] ??
		FILES[own ?? ""] ??
		FILES[teamLocation(team)?.city ?? ""] ??
		nearest(teamLocation({ region: town }) ?? teamLocation(team));
	if (!file) {
		return undefined;
	}
	const date = filmNight(game, season);
	const midnight = Date.parse(`${date}T00:00:00Z`);
	if (Number.isNaN(midnight)) {
		return undefined;
	}
	const tipEt = game.tip ?? EVENING - offsetFromEt(teamTimeZone(team), date);
	return {
		...file,
		at: midnight + (tipEt + offsetFromEt("UTC", date)) * 60_000,
	};
};
