import {
	findCity,
	teamLocation,
	teamTimeZone,
	type HomeCity,
} from "./teamLocation.ts";
import { offsetFromEt } from "./tipTimes.ts";

// THE LOOK OVER THE CITY a 3D game's broadcast begins with (see
// court3d/city/CityFilm.tsx): which city's file it is (public/img/cities,
// made by tools/court3d-city), and the moment it is shot at - the game's own
// tip, so the sun is where it is over that city then.

// (`v`: up one when a city's file is made again, so nobody is left with the
// one they had.)
const FILES: Record<string, { key: string; v: number }> = {
	Atlanta: { key: "atl", v: 1 },
	Boston: { key: "bos", v: 1 },
	Brooklyn: { key: "bkn", v: 1 },
	Charlotte: { key: "cha", v: 1 },
	Chicago: { key: "chi", v: 1 },
	Cleveland: { key: "cle", v: 1 },
	Dallas: { key: "dal", v: 1 },
	Denver: { key: "den", v: 2 },
	Detroit: { key: "det", v: 1 },
	Houston: { key: "hou", v: 1 },
	Indianapolis: { key: "ind", v: 1 },
	"Los Angeles": { key: "la", v: 1 },
	Memphis: { key: "mem", v: 1 },
	Miami: { key: "mia", v: 1 },
	Milwaukee: { key: "mil", v: 1 },
	Minneapolis: { key: "min", v: 1 },
	"New Orleans": { key: "nola", v: 1 },
	"New York": { key: "nyc", v: 2 },
	"Oklahoma City": { key: "okc", v: 1 },
	Orlando: { key: "orl", v: 1 },
	Philadelphia: { key: "phi", v: 1 },
	Phoenix: { key: "phx", v: 1 },
	Portland: { key: "pdx", v: 1 },
	Sacramento: { key: "sac", v: 1 },
	"Salt Lake City": { key: "slc", v: 1 },
	"San Antonio": { key: "sat", v: 1 },
	"San Francisco": { key: "sf", v: 2 },
	Toronto: { key: "tor", v: 1 },
	Washington: { key: "was", v: 1 },
};

export type CityFilmOf = {
	key: string;
	v: number;
	// The game's tip (UTC ms).
	at: number;
};

// (With no tip time kept: 7:30 in the evening there.)
const EVENING = 19 * 60 + 30;

export const cityFilmOf = (
	team: { region?: string; homeCity?: HomeCity },
	// The town the building is in, if it is known (Team Info's venue).
	town: string | undefined,
	game: { season: number; date?: string; tip?: number },
): CityFilmOf | undefined => {
	// (Brooklyn has its own, though it is New York on the map.)
	const own =
		team.homeCity?.region === team.region ? team.homeCity?.city : team.region;
	const file =
		FILES[town ?? ""] ??
		FILES[findCity(town) ?? ""] ??
		FILES[own ?? ""] ??
		FILES[teamLocation(team)?.city ?? ""];
	if (!file) {
		return undefined;
	}
	const date = game.date ?? `${game.season}-01-15`;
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
