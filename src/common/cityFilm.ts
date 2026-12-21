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
	Denver: { key: "den", v: 1 },
	"New York": { key: "nyc", v: 1 },
	"San Francisco": { key: "sf", v: 1 },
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
	const file =
		FILES[findCity(town) ?? ""] ?? FILES[teamLocation(team)?.city ?? ""];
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
