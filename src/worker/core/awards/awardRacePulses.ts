import { isCollegeGid } from "../../../common/college.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import setGameAttributes from "../league/setGameAttributes.ts";
import { getAwardCandidates } from "./getAwardCandidates.ts";
import type { LiveShown } from "../../../common/types.ts";

// THE AWARD RACES OVER A SEASON. Award Races ranks each race as it stands;
// how it got there is kept here: each race's leaders in order each time a
// sim stops in the regular season (core/game/play.ts), in the league itself
// (gameAttributes awardRacePulses) so every league mate's device shows the
// same moves. The league hub reads it for each man's move since a week
// before and his place night to night.

// The races kept, by Award Races' short names.
export const PULSE_RACES = ["mvp", "roy", "dpoy"] as const;
// Places kept in each, and how many stops back.
const PULSE_DEPTH = 15;
const PULSES_KEPT = 16;

// Each race as it stands, its candidates in order (Award Races' own).
// (`liveShown`, pages only: as it stands on screen, games still being played
// live left out.)
export const awardRacesNow = async (season: number, liveShown?: LiveShown) => {
	const { awardCandidates } = await getAwardCandidates(season, undefined, {
		liveShown,
	});
	const out: { key: string; name: string; rows: any[] }[] = [];
	for (const award of awardCandidates.flat()) {
		const key = award.shortName.toLowerCase();
		if (
			!(PULSE_RACES as readonly string[]).includes(key) ||
			out.some((x) => x.key === key)
		) {
			continue;
		}
		out.push({ key, name: award.name, rows: award.players });
	}
	return out;
};

// The races as they stand after the last night played, kept with that
// night's day (a stop on the same night again replaces it).
export const recordAwardRaces = async () => {
	const season = g.get("season");
	let day: number | undefined;
	for (const game of await idb.cache.games.getAll()) {
		if (
			game.season === season &&
			game.day !== undefined &&
			!isCollegeGid(game.gid) &&
			(day === undefined || game.day > day)
		) {
			day = game.day;
		}
	}
	if (day === undefined) {
		return;
	}
	const races: Record<string, number[]> = {};
	for (const race of await awardRacesNow(season)) {
		races[race.key] = race.rows
			.slice(0, PULSE_DEPTH)
			.map((p: { pid: number }) => p.pid);
	}
	const kept = (g.get("awardRacePulses") ?? []).filter(
		(p) => p.season === season && p.day !== day,
	);
	await setGameAttributes({
		awardRacePulses: [...kept, { season, day, races }]
			.sort((a, b) => a.day - b.day)
			.slice(-PULSES_KEPT),
	});
};
