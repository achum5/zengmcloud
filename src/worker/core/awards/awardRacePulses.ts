import { isCollegeGid } from "../../../common/college.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import setGameAttributes from "../league/setGameAttributes.ts";
import getAwardRaceOdds, {
	legacyAwardKey,
} from "../season/getAwardRaceOdds.ts";
import { settledAt } from "../../util/newsTrends.ts";
import { getAwardCandidates } from "./getAwardCandidates.ts";
import type {
	GameAttributesLeague,
	LiveShown,
	RaceFavorite,
} from "../../../common/types.ts";

// THE AWARD RACES OVER A SEASON. Award Races ranks each race as it stands;
// how it got there is kept here: each race's leaders in order each time a
// sim stops in the regular season (core/game/play.ts), in the league itself
// (gameAttributes awardRacePulses) so every league mate's device shows the
// same moves. The league hub reads it for each man's move since a week
// before and his place night to night.

// The races kept, by Award Races' short names.
export const PULSE_RACES = ["mvp", "roy", "dpoy"] as const;
// Places kept in each, and how many stops back. (Further back only the stops
// that made somebody a favorite, or all but gave him the award: news of the
// year long after nobody asks who was ninth.)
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

type Pulse = NonNullable<GameAttributesLeague["awardRacePulses"]>[number];
// (In order.)
export const pulsesToKeep = (pulses: Pulse[]): Pulse[] => {
	const old = pulses.slice(0, -PULSES_KEPT).flatMap((pulse) => {
		const changed = Object.entries(pulse.favorites ?? {}).filter(
			([, now]) => now.since === pulse.day || now.away === pulse.day,
		);
		return changed.length === 0
			? []
			: [{ ...pulse, races: {}, favorites: Object.fromEntries(changed) }];
	});
	return [...old, ...pulses.slice(-PULSES_KEPT)];
};

// THE FAVORITE IN EACH, as the league would have it. Who leads a race changes
// nightly for weeks, and the odds with it: a new favorite is one the odds back
// and enough of the season does too, and he takes the place of the last one
// only once he is clearly ahead of him.
const SURE_ENOUGH = 0.25;
const CLEARLY = 1.4;
// How long he has the race at least, and then until it can be called all but
// won: shares of a season's games.
const HOLDS = 0.12;
const AWAY = { chance: 0.85, settled: 0.7, after: 0.17 };

export const nextFavorite = ({
	before,
	chances,
	day,
	numGames,
	settled,
}: {
	before: RaceFavorite | undefined;
	// Everybody in it, his chance of winning.
	chances: ReadonlyMap<number, number>;
	day: number;
	numGames: number;
	// How much of the season says so (newsTrends.ts settledAt).
	settled: number;
}): RaceFavorite | undefined => {
	const best = [...chances].sort((a, b) => b[1] - a[1])[0];
	if (!best) {
		return before;
	}
	const [pid, chance] = best;
	const sure = Math.round(1000 * chance * settled) / 1000;
	if (before?.pid !== pid) {
		return sure >= SURE_ENOUGH &&
			(!before || day - before.since >= HOLDS * numGames) &&
			chance >= CLEARLY * (chances.get(before?.pid ?? -1) ?? 0)
			? {
					pid,
					sure,
					since: day,
					...(before ? { from: before.pid } : {}),
				}
			: before;
	}
	return {
		...before,
		sure,
		...(before.away === undefined &&
		chance >= AWAY.chance &&
		settled >= AWAY.settled &&
		day - before.since >= AWAY.after * numGames
			? { away: day }
			: {}),
	};
};

const favoritesNow = async (
	season: number,
	day: number,
	before: Record<string, RaceFavorite> | undefined,
) => {
	const played = (
		await idb.cache.teamSeasons.indexGetAll("teamSeasonsBySeasonTid", [
			[season],
			[season, "Z"],
		])
	)
		.map((ts) => ts.won + ts.lost + ts.tied + ts.otl)
		.sort((a, b) => a - b);
	const settled = settledAt(
		played[Math.floor(played.length / 2)] ?? 0,
		g.get("numGames"),
	);
	const out: Record<string, RaceFavorite> = {};
	for (const race of await getAwardRaceOdds(season)) {
		const key = legacyAwardKey(race);
		if (!key || !(PULSE_RACES as readonly string[]).includes(key)) {
			continue;
		}
		const favorite = nextFavorite({
			before: before?.[key],
			chances: new Map(race.players.map((p) => [p.pid, p.chance])),
			day,
			numGames: g.get("numGames"),
			settled,
		});
		if (favorite) {
			out[key] = favorite;
		}
	}
	return out;
};

// The races as they stand after the last night played, kept with that
// night's day (a stop on the same night again replaces it). Each race's favorite is
// carried from the stop before.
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
	const favorites = await favoritesNow(
		season,
		day,
		kept.findLast((p) => p.day < day)?.favorites,
	);
	await setGameAttributes({
		awardRacePulses: pulsesToKeep(
			[...kept, { season, day, races, favorites }].sort(
				(a, b) => a.day - b.day,
			),
		),
	});
};
