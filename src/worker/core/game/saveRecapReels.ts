import { PHASE } from "../../../common/constants.ts";
import { getBestPlayerBoxScore } from "../../../common/getBestPlayerBoxScore.ts";
import { makeRecapReel, subReel } from "../../../common/recapReel.ts";
import { clinchPlays, rankYearPlays } from "../../../common/yearPlays.ts";
import { isAllStarGame } from "../../../common/specialGames.ts";
import { isCollegeGid } from "../../../common/college.ts";
import type {
	FrozenRatings,
	GameResults,
	RecapReelRow,
} from "../../../common/types.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import { keepStories } from "./gameStories.ts";

// THE NIGHTLY RECAP'S PLAYS: every game of a night is cut down to its recap
// plays (common/recapReel.ts) right after it is simmed, while its play-by-play
// is still at hand, and only the last few nights' are kept here; a night past
// that has its games' stories put away on disk (gameStories.ts). Presentation
// only: generating play-by-play rolls no dice, so the games come out the same.

// Saving them at all. They travel to every device in a shared league, and a
// device on a build from before their store cannot take them (it stops
// syncing till it updates), so the store goes out a step ahead of them.
export const RECAP_REELS_ON = true;

// How many nights back (counting tonight) recaps can be watched.
export const RECAP_NIGHTS = 7;

// The games that get recap plays, and so are simmed with play-by-play: every
// game of the regular season (after the trade deadline too, its own phase)
// and playoffs but the All-Star Game.
export const wantsRecapReel = (homeTid: number, awayTid: number) =>
	__SPORT === "basketball" &&
	(g.get("phase") === PHASE.REGULAR_SEASON ||
		g.get("phase") === PHASE.AFTER_TRADE_DEADLINE ||
		g.get("phase") === PHASE.PLAYOFFS) &&
	!isAllStarGame(homeTid, awayTid);

// Each team's best player in the game, as the box score picks them.
export const starsOf = (result: {
	team: readonly { player: readonly { id: number; stat: unknown }[] }[];
}) => {
	const stars: number[] = [];
	for (const t of result.team) {
		const best = getBestPlayerBoxScore(
			t.player.map((p: any) => ({ ...(p.stat as any), pid: p.id })),
		);
		if (best) {
			stars.push((best.p as any).pid);
		}
	}
	return stars;
};

export const saveRecapReels = async (
	results: GameResults[],
	// Each game's 3D ratings at tip-off (see courtRatings.ts).
	tipOff?: Map<number, FrozenRatings>,
) => {
	const season = g.get("season");
	let lastDay: number | undefined;
	for (const result of results) {
		if (
			result.playByPlay === undefined ||
			typeof result.day !== "number" ||
			!wantsRecapReel(result.team[0].id, result.team[1].id)
		) {
			continue;
		}
		const reel = makeRecapReel(result.playByPlay, {
			numPeriods: g.get("numPeriods"),
			spread: result.pregameSpread,
			stars: starsOf(result),
			gid: result.gid,
			gender: g.get("gender"),
		});
		const ratings = tipOff?.get(result.gid);
		await idb.cache.recapReels.put({
			gid: result.gid,
			season,
			day: result.day,
			reel,
			...(ratings ? { ratings } : {}),
			...(g.get("phase") === PHASE.PLAYOFFS ? { playoffs: true as const } : {}),
		});
		lastDay = Math.max(lastDay ?? -Infinity, result.day);
	}

	if (lastDay !== undefined) {
		await pruneRecapReels(season, lastDay);
	}
};

// Every night's but this season's last RECAP_NIGHTS (a schedule day is a
// night with games) let go, its games' stories kept first (gameStories.ts) -
// and the plays of the year (see
// common/yearPlays.ts) here: a night past watching keeps the plays of it that are
// among its season's best, as a row marked `year`, its reel cut down to them
// (and no whole game: they are staged from their own possessions, as a quick
// recap's are). Each time nights go, the year is ranked again with them in it,
// so a play pushed out of it goes too. (A college night's are its own:
// collegeLevel/recapReels.ts.)
const pruneRecapReels = async (season: number, day: number) => {
	const rows = (await idb.cache.recapReels.getAll()).filter(
		(row) => !isCollegeGid(row.gid),
	);
	const going = rows.filter(
		(row) =>
			!row.year && (row.season !== season || row.day <= day - RECAP_NIGHTS),
	);
	if (going.length === 0) {
		return;
	}
	await keepStories(going);
	for (const s of new Set(going.map((row) => row.season))) {
		const ranked = rows.filter(
			(row) => row.season === s && (row.year || going.includes(row)),
		);
		await keepYearPlays(ranked, s < season);
	}
};

// Past seasons' nights, as a new one starts: their stories are put away
// before the old box scores are gone over (phase/pruneOldGames.ts).
export const pruneLastSeasonsReels = async () => {
	await pruneRecapReels(g.get("season"), -Infinity);
};

// Of these rows of one season, the plays of the year kept and the rest let
// go. (`over`: the season is - its title decided, by its last playoff game.)
const keepYearPlays = async (rows: RecapReelRow[], over: boolean) => {
	const playoffs = new Set(
		rows.filter((row) => row.playoffs).map((row) => row.gid),
	);
	// (A row saved before rows said so: its box score does.)
	const unsure = rows.filter(
		(row) =>
			row.playoffs === undefined && !row.year && row.reel.plays.length > 0,
	);
	if (unsure.length > 0 && idb.league) {
		for (const game of await idb.merged.games.getAll({
			gids: unsure.map((row) => row.gid),
		})) {
			if (game.playoffs) {
				playoffs.add(game.gid);
			}
		}
	}
	const candidates = rows.flatMap((row) =>
		row.reel.plays.map((play) => ({
			gid: row.gid,
			play,
			playoffs: playoffs.has(row.gid),
		})),
	);
	const clinchGid =
		over && playoffs.size > 0 ? Math.max(...playoffs) : undefined;
	const kept = new Set(
		[...rankYearPlays(candidates), ...clinchPlays(candidates, clinchGid)].map(
			(c) => c.play,
		),
	);
	for (const row of rows) {
		if (!row.reel.plays.some((play) => kept.has(play))) {
			await idb.cache.recapReels.delete(row.gid);
			continue;
		}
		const { game: _game, ...rest } = row;
		await idb.cache.recapReels.put({
			...rest,
			year: true,
			...(playoffs.has(row.gid) ? { playoffs: true as const } : {}),
			reel: subReel(row.reel, (play) => kept.has(play)),
		});
	}
};
