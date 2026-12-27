import { isCollegeGid, sidOfTid } from "../../../common/college.ts";
import {
	type CollegeScheduleGame,
	pollRanks,
} from "../../../common/collegeTypes.ts";
import { makeRecapReel, type RecapReel } from "../../../common/recapReel.ts";
import type { FrozenRatings } from "../../../common/types.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import {
	RECAP_NIGHTS,
	RECAP_REELS_ON,
	starsOf,
} from "../game/saveRecapReels.ts";
import { keepStories } from "../game/gameStories.ts";
import { scoutOnlyRow } from "./scouting.ts";
import type { PlayedCollegeGame } from "./simGame.ts";
import { inCollegeHistory } from "../../util/collegeHistoryMode.ts";

// A COLLEGE NIGHT'S RECAP VIDEO (the Nightly Recap on the college Daily
// Schedule, Alex 12-07): your school's game and every game with a Top 25
// school or in the national tournament, the biggest first, up to 12 a night.
// A college game keeps no plays, so these are picked before the night is
// played (sim.ts, and the second worker's helper.ts), played with every
// play kept, and cut down to their recap plays as the pros' are
// (saveRecapReels.ts) - the rest of the night played as always.

// The most games a night's video has.
export const COLLEGE_REELS_A_NIGHT = 12;
// The most a night's games played with every play kept, for the 12: a
// ranked school's game nobody would have picked going in can turn out the
// night's biggest (an upset, a finish).
const CANDIDATES_A_NIGHT = 18;

type PickGame = Pick<
	CollegeScheduleGame,
	"gid" | "day" | "homeTid" | "awayTid" | "kind"
>;

// The schools whose games are always in: the ones coached here, and the
// one this device follows (as for a full box score - sim.ts gameDetail).
const ownSids = () => {
	const sids = new Set(g.get("collegeUserSids") ?? []);
	const followSid = g.get("followSid");
	if (followSid !== undefined) {
		sids.add(followSid);
	}
	return sids;
};

const sidsOf = (game: PickGame) => [
	sidOfTid(game.homeTid),
	sidOfTid(game.awayTid),
];

// How big a game looks going in: the national tournament's, and each
// ranked side's (No. 1 most). 0: not one for the video.
const lookScore = (game: PickGame, ranks: ReadonlyMap<number, number>) => {
	let n = game.kind === "ncaa" ? 60 : 0;
	for (const sid of sidsOf(game)) {
		const rank = ranks.get(sid);
		if (rank !== undefined) {
			n += 30 - rank;
		}
	}
	return n;
};

const ranksNow = () => pollRanks(g.get("schoolPolls"), g.get("season"));

// Which of these games (whole nights of them) are played with every play
// kept, by gid.
export const collegeReelPicks = (games: readonly PickGame[]) => {
	const out = new Set<number>();
	if (
		!RECAP_REELS_ON ||
		__SPORT !== "basketball" ||
		games.length === 0 ||
		inCollegeHistory()
	) {
		return out;
	}
	const ranks = ranksNow();
	const own = ownSids();
	for (const night of Map.groupBy(games, (game) => game.day).values()) {
		const looked: { gid: number; n: number }[] = [];
		for (const game of night) {
			if (sidsOf(game).some((sid) => own.has(sid))) {
				out.add(game.gid);
				continue;
			}
			const n = lookScore(game, ranks);
			if (n > 0) {
				looked.push({ gid: game.gid, n });
			}
		}
		looked.sort((a, b) => b.n - a.n || a.gid - b.gid);
		for (const { gid } of looked.slice(0, CANDIDATES_A_NIGHT)) {
			out.add(gid);
		}
	}
	return out;
};

export type CollegeReelGame = {
	game: CollegeScheduleGame;
	result: PlayedCollegeGame;
	// Points the home side was expected to win by (see winProb.ts).
	spread?: number;
};

// How big a game turned out: how it looked going in, a ranked school
// beaten, a close finish, overtime, a shot that won or tied it.
const turnedOut = (
	{ game, result }: CollegeReelGame,
	reel: RecapReel,
	ranks: ReadonlyMap<number, number>,
) => {
	let n = lookScore(game, ranks);
	const [home, away] = result.team;
	const homePts = home.stat.pts ?? 0;
	const awayPts = away.stat.pts ?? 0;
	const [homeSid, awaySid] = sidsOf(game);
	const [winner, loser] =
		homePts > awayPts ? [homeSid!, awaySid!] : [awaySid!, homeSid!];
	const lost = ranks.get(loser);
	if (lost !== undefined && (ranks.get(winner) ?? Infinity) > lost) {
		n += 40 + (26 - lost);
	}
	if (Math.abs(homePts - awayPts) <= 3) {
		n += 20;
	}
	n += 15 * result.overtimes;
	if (reel.plays.some((p) => p.winner !== undefined)) {
		n += 40;
	}
	return n;
};

// A game cut to its recap plays, if its plays were kept and it has any.
export const collegeReelOf = ({
	result,
	spread,
}: CollegeReelGame): RecapReel | undefined => {
	if (result.playByPlay === undefined) {
		return undefined;
	}
	const reel = makeRecapReel(result.playByPlay, {
		numPeriods: 2,
		...(spread === undefined ? {} : { spread }),
		stars: starsOf(result),
		gid: result.gid,
		gender: g.get("gender"),
	});
	return reel.plays.length > 0 ? reel : undefined;
};

// The picked games just played, cut to their recap plays (their plays'
// shot spots already picked - shotSpots.ts): the night's biggest, up to
// what's left of its 12 (a school's games always). By gid.
export const cutCollegeReels = async (
	played: readonly CollegeReelGame[],
): Promise<Map<number, RecapReel>> => {
	const out = new Map<number, RecapReel>();
	if (played.length === 0) {
		return out;
	}
	const season = g.get("season");
	const ranks = ranksNow();
	const own = ownSids();
	// (A night played in more than one batch: its earlier ones' count.)
	const had = new Map<number, number>();
	for (const row of await idb.cache.recapReels.getAll()) {
		if (isCollegeGid(row.gid) && row.season === season && !row.year) {
			had.set(row.day, (had.get(row.day) ?? 0) + 1);
		}
	}
	const cut: { gid: number; day: number; n: number; reel: RecapReel }[] = [];
	for (const x of played) {
		const reel = collegeReelOf(x);
		if (reel === undefined) {
			continue;
		}
		cut.push({
			gid: x.result.gid,
			day: x.game.day,
			n: sidsOf(x.game).some((sid) => own.has(sid))
				? Infinity
				: turnedOut(x, reel, ranks),
			reel,
		});
	}
	cut.sort((a, b) => b.n - a.n || a.gid - b.gid);
	for (const x of cut) {
		const n = had.get(x.day) ?? 0;
		if (n < COLLEGE_REELS_A_NIGHT || x.n === Infinity) {
			out.set(x.gid, x.reel);
			had.set(x.day, n + 1);
		}
	}
	return out;
};

// Saves the cut games' reels (their box scores saved), and keeps this
// season's last RECAP_NIGHTS college nights' only.
export const saveCollegeRecapReels = async (
	rows: {
		gid: number;
		day: number;
		reel: RecapReel;
		ratings?: FrozenRatings;
	}[],
) => {
	if (rows.length === 0) {
		return;
	}
	const season = g.get("season");
	for (const { gid, day, reel, ratings } of rows) {
		await idb.cache.recapReels.put({
			gid,
			season,
			day,
			reel,
			...(ratings ? { ratings } : {}),
		});
	}
	await pruneCollegeReels();
};

// This season's nights past the last RECAP_NIGHTS let go, and every past
// season's, their games' stories kept first (game/gameStories.ts).
export const pruneCollegeReels = async () => {
	const season = g.get("season");
	// (Not the rows with only a prospect's plays: scouting.ts keeps those.)
	const college = (await idb.cache.recapReels.getAll()).filter(
		(row) => isCollegeGid(row.gid) && !row.year,
	);
	const kept = new Set(
		[
			...new Set(
				college.filter((row) => row.season === season).map((row) => row.day),
			),
		]
			.sort((a, b) => b - a)
			.slice(0, RECAP_NIGHTS),
	);
	const going = college.filter(
		(row) => row.season !== season || !kept.has(row.day),
	);
	await keepStories(going);
	for (const row of going) {
		if (row.scout) {
			await idb.cache.recapReels.put(
				scoutOnlyRow({ ...row, scout: row.scout }),
			);
		} else {
			await idb.cache.recapReels.delete(row.gid);
		}
	}
};
