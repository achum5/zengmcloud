import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import { proGamesBySeason } from "../../db/merged/games.ts";
import {
	COLLEGE_GID_MIN,
	collegeGidRange,
	isCollegeGid,
	SCHOOL_TID_OFFSET,
} from "../../../common/college.ts";
import {
	boxScoreKept,
	collegeSaveOldBoxScoresOf,
	type KeepGame,
	type KeepLevel,
	replayFate,
	replayPicksOf,
} from "../../../common/keepOldGames.ts";
import { userSidIn } from "../collegeLevel/userSidHistory.ts";

// OLD BOX SCORES AND REPLAYS, deleted as a new season starts (pros at
// newPhaseRegularSeason, college games when the college season starts):
// what Save Old Box Scores and Auto-Save Replays keep stays, each pick for
// its past seasons (common/keepOldGames.ts). Deleted through the cache, so
// a shared league's other devices delete them too.

const rulesOf = (level: KeepLevel) => {
	if (level === "pro") {
		return {
			box: g.get("saveOldBoxScores"),
			replayPicks: new Set(g.get("saveReplaysTids") ?? []),
			replaySeasons: g.get("saveReplaysSeasons") ?? {},
			prospectsTop: undefined,
		};
	}
	return {
		box: collegeSaveOldBoxScoresOf(
			g.get("collegeSaveOldBoxScores"),
			g.get("collegeBoxScoreSeasons"),
		),
		replayPicks: new Set(g.get("collegeSaveReplaysTids") ?? []),
		replaySeasons: g.get("collegeSaveReplaysSeasons") ?? {},
		prospectsTop: g.get("collegeSaveReplaysProspects") ?? 10,
	};
};

// The user's team (school) in a season, as BBGM's "Your team" reads it.
const yourTest = (level: KeepLevel) => {
	const bySeason = new Map<number, Set<number>>();
	return (tid: number, season: number) => {
		let tids = bySeason.get(season);
		if (!tids) {
			if (level === "pro") {
				tids = new Set([g.get("userTid", season)]);
			} else {
				// Coached by someone in the league now, or by this device's user
				// that season.
				tids = new Set(
					(g.get("collegeUserSids") ?? []).map(
						(sid) => SCHOOL_TID_OFFSET + sid,
					),
				);
				const sid = userSidIn(season);
				if (sid !== undefined) {
					tids.add(SCHOOL_TID_OFFSET + sid);
				}
			}
			bySeason.set(season, tids);
		}
		return tids.has(tid);
	};
};

export const pruneOldGames = async (level: KeepLevel) => {
	const now = g.get("season");
	const { box, replayPicks, replaySeasons, prospectsTop } = rulesOf(level);
	const isYour = yourTest(level);

	// Games in memory (a note added, a replay saved) on disk first, as the
	// games are read from there.
	await idb.cache.flush(["games", "liveGamePlayByPlay"]);

	const replayGids = new Set(
		((await idb.league.getAllKeys("liveGamePlayByPlay")) as number[]).filter(
			(gid) => isCollegeGid(gid) === (level === "college"),
		),
	);

	// Box scores: every past season's, except what Save Old Box Scores
	// keeps, or a replay that keeps its game. (Read first, deleted after:
	// readonly cursors, and deleting by key is quick.)
	const deleteGids: number[] = [];
	const checked = new Set<number>();
	const check = (game: KeepGame) => {
		checked.add(game.gid);
		if (boxScoreKept(level, box, game, now, isYour)) {
			return;
		}
		if (
			replayGids.has(game.gid) &&
			replayFate(
				replayPicksOf(level, replayPicks, game, prospectsTop),
				replaySeasons,
				game.season,
				now,
			) === "keep"
		) {
			return;
		}
		deleteGids.push(game.gid);
	};

	// Seasons all of whose box scores are kept anyway aren't read. (BBGM's
	// shortcut, as each kind and team only ever keeps more.)
	let firstKept = now;
	if (box.pastSeasonsType === "all") {
		firstKept = box.pastSeasons === "all" ? -Infinity : now - box.pastSeasons;
	}

	if (level === "pro") {
		if (firstKept > -Infinity) {
			const index = idb.league.transaction("games").store.index("season");
			for await (const { value: game } of proGamesBySeason(
				index,
				IDBKeyRange.upperBound(firstKept, true),
			)) {
				check(game);
			}
		}
	} else if (firstKept > -Infinity) {
		const range = IDBKeyRange.bound(
			COLLEGE_GID_MIN,
			collegeGidRange(Math.min(now, firstKept))[0],
			false,
			true,
		);
		for await (const { value: game } of idb.league
			.transaction("games")
			.store.iterate(range)) {
			check(game as KeepGame);
		}
	}

	const deleted = new Set(deleteGids);
	for (const gid of deleteGids) {
		await idb.cache.games.delete(gid);
	}
	// (And a game's recap plays - the plays of the year's: they play on its
	// box score - see common/yearPlays.ts.)
	for (const row of await idb.cache.recapReels.getAll()) {
		if (deleted.has(row.gid)) {
			await idb.cache.recapReels.delete(row.gid);
		}
	}

	// Replays: with their box scores, and those past every pick's seasons.
	const deleteReplays: number[] = [];
	const unread: number[] = [];
	for (const gid of replayGids) {
		if (deleted.has(gid)) {
			deleteReplays.push(gid);
		} else if (!checked.has(gid)) {
			unread.push(gid);
		}
	}
	// A kept box score's replay, past its own seasons (only picks with
	// seasons of their own end before their box scores).
	if (Object.keys(replaySeasons).length > 0) {
		const store = idb.league.transaction("games").store;
		for (const gid of [...checked, ...unread]) {
			if (!replayGids.has(gid) || deleted.has(gid)) {
				continue;
			}
			if (level === "college" && Math.floor(gid / 100000) >= now) {
				continue;
			}
			const game = (await store.get(gid)) as KeepGame | undefined;
			if (!game || game.season >= now) {
				continue;
			}
			if (
				replayFate(
					replayPicksOf(level, replayPicks, game, prospectsTop),
					replaySeasons,
					game.season,
					now,
				) === "delete"
			) {
				deleteReplays.push(gid);
			}
		}
	}
	for (const gid of deleteReplays) {
		await idb.cache.liveGamePlayByPlay.delete(gid);
	}

	return { boxScores: deleteGids.length, replays: deleteReplays.length };
};
