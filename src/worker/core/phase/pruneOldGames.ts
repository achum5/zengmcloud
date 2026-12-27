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
	storyPicksOf,
} from "../../../common/keepOldGames.ts";
import { pruneCollegeReels } from "../collegeLevel/recapReels.ts";
import { storyRulesOf } from "../game/gameStories.ts";
import { pruneLastSeasonsReels } from "../game/saveRecapReels.ts";
import { userSidIn } from "../collegeLevel/userSidHistory.ts";

// OLD BOX SCORES, REPLAYS AND STORIES, deleted as a new season starts (pros
// at newPhaseRegularSeason, college games when the college season starts):
// what Save Old Box Scores, Auto-Save Replays and Auto-Save Stories keep
// stays, each pick for its past seasons (common/keepOldGames.ts). Deleted through the cache, so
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

// What's saved of a level's games besides their box scores - their replays,
// their stories: by gid, and how long its setting keeps each (replayFate).
type Kept = {
	store: "liveGamePlayByPlay" | "gameStories";
	gids: Set<number>;
	fate: (game: KeepGame) => "box" | "keep" | "delete";
	// Do any of its picks have seasons of their own?
	ownSeasons: boolean;
};

const keptOf = async (level: KeepLevel, now: number): Promise<Kept[]> => {
	const { replayPicks, replaySeasons, prospectsTop } = rulesOf(level);
	const story = storyRulesOf(level);
	const gidsOf = async (store: Kept["store"]) =>
		new Set(
			((await idb.league.getAllKeys(store)) as number[]).filter(
				(gid) => isCollegeGid(gid) === (level === "college"),
			),
		);

	// (The college stories that weren't on their night's recap: only looked
	// for when the recap's games have seasons of their own.)
	const alone = new Set<number>();
	if (level === "college" && Object.keys(story.seasons).length > 0) {
		for await (const { value } of idb.league.transaction("gameStories").store) {
			if (value.alone) {
				alone.add(value.gid);
			}
		}
	}

	return [
		{
			store: "liveGamePlayByPlay",
			gids: await gidsOf("liveGamePlayByPlay"),
			fate: (game) =>
				replayFate(
					replayPicksOf(level, replayPicks, game, prospectsTop),
					replaySeasons,
					game.season,
					now,
				),
			ownSeasons: Object.keys(replaySeasons).length > 0,
		},
		{
			store: "gameStories",
			gids: await gidsOf("gameStories"),
			fate: (game) =>
				replayFate(
					storyPicksOf(level, story.picks, game, {
						alone: alone.has(game.gid),
						prospectsTop: story.prospectsTop,
					}),
					story.seasons,
					game.season,
					now,
				),
			ownSeasons: Object.keys(story.seasons).length > 0,
		},
	];
};

export const pruneOldGames = async (level: KeepLevel) => {
	const now = g.get("season");
	const { box } = rulesOf(level);
	const isYour = yourTest(level);

	// The last season's last nights, still on hand for their recap: their
	// stories put away with the rest.
	try {
		await (level === "pro" ? pruneLastSeasonsReels() : pruneCollegeReels());
	} catch (error) {
		console.error("Failed to put away the last nights' stories", error);
	}

	// Games in memory (a note added, a replay saved) on disk first, as the
	// games are read from there.
	await idb.cache.flush(["games", "liveGamePlayByPlay", "gameStories"]);

	const kept = await keptOf(level, now);

	// Box scores: every past season's, except what Save Old Box Scores
	// keeps, or a replay or story that keeps its game. (Read first, deleted after:
	// readonly cursors, and deleting by key is quick.)
	const deleteGids: number[] = [];
	const check = (game: KeepGame) => {
		if (boxScoreKept(level, box, game, now, isYour)) {
			return;
		}
		if (
			kept.some(({ gids, fate }) => gids.has(game.gid) && fate(game) === "keep")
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

	// Replays and stories: with their box scores, and those past every pick's
	// seasons (only picks with seasons of their own end before their box
	// scores).
	const numDeleted = { liveGamePlayByPlay: 0, gameStories: 0 };
	for (const { store, gids, fate, ownSeasons } of kept) {
		const going: number[] = [];
		for (const gid of gids) {
			if (deleted.has(gid)) {
				going.push(gid);
				continue;
			}
			if (
				!ownSeasons ||
				(level === "college" && Math.floor(gid / 100000) >= now)
			) {
				continue;
			}
			const game = (await idb.league.get("games", gid)) as KeepGame | undefined;
			if (game && game.season < now && fate(game) === "delete") {
				going.push(gid);
			}
		}
		for (const gid of going) {
			await idb.cache[store].delete(gid);
		}
		numDeleted[store] = going.length;
	}

	return {
		boxScores: deleteGids.length,
		replays: numDeleted.liveGamePlayByPlay,
		stories: numDeleted.gameStories,
	};
};
