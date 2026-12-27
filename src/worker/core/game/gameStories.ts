import { isCollegeGid } from "../../../common/college.ts";
import {
	type KeepGame,
	type KeepLevel,
	replayFate,
	storyPicksOf,
} from "../../../common/keepOldGames.ts";
import type { GameStoryRow, RecapReelRow } from "../../../common/types.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import { compressSerialized, decompressSerialized } from "../sync/serialize.ts";

// GAMES' STORIES, KEPT (Auto-Save Stories in League Settings): a game's recap
// plays are at hand, unpacked, while its night is one of the recap's last few
// (saveRecapReels.ts); once it isn't they move here, packed - 6 KB a game,
// next to its box score's 17 - and stay on disk till the story is opened. A
// story goes with its box score, or stays its picks' own past seasons
// (phase/pruneOldGames.ts), as a saved replay does.

export const storyRulesOf = (level: KeepLevel) =>
	level === "pro"
		? {
				picks: new Set(g.get("saveStoriesTids") ?? []),
				seasons: g.get("saveStoriesSeasons") ?? {},
				prospectsTop: undefined,
			}
		: {
				picks: new Set(g.get("collegeSaveStoriesTids") ?? []),
				seasons: g.get("collegeSaveStoriesSeasons") ?? {},
				prospectsTop: g.get("collegeSaveStoriesProspects") ?? 10,
			};

const pack = async (
	{ gid, season, day, reel, ratings }: RecapReelRow,
	alone: boolean,
): Promise<GameStoryRow> => ({
	gid,
	season,
	day,
	numPlays: reel.plays.length,
	packed: await compressSerialized(
		JSON.stringify({ reel, ...(ratings ? { ratings } : {}) }),
	),
	...(alone ? { alone: true as const } : {}),
});

// These games' stories kept, the ones the setting picks (their box scores
// saved: they play on them). `alone`: they weren't on their night's recap.
export const keepStories = async (
	rows: readonly RecapReelRow[],
	{ alone = false }: { alone?: boolean } = {},
) => {
	const candidates = rows.filter(
		(row) => !row.year && row.reel.plays.length > 0,
	);
	if (candidates.length === 0) {
		return;
	}
	const now = g.get("season");
	const rules = { pro: storyRulesOf("pro"), college: storyRulesOf("college") };
	if (rules.pro.picks.size === 0 && rules.college.picks.size === 0) {
		return;
	}
	for (const row of candidates) {
		const level = isCollegeGid(row.gid) ? "college" : "pro";
		const { picks, seasons, prospectsTop } = rules[level];
		if (picks.size === 0) {
			continue;
		}
		const game = (await idb.merged.games.get(row.gid)) as KeepGame | undefined;
		if (!game) {
			continue;
		}
		const picked = storyPicksOf(level, picks, game, { alone, prospectsTop });
		if (
			picked.length === 0 ||
			(row.season < now &&
				replayFate(picked, seasons, row.season, now) === "delete")
		) {
			continue;
		}
		await idb.cache.gameStories.put(await pack(row, alone));
	}
};

// A kept story, unpacked: a row as its night's was.
export const storyOf = async (
	gid: number,
): Promise<RecapReelRow | undefined> => {
	const row = await idb.merged.gameStories.get(gid);
	if (!row) {
		return undefined;
	}
	const { reel, ratings } = JSON.parse(await decompressSerialized(row.packed));
	return {
		gid,
		season: row.season,
		day: row.day,
		reel,
		...(ratings ? { ratings } : {}),
	};
};

// A game's recap plays, wherever they are now: its night's, its story kept,
// or else what the plays of the year kept of it.
export const recapRowOf = async (
	gid: number,
): Promise<RecapReelRow | undefined> => {
	const row = await idb.cache.recapReels.get(gid);
	return row && !row.year ? row : ((await storyOf(gid)) ?? row);
};
