import {
	COLLEGE_SAVE_REPLAYS_CONF_TOURNEYS,
	COLLEGE_SAVE_REPLAYS_DRAMATIC,
	COLLEGE_SAVE_REPLAYS_EVENTS,
	COLLEGE_SAVE_REPLAYS_NATIONAL,
	COLLEGE_SAVE_REPLAYS_PROSPECTS,
	COLLEGE_SAVE_REPLAYS_SECOND,
	COLLEGE_SAVE_STORIES_RECAP,
	KEEP_BOX_SCORES_YOUR_TEAM,
	SAVE_REPLAYS_ALL_PLAYOFFS,
	SAVE_REPLAYS_ALL_STAR,
	SAVE_REPLAYS_DRAMATIC,
	SAVE_STORIES_ALL,
} from "./constants.ts";
import { isAllStarGame } from "./specialGames.ts";
import type { CollegeGameKind } from "./collegeTypes.ts";
import type { SaveOldBoxScores } from "./types.ts";

// WHICH OLD GAMES ARE KEPT, as a new season starts (phase/
// newPhaseRegularSeason.ts for the pros, collegeLevel/season.ts for the
// college games): Save Old Box Scores' picks for the box scores, Auto-Save
// Replays' for the replays, each pick for its own number of past seasons if
// it has one. A replay kept keeps its box score with it (it can't be watched
// without one).

export type KeepLevel = "pro" | "college";

// What's read of a stored game (Game, CollegeGame's kind).
export type KeepGame = {
	gid: number;
	season: number;
	noteBool?: 1;
	playoffs?: boolean;
	finals?: boolean;
	clutchPlays?: string[];
	kind?: CollegeGameKind;
	prospectRank?: number;
	teams: { tid: number; playerFeat?: boolean }[];
};

const isTopProspects = (game: KeepGame, top: number | undefined) =>
	top !== undefined &&
	game.prospectRank !== undefined &&
	game.prospectRank <= top;

// Is a game of gameSeason one of the past `past` seasons (this one always)?
// No number: every season.
export const inPastSeasons = (
	gameSeason: number,
	now: number,
	past: number | "all" | undefined,
) => past === undefined || past === "all" || gameSeason >= now - past;

type KindKey = Exclude<
	keyof SaveOldBoxScores,
	"pastSeasons" | "pastSeasonsType" | "tids" | "seasons" | "topProspects"
>;

const hasFeat = (game: KeepGame, your: (tid: number) => boolean) =>
	game.teams.some((t) => t.playerFeat && your(t.tid));

// Each kind of game Save Old Box Scores keeps whole, by level: is the game
// one (for "your": one of the user's team's).
const KIND_TESTS: Record<
	KeepLevel,
	Partial<
		Record<KindKey, (game: KeepGame, your: (tid: number) => boolean) => boolean>
	>
> = {
	pro: {
		note: (game) => !!game.noteBool,
		playoffs: (game) => !!game.playoffs,
		finals: (game) => !!game.finals,
		playerFeat: hasFeat,
		clutchPlays: (game) => (game.clutchPlays?.length ?? 0) > 0,
		allStar: (game) =>
			game.teams.length === 2 &&
			isAllStarGame(game.teams[0]!.tid, game.teams[1]!.tid),
	},
	college: {
		note: (game) => !!game.noteBool,
		confTourney: (game) => game.kind === "confTourney",
		ncaa: (game) => game.kind === "ncaa",
		nit: (game) => game.kind === "nit",
		event: (game) => game.kind === "event",
		playerFeat: hasFeat,
		clutchPlays: (game) => (game.clutchPlays?.length ?? 0) > 0,
	},
};

// Is the box score kept by Save Old Box Scores? isYour(tid, season): the
// user's team (school) that season.
export const boxScoreKept = (
	level: KeepLevel,
	rules: SaveOldBoxScores,
	game: KeepGame,
	now: number,
	isYour: (tid: number, season: number) => boolean,
) => {
	const your = (tid: number) => isYour(tid, game.season);
	const anyYour = () => game.teams.some((t) => your(t.tid));
	const seasons = rules.seasons ?? {};

	if (
		rules.pastSeasonsType &&
		(rules.pastSeasonsType === "all" || anyYour()) &&
		inPastSeasons(game.season, now, rules.pastSeasons)
	) {
		return true;
	}

	const tests = KIND_TESTS[level];
	for (const key of Object.keys(tests) as KindKey[]) {
		const who = rules[key];
		if (!who || !inPastSeasons(game.season, now, seasons[key])) {
			continue;
		}
		const test = tests[key]!;
		if (
			who === "all" ? test(game, () => true) : test(game, your) && anyYour()
		) {
			return true;
		}
	}

	if (
		level === "college" &&
		isTopProspects(game, rules.topProspects) &&
		inPastSeasons(game.season, now, seasons.topProspects)
	) {
		return true;
	}

	for (const tid of rules.tids ?? []) {
		if (!inPastSeasons(game.season, now, seasons[String(tid)])) {
			continue;
		}
		if (
			tid === KEEP_BOX_SCORES_YOUR_TEAM
				? anyYour()
				: game.teams.some((t) => t.tid === tid)
		) {
			return true;
		}
	}

	return false;
};

// Auto-Save Replays' picks a saved replay's game falls under: its teams,
// and the kinds (sentinels, constants.ts). Feats & game winners: a feat or
// a clutch play in it.
export const replayPicksOf = (
	level: KeepLevel,
	picks: ReadonlySet<number>,
	game: KeepGame,
	// (College: Auto-Save Replays' top prospects' count.)
	prospectsTop?: number,
) => {
	const out: number[] = [];
	for (const t of game.teams) {
		if (picks.has(t.tid) && !out.includes(t.tid)) {
			out.push(t.tid);
		}
	}
	const dramatic =
		game.teams.some((t) => t.playerFeat) || (game.clutchPlays?.length ?? 0) > 0;
	const kinds: [number, boolean][] =
		level === "pro"
			? [
					[SAVE_REPLAYS_ALL_PLAYOFFS, !!game.playoffs],
					[
						SAVE_REPLAYS_ALL_STAR,
						game.teams.length === 2 &&
							isAllStarGame(game.teams[0]!.tid, game.teams[1]!.tid),
					],
					[SAVE_REPLAYS_DRAMATIC, dramatic],
				]
			: [
					[COLLEGE_SAVE_REPLAYS_CONF_TOURNEYS, game.kind === "confTourney"],
					[COLLEGE_SAVE_REPLAYS_NATIONAL, game.kind === "ncaa"],
					[COLLEGE_SAVE_REPLAYS_SECOND, game.kind === "nit"],
					[COLLEGE_SAVE_REPLAYS_EVENTS, game.kind === "event"],
					[COLLEGE_SAVE_REPLAYS_DRAMATIC, dramatic],
					[COLLEGE_SAVE_REPLAYS_PROSPECTS, isTopProspects(game, prospectsTop)],
				];
	for (const [pick, matches] of kinds) {
		if (matches && picks.has(pick)) {
			out.push(pick);
		}
	}
	return out;
};

// Auto-Save Stories' picks a game's story falls under: the same, every
// game, and (college) the games on their night's recap.
export const storyPicksOf = (
	level: KeepLevel,
	picks: ReadonlySet<number>,
	game: KeepGame,
	{ alone, prospectsTop }: { alone?: boolean; prospectsTop?: number } = {},
) => {
	const out = replayPicksOf(level, picks, game, prospectsTop);
	if (picks.has(SAVE_STORIES_ALL)) {
		out.push(SAVE_STORIES_ALL);
	}
	if (level === "college" && !alone && picks.has(COLLEGE_SAVE_STORIES_RECAP)) {
		out.push(COLLEGE_SAVE_STORIES_RECAP);
	}
	return out;
};

// A saved replay (or story), by the picks its game falls under: "box" goes with its box
// score (no pick with seasons of its own, or one without: as long as the
// box score), "keep" is kept and keeps its box score, "delete" is past the
// seasons of every pick it falls under.
export const replayFate = (
	picksOfGame: number[],
	seasons: Record<string, number>,
	gameSeason: number,
	now: number,
): "box" | "keep" | "delete" => {
	let most: number | undefined;
	let withBox = false;
	for (const pick of picksOfGame) {
		const past = seasons[String(pick)];
		if (typeof past === "number") {
			most = most === undefined ? past : Math.max(most, past);
		} else {
			withBox = true;
		}
	}
	if (most === undefined) {
		return "box";
	}
	if (inPastSeasons(gameSeason, now, most)) {
		return "keep";
	}
	return withBox ? "box" : "delete";
};

// College Save Old Box Scores in a league from before it had its own:
// College Box Score Seasons Kept (this season included, 0 all), and games
// with notes, as the pros' default.
export const collegeSaveOldBoxScoresOf = (
	value: SaveOldBoxScores | undefined,
	collegeBoxScoreSeasons: number,
): SaveOldBoxScores =>
	value ?? {
		pastSeasons:
			collegeBoxScoreSeasons > 0 ? collegeBoxScoreSeasons - 1 : "all",
		pastSeasonsType: "all",
		note: "all",
	};
