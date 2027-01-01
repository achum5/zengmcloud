import {
	ERROR_MESSAGE_UNDEFINED_SEASON,
	PLAYER,
} from "../../common/constants.ts";
import { helpers } from "../../common/helpers.ts";
import {
	COLLEGE_GID_MIN,
	isCollegeGid,
	isSchoolTid,
	SCHOOL_TID_OFFSET,
	schoolTid,
} from "../../common/college.ts";
import { schoolTeamRow } from "../../common/collegeSchoolRow.ts";
import { collegePlayoffKeyRange } from "../../common/collegePlayoffSeries.ts";
import { idb } from "./index.ts";
import cmp from "./cmp.ts";
import type { FieldPath } from "../core/sync/fieldPaths.ts";
import { changeTracker } from "./changeTracker.ts";
import { roomPid, roomTimeId } from "./roomIds.ts";
import {
	forgetClockGame,
	noteClockGame,
	resetClockGames,
} from "../util/clockGames.ts";
import { loadLog } from "../util/loadLog.ts";
import { env } from "../util/env.ts";
import { foldAway, foldLoaded, mayBeFolded } from "./foldAway.ts";
import { noteUsed } from "./foldedRows.ts";
import { readAgain } from "./interruptedRead.ts";
import { g, local, lock, sim } from "../util/index.ts";
import type {
	AllStars,
	DraftLotteryResult,
	DraftPick,
	DraftPickWithoutKey,
	EventBBGM,
	Game,
	GameAttribute,
	HeadToHead,
	LiveGamePlayByPlay,
	RecapReelRow,
	GameStoryRow,
	FaDayResults,
	Image,
	JerseySkin,
	TradingCard,
	Message,
	MessageWithoutKey,
	Negotiation,
	Player,
	PlayerWithoutKey,
	PlayerFeat,
	PlayerFeatWithoutKey,
	PlayoffSeries,
	SavedTrade,
	ScheduleGame,
	ScheduleGameWithoutKey,
	ScheduledEvent,
	ScheduledEventWithoutKey,
	TeamSeason,
	TeamSeasonWithoutKey,
	TeamStats,
	TeamStatsWithoutKey,
	Team,
	Trade,
	EventBBGMWithoutKey,
	SeasonLeaders,
	SavedTradingBlock,
	NonEmptyArray,
	Awards,
} from "../../common/types.ts";
import type {
	CollegeGame,
	CollegeScheduleGame,
	School,
	SchoolFields,
} from "../../common/collegeTypes.ts";
import type { SocialAccount } from "../../common/socialAccounts.ts";
import type { IDBPDatabase, IDBPTransaction } from "@dumbmatter/idb";
import type { LeagueDB } from "./connectLeague.ts";
import getAll from "../../common/getAll.ts";
import { league } from "../core/index.ts";

export const NUM_SEASON_LEADERS_CACHE = 50;

type Status = "empty" | "error" | "filling" | "full";

// Which rows the flushes started since it was opened wrote or deleted (see
// Cache.mirror).
export type FlushWatch = Map<Store, Set<number | string>>;

// Only these IDB object stores for now. Keep in memory only player info for non-retired players and team info for the current season.
export type Store =
	| "allStars"
	| "awards"
	| "draftLotteryResults"
	| "draftPicks"
	| "events"
	| "gameAttributes"
	| "games"
	| "headToHeads"
	| "liveGamePlayByPlay"
	| "recapReels"
	| "gameStories"
	| "faDayResults"
	| "images"
	| "tradingCards"
	| "socialAccounts"
	| "jerseySkins"
	| "messages"
	| "negotiations"
	| "playerFeats"
	| "players"
	| "playoffSeries"
	| "savedTrades"
	| "savedTradingBlock"
	| "schedule"
	| "scheduledEvents"
	| "seasonLeaders"
	| "teamSeasons"
	| "teamStats"
	| "teams"
	| "trade";
export type Index =
	| "draftPicksBySeason"
	| "draftPicksByTid"
	| "playersByDraftYearRetiredYear"
	| "playersByOwedByTid"
	| "playersByTid"
	| "teamSeasonsBySeasonTid"
	| "teamSeasonsByTidSeason"
	| "teamStatsByPlayoffsTid";

export const STORES: Store[] = [
	"allStars",
	"awards",
	"draftLotteryResults",
	"draftPicks",
	"events",
	"gameAttributes",
	"games",
	"headToHeads",
	"liveGamePlayByPlay",
	"recapReels",
	"gameStories",
	"faDayResults",
	"images",
	"tradingCards",
	"socialAccounts",
	"jerseySkins",
	"messages",
	"negotiations",
	"playerFeats",
	"players",
	"playoffSeries",
	"savedTrades",
	"savedTradingBlock",
	"schedule",
	"scheduledEvents",
	"seasonLeaders",
	"teamSeasons",
	"teamStats",
	"teams",
	"trade",
];
const AUTO_FLUSH_INTERVAL = 4000; // 4 seconds

// See flushIfHeavy: a busy college night's box scores and replays, about 100 MB (174 replays were 91 MB in the DBA, 2026-12-23).
const MAX_HELD_TILL_SAVED = 200;

// A phone reads what it folds up in pieces of this many (foldAway.ts).
const GAMES_AT_A_TIME = 100;
const SCHOOLS_AT_A_TIME = 25;

// SCHOOLS' ROWS (the college level): a school is a row of the pro teams
// store, and its season and its team stats rows of the pro teamSeasons and
// teamStats stores, tid = its school tid (common/college.ts), saved exactly
// as a pro team's. The cache keeps them
// apart from the pro rows, as it keeps college games apart (_collegeGames):
// getAll, getAllByKey and every index read that doesn't name a school tid see
// pro rows only, the way pro code (loops over a season's teams, standings,
// finances) expects, and pro reads don't get slower with 365 schools in the
// store. get, put and delete by rid reach both; an index read whose key names
// a school tid ([season, tid], [tid, season], [playoffs, tid], or a range
// starting at one) reads the schools' rows. getAllSchools and schoolsByKey
// read all of them.
// (teams: getAll, getAllByKey and so numTeams, teamInfoCache and every loop
// over the teams are the pro teams; get by a school tid is the school.)
type SchoolRowStore = "teamSeasons" | "teamStats" | "teams";
const isSchoolRowStore = (store: Store): store is SchoolRowStore =>
	store === "teamSeasons" || store === "teamStats" || store === "teams";

// Where an index's key has the tid.
const INDEX_TID_POS: Partial<Record<Index, number>> = {
	teamSeasonsBySeasonTid: 1,
	teamSeasonsByTidSeason: 0,
	teamStatsByPlayoffsTid: 1,
};

// The schools' copy of an index (in _indexes), and the dirty mark of their
// rows' indexes (in _dirtyIndexes).
const SCHOOL = "@school";
const schoolIndex = (index: Index) => `${index}${SCHOOL}` as Index;
const schoolStore = (store: Store) => `${store}${SCHOOL}` as Store;

// Whether an index key (or the low end of a range) names a school tid.
const keyNamesSchool = (index: Index, key: unknown) => {
	const pos = INDEX_TID_POS[index];
	if (pos === undefined || !Array.isArray(key)) {
		return false;
	}
	const tid = key[pos];
	return typeof tid === "number" && isSchoolTid(tid);
};

// SCHOOL PLAYERS (the college level): a player on a school's roster has its
// school tid (common/college.ts collegeTidOf), as a pro has his team's. The
// cache keeps them with the other players (get, put, getAllByKey and
// merged reads by pid reach them), but pro reads that don't name a school
// leave them out, as pro code expects only teams' players: getAll, and a
// playersByTid range that doesn't start at a school tid ([0, Infinity] is
// the pro teams' players). playersByTid of a school tid is its roster;
// [SCHOOL_TID_OFFSET, Infinity] every school's. getAllSchools reads them,
// getAllWithSchools everyone.

export const NUM_PRIOR_SEASONS_TEAM_SEASONS = 2;

// The league dashboard shows recent events, which can go back to the previous season
export const NUM_PRIOR_SEASONS_EVENTS = 1;

// Hacks to support stringifying/parsing an array containing strings and numbers, including Infinity. Currently used for retiredYear.
const stringifyInfinity = (array: (number | string | boolean)[]) => {
	return JSON.stringify(array);
};
const parseInfinity = (string: string) => {
	return JSON.parse(string).map((val: unknown) =>
		val === null ? Infinity : val,
	);
};
type IndexInfo = {
	name: Index;
	filter?: (a: any) => boolean;
	key: NonEmptyArray<string>;

	// Like in IndexedDB, the key is an array and the row is indexed under each value in it. Only for single field keys.
	multiEntry?: boolean;

	unique?: boolean;

	// The same index in IndexedDB is unique, so a duplicate key would make every flush fail. When this is true, writing a duplicate to the cache throws instead. Not all unique indexes in the cache are like this, because some are only unique because of which rows are in the cache, like teamStatsByPlayoffsTid only having the current season.
	uniqueInDatabase?: boolean;
};

const getIndexKey = (index: IndexInfo, row: any) => {
	if (index.key.length === 1) {
		return row[index.key[0]];
	}

	// Array keys are special, because they need to be stored in a JS object and then recovered
	return stringifyInfinity(
		index.key.map((field) => {
			return field === "draft.year" ? row.draft.year : row[field];
		}),
	);
};

// Keys a row is indexed under in a multiEntry index, which is each unique value in the array, or none if it's missing. IndexedDB also skips duplicate values like this.
const getIndexKeys = (index: IndexInfo, row: any): unknown[] => {
	if (!index.multiEntry) {
		throw new Error(`Index ${index.name} is not multiEntry`);
	}

	const key = getIndexKey(index, row);
	return Array.isArray(key) ? Array.from(new Set(key)) : [];
};

const sameKeys = (a: unknown[], b: unknown[]) => {
	return a.length === b.length && a.every((key, i) => key === b[i]);
};

// AN INDEX'S KEYS IN KEY ORDER, for range reads (_indexGetAll): parsed and
// sorted once per build of the index (_refreshIndexes makes a new values
// object every time, so a build's keys are kept with it) and read by binary
// search, instead of every key parsed and compared on every read - the
// college level's hundreds of schools ask for ranges thousands of times a
// season. How a key is parsed follows the range's own low end, as before
// (an array, a number or a string).
type SortedKey = { keyParsed: unknown; keyString: string };
const sortedKeysByIndex = new WeakMap<
	object,
	Partial<Record<"array" | "number" | "string", SortedKey[]>>
>();
const sortedKeys = (
	values: Record<string, unknown>,
	index: Index,
	min: unknown,
): SortedKey[] => {
	const kind = Array.isArray(min)
		? "array"
		: typeof min === "number"
			? "number"
			: "string";
	let byKind = sortedKeysByIndex.get(values);
	if (!byKind) {
		byKind = {};
		sortedKeysByIndex.set(values, byKind);
	}
	let keys = byKind[kind];
	if (!keys) {
		keys = Object.keys(values).map((keyString) => {
			let keyParsed;

			// Array keys are special, because they need to be stored in a JS object and then recovered
			if (kind === "array") {
				keyParsed = parseInfinity(keyString);
			} else if (kind === "number") {
				keyParsed = Number(keyString);

				if (Number.isNaN(keyParsed)) {
					throw new Error(
						`Was expecting numeric key for index "${index}" but got "${keyString}"`,
					);
				}
			} else {
				keyParsed = keyString;
			}
			return { keyParsed, keyString };
		});
		keys.sort((a, b) => cmp(a.keyParsed, b.keyParsed));
		byKind[kind] = keys;
	}
	return keys;
};

type StoreInfo = {
	pk: string;
	pkType: "number" | "string";
	autoIncrement: boolean;
	getData?: (
		tx: IDBPTransaction<LeagueDB>,
		season: number,
	) => Promise<any[]> | any[];
	indexes?: IndexInfo[];

	// Should be true if we want to fetch data from getData on a new season, even with autoSave disabled. This happens if you use season in getData such that there are objects for future seasons left out of the cache.
	getDataWithAutoSaveDisabled?: boolean;

	// ROWS HELD ONLY TILL THEY'RE SAVED: which of the store's rows leave memory once the database has them. For the ones a season makes thousands of (every college box score, every saved replay), which a page left open kept for as long as it was up - over a gigabyte in a season, and a device in charge of auto play is left open for days - till the browser ended it (out of memory, 12-22). getData never loads them either, so whoever reads one looks here and then on disk, in that order: a row gone from here is on disk by then, but one read from disk first can be saved and let go before the look here.
	heldTillSaved?: (id: number | string) => boolean;
};

export const storeInfos: Record<Store, StoreInfo> = {
	allStars: {
		pk: "season",
		pkType: "number",
		autoIncrement: false,
		// Current season
		getData: (tx, season) => tx.objectStore("allStars").getAll(season),
	},
	awards: {
		pk: "season",
		pkType: "number",
		autoIncrement: false,
	},
	draftLotteryResults: {
		pk: "season",
		pkType: "number",
		autoIncrement: false,
	},
	draftPicks: {
		pk: "dpid",
		pkType: "number",
		autoIncrement: true,
		getData: (tx) => tx.objectStore("draftPicks").getAll(),
		indexes: [
			{
				name: "draftPicksBySeason",
				key: ["season"],
			},
			{
				name: "draftPicksByTid",
				key: ["tid"],
			},
		],
	},
	events: {
		pk: "eid",
		pkType: "number",
		autoIncrement: true,
		// Current season and NUM_PRIOR_SEASONS_EVENTS before it
		getData: (tx, season) => {
			return tx
				.objectStore("events")
				.index("season")
				.getAll(IDBKeyRange.bound(season - NUM_PRIOR_SEASONS_EVENTS, season));
		},
	},
	gameAttributes: {
		pk: "key",
		pkType: "string",
		autoIncrement: false,
		getData: (tx) => tx.objectStore("gameAttributes").getAll(),
	},
	games: {
		pk: "gid",
		pkType: "number",
		autoIncrement: false,
		// Current season's pro games. College games (gids from COLLEGE_GID_MIN,
		// about 6,000 box scores a season) are in the same store and never
		// loaded: the cache only holds the ones not saved yet, apart from the
		// pro ones (see _rowsOf), and pages read them from disk.
		getData: async (tx, season) => {
			const store = tx.objectStore("games");
			// A season's index entries are in gid order, pro before college
			const first = await store.index("season").openKeyCursor(season);
			if (!first || isCollegeGid(first.primaryKey)) {
				return [];
			}
			if (!env.mobile) {
				const games = await getAll(
					store,
					IDBKeyRange.bound(first.primaryKey, COLLEGE_GID_MIN, false, true),
				);
				return games.filter((game) => game.season === season);
			}
			const read = (from: number) =>
				store.getAll(
					IDBKeyRange.bound(from, COLLEGE_GID_MIN, false, true),
					GAMES_AT_A_TIME,
				);
			const games: Game[] = [];
			let some = await read(first.primaryKey);
			while (some.length > 0) {
				// (Folded while the next are read.)
				const next = read(some.at(-1)!.gid + 1);
				games.push(
					...foldLoaded(
						"games",
						some.filter((game) => game.season === season),
					),
				);
				some = await next;
			}
			return games;
		},
		heldTillSaved: (id) => isCollegeGid(Number(id)),
	},
	headToHeads: {
		pk: "season",
		pkType: "number",
		autoIncrement: false,
		// Current season
		getData: (tx, season) => tx.objectStore("headToHeads").getAll(season),
	},
	liveGamePlayByPlay: {
		pk: "gid",
		pkType: "number",
		autoIncrement: false,
		// No getData on purpose: these can be large and numerous, so they must
		// never be bulk-loaded into memory. Reads hit disk directly.
		heldTillSaved: () => true,
	},
	recapReels: {
		pk: "gid",
		pkType: "number",
		autoIncrement: false,
		// Fully loaded: only the last few nights' are kept (saveRecapReels.ts),
		// a couple of MB at most.
		getData: (tx) => tx.objectStore("recapReels").getAll(),
	},
	gameStories: {
		pk: "gid",
		pkType: "number",
		autoIncrement: false,
		// No getData on purpose, as liveGamePlayByPlay: every game's, season
		// after season. Read from disk (game/gameStories.ts).
		heldTillSaved: () => true,
	},
	faDayResults: {
		pk: "key",
		pkType: "string",
		autoIncrement: false,
		// No getData on purpose: read on demand (FA page), written rarely.
	},
	images: {
		pk: "id",
		pkType: "string",
		autoIncrement: false,
		// Fully loaded: galleries filter all images by tagged player/team in
		// memory, and the sync capture path reads written rows back through
		// the cache, so they must live there.
		getData: (tx) => tx.objectStore("images").getAll(),
	},
	socialAccounts: {
		pk: "id",
		pkType: "string",
		autoIncrement: false,
		// Fully loaded, and cheaply: this store holds only customized
		// accounts, so it is a few dozen rows even in a long league. The
		// feed resolves every account on every render, so it cannot afford
		// a database read to find out whether an edit exists.
		getData: (tx) => tx.objectStore("socialAccounts").getAll(),
	},
	tradingCards: {
		pk: "id",
		pkType: "string",
		autoIncrement: false,
		// Fully loaded: every player page filters all cards by pid in memory,
		// and the sync capture path reads written rows back through the cache.
		getData: (tx) => tx.objectStore("tradingCards").getAll(),
	},
	jerseySkins: {
		pk: "id",
		pkType: "string",
		autoIncrement: false,
		// No getData on purpose: each row is a whole picture, read only when a
		// game or the team editor asks for it.
		heldTillSaved: () => true,
	},
	messages: {
		pk: "mid",
		pkType: "number",
		autoIncrement: true,
	},
	negotiations: {
		pk: "pid",
		pkType: "number",
		autoIncrement: false,
		getData: (tx) => tx.objectStore("negotiations").getAll(),
	},
	playerFeats: {
		pk: "fid",
		pkType: "number",
		autoIncrement: true,
	},
	players: {
		pk: "pid",
		pkType: "number",
		autoIncrement: true,
		getData: async (tx) => {
			const store = tx.objectStore("players");
			const byTid = store.index("tid");

			// Non-retired players, schools' rosters too (SCHOOL PLAYERS)
			let players1: Player[];
			if (env.mobile) {
				const read = async (from: number) => {
					const next = await byTid.openKeyCursor(IDBKeyRange.lowerBound(from));
					if (!next) {
						return;
					}
					const to = (next.key as number) + SCHOOLS_AT_A_TIME;
					return {
						players: await byTid.getAll(
							IDBKeyRange.bound(next.key, to, false, true),
						),
						to,
					};
				};
				let some;
				[players1, some] = await Promise.all([
					byTid.getAll(
						IDBKeyRange.bound(PLAYER.UNDRAFTED, SCHOOL_TID_OFFSET, false, true),
					),
					read(SCHOOL_TID_OFFSET),
				]);
				while (some) {
					// (Folded while the next are read.)
					const next = read(some.to);
					players1.push(...foldLoaded("players", some.players));
					some = await next;
				}
			} else {
				players1 = await byTid.getAll(IDBKeyRange.lowerBound(PLAYER.UNDRAFTED));
			}
			const players2 = await store
				.index("tid")
				.getAll(PLAYER.UNDRAFTED_FANTASY_TEMP);
			// The college level's players between schools (collegeLevel/).
			const players3 = foldLoaded(
				"players",
				await byTid.getAll(PLAYER.COLLEGE),
			);
			const players = players1.concat(players2, players3);

			// Retired players who are still owed money by a team that released them. This index only has players who are still owed, see updateOwedByTids.
			const pids = new Set(players.map((p) => p.pid));
			for (const p of await store.index("owedByTids").getAll()) {
				if (!pids.has(p.pid)) {
					players.push(p);
				}
			}

			return players;
		},
		indexes: [
			{
				name: "playersByTid",
				key: ["tid"],
			},
			{
				name: "playersByOwedByTid",
				key: ["owedByTids"],
				multiEntry: true,
			},
			{
				name: "playersByDraftYearRetiredYear",
				key: ["draft.year", "retiredYear"],
			},
		],
	},
	playoffSeries: {
		pk: "season",
		pkType: "number",
		autoIncrement: false,
		// Current season, and the college level's tournaments that season
		// (common/collegePlayoffSeries.ts), played from their rows.
		getData: async (tx, season) => {
			const store = tx.objectStore("playoffSeries");
			const [lo, hi] = collegePlayoffKeyRange(season);
			return [
				...(await store.getAll(season)),
				...(await store.getAll(IDBKeyRange.bound(lo, hi))),
			];
		},
	},
	savedTrades: {
		pk: "hash",
		pkType: "string",
		autoIncrement: false,
		getData: (tx) => tx.objectStore("savedTrades").getAll(),
	},
	savedTradingBlock: {
		pk: "rid",
		pkType: "number",
		autoIncrement: false,
		getData: (tx) => tx.objectStore("savedTradingBlock").getAll(),
	},
	schedule: {
		pk: "gid",
		pkType: "number",
		autoIncrement: true,
		getData: (tx) => tx.objectStore("schedule").getAll(),
	},
	scheduledEvents: {
		pk: "id",
		pkType: "number",
		autoIncrement: true,
		getData: (tx, season) => {
			return tx.objectStore("scheduledEvents").index("season").getAll(season);
		},
		getDataWithAutoSaveDisabled: true,
	},
	seasonLeaders: {
		pk: "season",
		pkType: "number",
		autoIncrement: false,
		// Get enough for any non-retired player
		getData: (tx, season) => {
			return tx
				.objectStore("seasonLeaders")
				.getAll(IDBKeyRange.bound(season - NUM_SEASON_LEADERS_CACHE, Infinity));
		},
	},
	teamSeasons: {
		pk: "rid",
		pkType: "number",
		autoIncrement: true,
		// Past 3 seasons
		getData: (tx, season) => {
			return tx
				.objectStore("teamSeasons")
				.index("season, tid")
				.getAll(
					IDBKeyRange.bound(
						[season - NUM_PRIOR_SEASONS_TEAM_SEASONS],
						[season, ""],
					),
				);
		},
		indexes: [
			{
				name: "teamSeasonsBySeasonTid",
				key: ["season", "tid"],
				unique: true,
				uniqueInDatabase: true,
			},
			{
				name: "teamSeasonsByTidSeason",
				key: ["tid", "season"],
				unique: true,
				uniqueInDatabase: true,
			},
		],
	},
	teamStats: {
		pk: "rid",
		pkType: "number",
		autoIncrement: true,
		// Current season
		getData: (tx, season) => {
			return tx
				.objectStore("teamStats")
				.index("season, tid")
				.getAll(IDBKeyRange.bound([season], [season, ""]));
		},
		indexes: [
			{
				name: "teamStatsByPlayoffsTid",
				key: ["playoffs", "tid"],
				unique: true,
			},
		],
	},
	teams: {
		pk: "tid",
		pkType: "number",
		autoIncrement: false,
		getData: (tx: IDBPTransaction<LeagueDB>) =>
			tx.objectStore("teams").getAll(),
	},
	trade: {
		pk: "rid",
		pkType: "number",
		autoIncrement: false,
		getData: (tx: IDBPTransaction<LeagueDB>) =>
			tx.objectStore("trade").getAll(),
	},
};

const index2store = {} as Record<Index, Store>;
const index2info = {} as Record<Index, IndexInfo>;
for (const [store, { indexes }] of helpers.entries(storeInfos)) {
	if (indexes) {
		for (const index of indexes) {
			index2store[index.name] = store;
			index2info[index.name] = index;
		}
	}
}

// What College History's season loads in place of a store's usual rows
// (fill's collegeHistory).
const COLLEGE_HISTORY_DATA = {
	players: (tx: IDBPTransaction<LeagueDB>) =>
		tx.objectStore("players").index("tid").getAll(PLAYER.COLLEGE_HISTORY),
	games: async () => [],
	schedule: async () => [],
} satisfies Partial<Record<Store, StoreInfo["getData"]>>;

export class StoreAPI<
	Input,
	Output,
	ID extends string | number,
	MyIndex extends Index = never,
> {
	cache: Cache;

	store: Store;

	constructor(cache: Cache, store: Store) {
		this.cache = cache;
		this.store = store;
	}

	get(id: ID): Promise<Output | undefined> {
		if (typeof id !== "number" && typeof id !== "string") {
			throw new Error("Invalid input type");
		}

		return this.cache._get(this.store, id);
	}

	getAll(): Promise<Output[]> {
		return this.cache._getAll(this.store);
	}

	getAllByKey(): Promise<Record<ID, Output>> {
		return this.cache._getAllByKey(this.store);
	}

	// teamSeasons and teamStats: the schools' rows, which getAll and
	// getAllByKey leave out (see SCHOOL in Cache.ts).
	// players: those on schools' rosters (see SCHOOL PLAYERS in Cache.ts).
	getAllSchools(): Promise<Output[]> {
		if (this.store === "players") {
			return this.cache._getPlayers("schools");
		}
		if (!isSchoolRowStore(this.store)) {
			throw new Error(`No school rows in "${this.store}"`);
		}
		return this.cache._getAllSchools(this.store);
	}

	// players: everyone, pros and those on schools' rosters.
	getAllWithSchools(): Promise<Output[]> {
		if (this.store !== "players") {
			throw new Error(`Only players have getAllWithSchools`);
		}
		return this.cache._getPlayers("everyone");
	}

	schoolsByKey(): Promise<Record<ID, Output>> {
		if (!isSchoolRowStore(this.store)) {
			throw new Error(`No school rows in "${this.store}"`);
		}
		return this.cache._schoolsByKey(this.store) as any;
	}

	// Pending deletes are records deleted from the cache, but not yet deleted from IndexedDB. They only exist once the cache is filled, so only call these after awaiting another method, like getAll. Unlike the other methods, these are synchronous, so they can be used while reading from IndexedDB.
	hasPendingDelete(id: ID): boolean {
		return this.cache._deletes[this.store].has(id);
	}

	numPendingDeletes(): number {
		return this.cache._deletes[this.store].size;
	}

	// Not sure how to type key as ID in some methods below
	async indexGet(
		index: MyIndex,
		key: number | string | (number | string | boolean)[],
	): Promise<Output | undefined> {
		const row = await this.cache._indexGet(index, key);
		this._noteRead(row);
		return row;
	}

	async indexGetAll(
		index: MyIndex,
		key: number | string | [any, any] | any[],
	): Promise<Output[]> {
		const rows = await this.cache._indexGetAll(index, key);
		if (changeTracker.takingBases(this.store)) {
			for (const row of rows) {
				this._noteRead(row);
			}
		}
		return rows;
	}

	// Sync: a record an edit reads, as it first saw it (changeTracker).
	_noteRead(row: unknown) {
		if (row !== undefined && changeTracker.takingBases(this.store)) {
			const pk = storeInfos[this.store].pk;
			changeTracker.noteRead(this.store, (row as any)[pk], row);
		}
	}

	add(obj: Input): Promise<ID> {
		return this.cache._add(this.store, obj) as any;
	}

	addAll(objs: Iterable<Input>): Promise<void> {
		return this.cache._addAll(this.store, objs);
	}

	put(obj: Input): Promise<ID> {
		return this.cache._put(this.store, obj) as any;
	}

	putAll(objs: Iterable<Input>): Promise<void> {
		return this.cache._putAll(this.store, objs);
	}

	delete(id: ID): Promise<void> {
		return this.cache._delete(this.store, id);
	}

	clear(): Promise<void> {
		return this.cache._clear(this.store);
	}
}

// The schools (the college level): rows of the teams store on its school
// shelf (see SCHOOL above), read and written by sid. Not a store of its
// own: idb.cache.teams.get(schoolTid(sid)) is the same row.
export class SchoolsAPI {
	cache: Cache;

	constructor(cache: Cache) {
		this.cache = cache;
	}

	get(sid: number): Promise<School | undefined> {
		return this.cache._get("teams", schoolTid(sid));
	}

	getAll(): Promise<School[]> {
		return this.cache._getAllSchools("teams");
	}

	// Kept a whole team row (common/collegeSchoolRow.ts): tid from its sid,
	// did its conference, a pro team's other fields filled in when missing.
	put(s: SchoolFields): Promise<number | string> {
		return this.cache._put("teams", schoolTeamRow(s));
	}

	delete(sid: number): Promise<void> {
		return this.cache._delete("teams", schoolTid(sid));
	}
}

// The number of a new row, the last one's given: one more, or in a shared league
// one that no other device gives at the same moment (roomIds.ts).
const nextId = (store: Store, last: number) => {
	if (changeTracker.isEnabled()) {
		if (store === "events" || store === "playerFeats") {
			return roomTimeId(last);
		}
		if (store === "players") {
			return roomPid(last, changeTracker.advanceLabel() !== undefined);
		}
	}
	return last + 1;
};

class Cache {
	_data: Record<Store, any>;

	// The league database this cache was filled from. Flushes always write here, rather than to whatever idb.league currently is, so a cache can never write into a different league's database.
	_db: IDBPDatabase<LeagueDB> | undefined;

	_deletes: Record<Store, Set<number | string>>;

	_dirty: boolean;

	// Whether there is anything to flush. Check this before showing a "Saving..." status, to prevent UI flicker when there is nothing to save
	get dirty() {
		return this._dirty;
	}

	_dirtyIndexes: Set<Store>;

	// Goes up with every row written, deleted or (re)loaded, whichever store:
	// for work done off the cache's rows that can be reused for as long as
	// nothing has changed (util/liveGameShown.ts).
	writes = 0;

	// College games not saved yet (see getData and heldTillSaved for games).
	// They're rows of the games store, kept apart from its pro rows so that
	// getAll, getAllByKey and every other read of the whole store stay pro
	// games only, the way pro code expects; get, put and delete by gid reach
	// both.
	_collegeGames: Record<number, CollegeGame>;

	// College games to be played: rows of the schedule store (college gids),
	// kept apart from its pro rows the same way, so getAll and clear stay the
	// pro schedule, the way pro code expects. The whole college schedule is
	// loaded with the pro one.
	_collegeSchedule: Record<number, CollegeScheduleGame>;

	// Schools' teamSeasons and teamStats rows (see SCHOOL above), by rid.
	_schoolRows: Record<SchoolRowStore, Record<number, any>>;

	// The rows of a store that hold this primary key (or that this row goes
	// in, when given).
	_rowsOf(
		store: Store,
		id: number | string,
		row?: any,
	): Record<number | string, any> {
		if (store === "games" && isCollegeGid(Number(id))) {
			return this._collegeGames;
		}
		if (store === "schedule" && isCollegeGid(Number(id))) {
			return this._collegeSchedule;
		}
		if (isSchoolRowStore(store)) {
			const schoolRows = this._schoolRows[store];
			if (
				row !== undefined ? isSchoolTid(row.tid) : Object.hasOwn(schoolRows, id)
			) {
				return schoolRows;
			}
		}
		return this._data[store];
	}

	_isSchoolRow(store: Store, row: any) {
		return isSchoolRowStore(store) && row != null && isSchoolTid(row.tid);
	}

	// Every school's row in the cache (see SCHOOL above).
	async _getAllSchools(store: SchoolRowStore): Promise<any[]> {
		await this._waitForStatus("full");
		const rows = Object.values(this._schoolRows[store]);
		this._noteReads(store, rows);
		return rows;
	}

	async _schoolsByKey(store: SchoolRowStore): Promise<Record<number, any>> {
		await this._waitForStatus("full");
		this._noteReads(store, Object.values(this._schoolRows[store]));
		return this._schoolRows[store];
	}

	// College games in memory (the ones not saved yet), by gid.
	async collegeGamesByKey(): Promise<Record<number, CollegeGame>> {
		await this._waitForStatus("full");
		return this._collegeGames;
	}

	// The college games still to be played (schedule rows, see
	// _collegeSchedule).
	async collegeSchedule(): Promise<CollegeScheduleGame[]> {
		await this._waitForStatus("full");
		return Object.values(this._collegeSchedule);
	}

	// Deletes every college game still to be played (a new college season).
	async clearCollegeSchedule() {
		await this._waitForStatus("full");
		for (const gid of Object.keys(this._collegeSchedule)) {
			await this._delete("schedule", Number(gid));
		}
	}

	_dirtyRecords: Record<Store, Set<number | string>>;

	_indexes: Record<Index, any>;

	// For multiEntry indexes, the keys each row was indexed under. Rows are usually mutated in place before being put back in the cache, so this is the only way to tell if a key was removed from a row.
	_multiEntryKeys: Partial<Record<Index, Map<object, unknown[]>>>;

	_maxIds: Record<Store, number>;

	_flushWatches = new Set<FlushWatch>();

	newLeague: boolean;

	_requestInd: number;

	_requestQueue: Map<
		number,
		{
			resolve: () => void;
			// ReturnType rather than number because bbgm-rosters type checks this with Node types
			timeoutID: ReturnType<typeof setTimeout>;
			validStatuses: Status[];
		}
	>;

	_status: Status;

	_season: number | undefined;

	_stopAutoFlush: boolean;

	allStars: StoreAPI<AllStars, AllStars, number>;

	awards: StoreAPI<Awards, Awards, number>;

	draftLotteryResults: StoreAPI<DraftLotteryResult, DraftLotteryResult, number>;

	draftPicks: StoreAPI<
		DraftPickWithoutKey,
		DraftPick,
		number,
		"draftPicksBySeason" | "draftPicksByTid"
	>;

	events: StoreAPI<EventBBGMWithoutKey, EventBBGM, number>;

	gameAttributes: StoreAPI<GameAttribute<any>, GameAttribute<any>, string>;

	games: StoreAPI<Game, Game, number>;

	headToHeads: StoreAPI<HeadToHead, HeadToHead, number>;

	liveGamePlayByPlay: StoreAPI<LiveGamePlayByPlay, LiveGamePlayByPlay, number>;
	recapReels: StoreAPI<RecapReelRow, RecapReelRow, number>;
	gameStories: StoreAPI<GameStoryRow, GameStoryRow, number>;
	faDayResults: StoreAPI<FaDayResults, FaDayResults, string>;
	images: StoreAPI<Image, Image, string>;
	tradingCards: StoreAPI<TradingCard, TradingCard, string>;
	socialAccounts: StoreAPI<SocialAccount, SocialAccount, string>;
	jerseySkins: StoreAPI<JerseySkin, JerseySkin, string>;

	messages: StoreAPI<MessageWithoutKey, Message, number>;

	negotiations: StoreAPI<Negotiation, Negotiation, number>;

	playerFeats: StoreAPI<PlayerFeatWithoutKey, PlayerFeat, number>;

	players: StoreAPI<
		PlayerWithoutKey,
		Player,
		number,
		"playersByDraftYearRetiredYear" | "playersByOwedByTid" | "playersByTid"
	>;

	playoffSeries: StoreAPI<PlayoffSeries, PlayoffSeries, number>;

	savedTrades: StoreAPI<SavedTrade, SavedTrade, string>;

	savedTradingBlock: StoreAPI<SavedTradingBlock, SavedTradingBlock, number>;

	schedule: StoreAPI<ScheduleGameWithoutKey, ScheduleGame, number>;

	scheduledEvents: StoreAPI<ScheduledEventWithoutKey, ScheduledEvent, number>;

	seasonLeaders: StoreAPI<SeasonLeaders, SeasonLeaders, number>;

	teamSeasons: StoreAPI<
		TeamSeasonWithoutKey,
		TeamSeason,
		number,
		"teamSeasonsBySeasonTid" | "teamSeasonsByTidSeason"
	>;

	teamStats: StoreAPI<
		TeamStatsWithoutKey,
		TeamStats,
		number,
		"teamStatsByPlayoffsTid"
	>;

	teams: StoreAPI<Team, Team, number>;

	trade: StoreAPI<Trade, Trade, number>;

	// The teams store's schools' rows, by sid (see SCHOOL above).
	schools: SchoolsAPI;

	constructor() {
		this._status = "empty";
		this._data = {} as Record<Store, any>;
		this._collegeGames = {};
		this._collegeSchedule = {};
		this._schoolRows = { teamSeasons: {}, teamStats: {}, teams: {} };
		this._db = undefined;
		this._deletes = {} as Record<Store, Set<number | string>>;
		this._dirty = false;
		this._dirtyIndexes = new Set();
		this._dirtyRecords = {} as Record<Store, Set<number | string>>;
		this._indexes = {} as Record<Index, any>;
		this._multiEntryKeys = {};
		this._maxIds = {} as Record<Store, number>;
		this.newLeague = false;
		this._requestQueue = new Map();
		this._requestInd = 0;
		this._stopAutoFlush = false;

		this.allStars = new StoreAPI(this, "allStars");
		this.awards = new StoreAPI(this, "awards");
		this.draftLotteryResults = new StoreAPI(this, "draftLotteryResults");
		this.draftPicks = new StoreAPI(this, "draftPicks");
		this.events = new StoreAPI(this, "events");
		this.gameAttributes = new StoreAPI(this, "gameAttributes");
		this.games = new StoreAPI(this, "games");
		this.headToHeads = new StoreAPI(this, "headToHeads");
		this.liveGamePlayByPlay = new StoreAPI(this, "liveGamePlayByPlay");
		this.recapReels = new StoreAPI(this, "recapReels");
		this.gameStories = new StoreAPI(this, "gameStories");
		this.faDayResults = new StoreAPI(this, "faDayResults");
		this.images = new StoreAPI(this, "images");
		this.tradingCards = new StoreAPI(this, "tradingCards");
		this.socialAccounts = new StoreAPI(this, "socialAccounts");
		this.jerseySkins = new StoreAPI(this, "jerseySkins");
		this.messages = new StoreAPI(this, "messages");
		this.negotiations = new StoreAPI(this, "negotiations");
		this.playerFeats = new StoreAPI(this, "playerFeats");
		this.players = new StoreAPI(this, "players");
		this.playoffSeries = new StoreAPI(this, "playoffSeries");
		this.savedTrades = new StoreAPI(this, "savedTrades");
		this.savedTradingBlock = new StoreAPI(this, "savedTradingBlock");
		this.schedule = new StoreAPI(this, "schedule");
		this.scheduledEvents = new StoreAPI(this, "scheduledEvents");
		this.seasonLeaders = new StoreAPI(this, "seasonLeaders");
		this.schools = new SchoolsAPI(this);
		this.teamSeasons = new StoreAPI(this, "teamSeasons");
		this.teamStats = new StoreAPI(this, "teamStats");
		this.teams = new StoreAPI(this, "teams");
		this.trade = new StoreAPI(this, "trade");
	}

	_validateStatus(...validStatuses: Status[]) {
		if (!validStatuses.includes(this._status)) {
			throw new Error(`Invalid cache status "${this._status}"`);
		}
	}

	_waitForStatus(...validStatuses: Status[]): Promise<void> | void {
		if (!validStatuses.includes(this._status)) {
			return new Promise((resolve, reject) => {
				this._requestInd += 1;
				const ind = this._requestInd;

				const timeoutID = setTimeout(() => {
					reject(
						new Error(
							`Timeout while waiting for valid status (${validStatuses.join(
								"/",
							)})`,
						),
					);

					this._requestQueue.delete(ind);
				}, 30000);

				this._requestQueue.set(ind, {
					resolve,
					timeoutID,
					validStatuses,
				});
			});
		}
	}

	_setStatus(status: Status) {
		this._status = status;

		for (const [ind, entry] of this._requestQueue.entries()) {
			if (entry.validStatuses.includes(status)) {
				clearTimeout(entry.timeoutID);
				entry.resolve();

				this._requestQueue.delete(ind);
			}
		}
	}

	// prevRow is the row that was in the cache with the same primary key before row was stored
	_markDirtyIndexes(store: Store, row?: any, prevRow?: any) {
		this.writes += 1;
		const indexes = storeInfos[store].indexes;
		if (!indexes) {
			return;
		}
		if (isSchoolRowStore(store)) {
			if (row === undefined) {
				// A delete: either shelf.
				this._dirtyIndexes.add(store);
				this._dirtyIndexes.add(schoolStore(store));
				return;
			}
			if (this._isSchoolRow(store, row)) {
				// Schools' rows: their own indexes, rebuilt when anything moves.
				if (
					prevRow !== row ||
					indexes.some(
						(index) =>
							this._indexes[schoolIndex(index.name)]?.[
								getIndexKey(index, row)
							] !== row,
					)
				) {
					this._dirtyIndexes.add(schoolStore(store));
				}
				return;
			}
		}
		if (this._dirtyIndexes.has(store)) {
			return;
		}

		if (row) {
			// Indexes reference the previous object, so they need to be rebuilt no matter what the keys are
			if (prevRow !== undefined && prevRow !== row) {
				this._dirtyIndexes.add(store);
				return;
			}

			for (const index of indexes) {
				if (index.multiEntry) {
					const prevKeys = this._multiEntryKeys[index.name]?.get(row) ?? [];
					if (!sameKeys(prevKeys, getIndexKeys(index, row))) {
						this._dirtyIndexes.add(store);

						break;
					}

					continue;
				}

				const key = getIndexKey(index, row);

				if (!index.unique) {
					if (
						!Object.hasOwn(this._indexes[index.name], key) ||
						!this._indexes[index.name][key].includes(row)
					) {
						this._dirtyIndexes.add(store);

						break;
					}
				} else if (this._indexes[index.name][key] !== row) {
					this._dirtyIndexes.add(store);

					break;
				}
			}
		} else {
			this._dirtyIndexes.add(store);
		}
	}

	_refreshIndexes(store: Store, school = false) {
		const storeInfo = storeInfos[store];

		if (school && !isSchoolRowStore(store)) {
			return;
		}

		if (storeInfo.indexes) {
			const rows = Object.values(
				school ? this._schoolRows[store as SchoolRowStore] : this._data[store],
			);
			for (const index of storeInfo.indexes) {
				const values: Record<string, any> = {};
				this._indexes[school ? schoolIndex(index.name) : index.name] = values;

				if (index.multiEntry) {
					const multiEntryKeys = new Map<object, unknown[]>();
					this._multiEntryKeys[index.name] = multiEntryKeys;

					for (const row of rows as object[]) {
						if (index.filter && !index.filter(row)) {
							continue;
						}

						const keys = getIndexKeys(index, row);
						for (const key of keys) {
							values[key as string] ??= [];
							values[key as string].push(row);
						}
						multiEntryKeys.set(row, keys);
					}

					continue;
				}

				for (const row of rows) {
					if (index.filter && !index.filter(row)) {
						continue;
					}

					const key = getIndexKey(index, row);

					if (!index.unique) {
						values[key] ??= [];
						values[key].push(row);
					} else {
						values[key] = row;
					}
				}
			}

			this._dirtyIndexes.delete(school ? schoolStore(store) : store);
		}
	}

	// append is for autoSave false in rare situations
	async _loadStore(
		store: Store,
		transaction: IDBPTransaction<LeagueDB>,
		season: number,
		append: boolean,
		getData = storeInfos[store].getData,
	) {
		const storeInfo = storeInfos[store];
		if (!append) {
			this._deletes[store] = new Set();
			this._dirtyRecords[store] = new Set();
		}

		{
			// No getData implies no need to store any records in cache except new ones
			const data = getData ? await getData(transaction, season) : [];
			this.writes += 1;
			if (!append) {
				this._data[store] = {};
				if (store === "games") {
					this._collegeGames = {};
					resetClockGames();
				}
				if (store === "schedule") {
					this._collegeSchedule = {};
				}
			}

			if (isSchoolRowStore(store) && !append) {
				this._schoolRows[store] = {};
			}

			for (const row of data) {
				const key = row[storeInfo.pk];
				this._rowsOf(store, key, row)[key] = row;
				if (store === "games") {
					noteClockGame(row);
				}
			}

			this._refreshIndexes(store);
			this._refreshIndexes(store, true);
		}

		{
			// Special case for games is due to interaction with schedule (see hack below)
			if (storeInfo.autoIncrement || store === "games") {
				this._maxIds[store] = -1;

				const cursor = await transaction.objectStore(store).openCursor(
					// Pro gids: college games are numbered on their own
					store === "games" || store === "schedule"
						? IDBKeyRange.upperBound(COLLEGE_GID_MIN, true)
						: undefined,
					"prev",
				);
				if (cursor) {
					this._maxIds[store] = cursor.value[storeInfo.pk];
				}
			}
		}
	}

	// Throw away everything held in memory, including the pending write-back
	// queue, without touching the database.
	//
	// For one caller: a multiplayer snapshot restore, which replaces the league
	// database wholesale underneath us. Every row in here describes the league
	// that was just replaced, and every id in _dirtyRecords is a promise to
	// write one of those stale rows back to disk. Filling alone would not be
	// enough - fill() rebuilds _data but a dirty row for a record the new
	// database does not have would survive to the next flush and resurrect it.
	discardForRestore() {
		this._fillHeld = undefined;
		this.writes += 1;
		for (const store of STORES) {
			this._data[store] = {};
			this._deletes[store] = new Set();
			this._dirtyRecords[store] = new Set();
		}
		this._collegeGames = {};
		this._collegeSchedule = {};
		this._schoolRows = { teamSeasons: {}, teamStats: {}, teams: {} };
		this._dirtyIndexes = new Set();
		this._dirty = false;
		this._setStatus("empty");
	}

	// Load database from disk and save in cache, wiping out any prior values in cache.
	// `collegeHistory`: College History's season (collegeLevel/history.ts) -
	// the league's own players, games and schedule left on disk, so the
	// season played sees only its own players (put away between its seasons
	// at PLAYER.COLLEGE_HISTORY) and the league's are never touched.
	async fill(
		season?: number,
		{ collegeHistory = false }: { collegeHistory?: boolean } = {},
	) {
		// (Refilling would throw away what isn't saved: what's in memory stays, rows
		// the refill would have left out included, and the refill is done once it
		// is.)
		if (this.savesWait && this._status === "full") {
			this._fillHeld = { season, collegeHistory };
			return;
		}
		this._validateStatus("empty", "full");
		this._fillHeld = undefined;

		this._setStatus("filling");

		const db = idb.league;

		let season2 = season;

		if (season2 === undefined) {
			try {
				season2 = g.get("season");
			} catch {}
		}

		if (season2 === undefined) {
			const seasonAttr = await db.get("gameAttributes", "season");

			if (seasonAttr) {
				season2 = seasonAttr.value;
			}
		}

		if (season2 === undefined) {
			// Seems that gameAttributes is empty when this happens, possibly due to Chrome inappropriately deleting things?
			throw new Error(ERROR_MESSAGE_UNDEFINED_SEASON);
		}

		if (local.autoSave) {
			this._data = {} as Record<Store, unknown>;
		}

		for (const store of STORES) {
			loadLog(`cache ${store}`);
			const getData = collegeHistory
				? COLLEGE_HISTORY_DATA[store as keyof typeof COLLEGE_HISTORY_DATA]
				: undefined;
			if (local.autoSave) {
				await readAgain(() =>
					this._loadStore(
						store,
						db.transaction([store]),
						season2,
						false,
						getData,
					),
				);
			} else if (storeInfos[store].getDataWithAutoSaveDisabled) {
				await readAgain(() =>
					this._loadStore(
						store,
						db.transaction([store]),
						season2,
						true,
						getData,
					),
				);
			}
		}

		if (local.autoSave) {
			this._dirty = false;
		}

		this._db = db;
		this._setStatus("full");
	}

	_hasPendingWrites() {
		return STORES.some(
			(store) =>
				this._deletes[store].size > 0 || this._dirtyRecords[store].size > 0,
		);
	}

	// Take current contents in database and write to disk
	// WRITES HELD BACK FROM DISK. While a ready-up step this device claimed is
	// running, and until the room has taken its result, nothing in memory is
	// written to the league's database (sync/v2/engine.ts step hold): if the
	// room turns the step down - another device took it over while this one
	// was put away - the database still holds the league as it was before the
	// step, and dropping what's in memory and reading it back puts this
	// device exactly where the room is. Flushes asked for meanwhile do
	// nothing; the hold's end writes it all at once.
	private _writesHeld = false;

	holdWrites() {
		this._writesHeld = true;
	}

	releaseWrites() {
		this._writesHeld = false;
	}

	// AN ONLINE LEAGUE'S CHANGES ARE IN LINE FOR ITS ROOM BEFORE THEY ARE SAVED.
	//
	// The line (sync/outbox.ts) and the league are two databases, so an app that
	// dies between the two writes leaves only the first one done, and only one way
	// round can be put right. In line and not saved, a change is put in the league
	// when it is next opened (settleEarlierRuns in sync/v2/engine.ts). Saved and
	// not in line, it is a game that was played on this device and nowhere else:
	// the league plays it again, and what this one made of it stays here for good.
	// A sim used to be saved as it ended, and only then captured for the room - a
	// second or more on a phone with the college level on - and a save that a
	// league mate's change set off in the middle of a day saved half of it.
	//
	// So a save asked for meanwhile does nothing. The one that counts comes as soon
	// as the changes are queued (sync/afterAction.ts).
	get savesWait() {
		return this._writesHeld || changeTracker.unqueued();
	}

	// A refill asked for while saves wait (a new season's preseason fills the
	// cache for its season), done once they are saved.
	private _fillHeld:
		| { season: number | undefined; collegeHistory: boolean }
		| undefined;

	async fillHeldBack() {
		const held = this._fillHeld;
		if (!held || this.savesWait || this._status !== "full") {
			return;
		}
		if (!(await this.flush()) || this._dirty || this.savesWait) {
			return;
		}
		this._fillHeld = undefined;
		await this.fill(held.season, { collegeHistory: held.collegeHistory });
	}

	// Between the steps of a run that goes on (a long sim's days, auto play's
	// phases): what it has made so far is queued, then saved.
	async flushSoFar() {
		if (this.savesWait && !this._writesHeld) {
			await changeTracker.queueSoFar();
		}
		await this.flush();
		await this.fillHeldBack();
	}

	// The save under way, if there is one.
	private _flushing: Promise<unknown> | undefined;

	// Runs this with nothing being saved, or saved till it's done.
	async whileNotSaving<T>(run: () => Promise<T>): Promise<T> {
		while (this._flushing) {
			await this._flushing.catch(() => {});
		}
		const running = run();
		this._flushing = running;
		try {
			return await running;
		} finally {
			this._flushing = undefined;
		}
	}

	// Says whether all there was to save when it was called is saved.
	//
	// One at a time: a save under way has taken what it writes off the lists of
	// what is owed, so a second one found nothing to do and said that all was
	// saved, with the first still writing. An online league then noted that this
	// device has its own upload (the marker in sync/v2/engine.ts), and an app
	// closed right there never had it: a game it had played itself was still to
	// be played there, for good, with its result everywhere else.
	async flush(storesToCheck = STORES): Promise<boolean> {
		while (this._flushing) {
			// (One that fails puts what it took back: this one takes it.)
			await this._flushing.catch(() => {});
		}
		if (!local.autoSave || this.savesWait) {
			return false;
		}
		const flushing = this._flushNow(storesToCheck);
		this._flushing = flushing;
		try {
			return await flushing;
		} finally {
			this._flushing = undefined;
		}
	}

	private async _flushNow(storesToCheck: Store[]): Promise<boolean> {
		this._validateStatus("full");

		const db = this._db;
		if (db === undefined) {
			throw new Error("Should never happen");
		}

		// Only open transaction on stores with dirty records - code below does nothing unless this._deletes or this._dirtyRecords has something in it
		const stores = storesToCheck.filter(
			(store) =>
				this._deletes[store].size > 0 || this._dirtyRecords[store].size > 0,
		);
		if (stores.length === 0) {
			// storesToCheck might not include every dirty store
			this._dirty = this._hasPendingWrites();

			// Skip making any transaction if possible
			return true;
		}

		const updateLastPlayed = this._dirty;

		// Take the pending writes out of the cache up front, so that writes that happen while waiting for the transaction go into new sets. If the transaction fails, these are merged back in so they will be retried on the next flush.
		const pending = stores.map((store) => {
			const deletes = this._deletes[store];
			const dirtyRecords = this._dirtyRecords[store];
			this._deletes[store] = new Set();
			this._dirtyRecords[store] = new Set();
			for (const watch of this._flushWatches) {
				const rows = watch.get(store) ?? new Set();
				for (const id of [...deletes, ...dirtyRecords]) {
					rows.add(id);
				}
				watch.set(store, rows);
			}
			return { store, deletes, dirtyRecords };
		});

		let tx: IDBPTransaction<LeagueDB, Store[], "readwrite"> | undefined;
		try {
			tx = db.transaction(stores, "readwrite");

			for (const { store, deletes, dirtyRecords } of pending) {
				const objectStore = tx.objectStore(store);
				for (const id of deletes) {
					// This is synchronous to prevent any race condition
					objectStore.delete(id);
				}

				for (const id of dirtyRecords) {
					const record = this._rowsOf(store, id)[id];

					// If record was deleted after being marked as dirty, it will be undefined here
					if (record !== undefined) {
						// This is synchronous to prevent any race condition
						objectStore.put(record);
					}
				}
			}

			await tx.done;
		} catch (error) {
			// If put or delete threw synchronously, the transaction is still active and would commit a partial write
			try {
				tx?.abort();
			} catch {}

			// Deletes are applied before puts, and puts use the current value in the cache, so this is correct even if some of these records were updated or deleted while waiting for the transaction
			for (const { store, deletes, dirtyRecords } of pending) {
				for (const id of deletes) {
					this._deletes[store].add(id);
				}
				for (const id of dirtyRecords) {
					this._dirtyRecords[store].add(id);
				}
			}
			this._dirty = true;

			throw error;
		}

		// Recompute rather than setting to false, because there may be new writes that happened while waiting for the transaction, or dirty stores not in storesToCheck
		this._dirty = this._hasPendingWrites();

		for (const { store, dirtyRecords } of pending) {
			this._letGoSaved(store, dirtyRecords);
		}

		if (updateLastPlayed) {
			// Update lastPlayed
			await league.updateMeta({
				lastPlayed: new Date(),
			});
		}
		return true;
	}

	// These rows are in the database: the ones held only till then (see heldTillSaved) leave memory, unless they've been written again since.
	_letGoSaved(store: Store, ids: Iterable<number | string>) {
		const { heldTillSaved } = storeInfos[store];
		if (!heldTillSaved) {
			return;
		}
		for (const id of ids) {
			if (heldTillSaved(id) && !this._dirtyRecords[store].has(id)) {
				delete this._rowsOf(store, id)[id];
			}
		}
	}

	// Between the days of a long sim, which is otherwise saved when it ends: saved now if it has made this many of the rows held only till then.
	async flushIfHeavy(maxHeld = MAX_HELD_TILL_SAVED) {
		let held = 0;
		for (const store of STORES) {
			const { heldTillSaved } = storeInfos[store];
			if (heldTillSaved) {
				for (const id of this._dirtyRecords[store]) {
					if (heldTillSaved(id)) {
						held += 1;
					}
				}
			}
		}
		if (held > maxHeld) {
			await this.flushSoFar();
		}
	}

	private _ticksUnsent = 0;

	async _autoFlush() {
		if (this._stopAutoFlush) {
			return;
		}

		// Only flush if cache is dirty and nothing is going on
		if (this._dirty) {
			const skipFlush =
				this._status !== "full" ||
				sim.isActive() ||
				lock.get("newPhase") ||
				!!local.autoPlayUntil;

			if (!skipFlush) {
				// (Changes no call is left to send, which nothing could be saved for:
				// sent now.)
				if (changeTracker.unqueued() && !changeTracker.isCapturing()) {
					this._ticksUnsent += 1;
				} else {
					this._ticksUnsent = 0;
				}
				if (this._ticksUnsent > 1) {
					this._ticksUnsent = 0;
					await this.flushSoFar();
				} else {
					await this.flush();
					await this.fillHeldBack();
				}
			}
		}

		void foldAway(this);

		setTimeout(() => {
			void this._autoFlush();
		}, AUTO_FLUSH_INTERVAL);
	}

	startAutoFlush() {
		this._stopAutoFlush = false;
		setTimeout(() => {
			void this._autoFlush();
		}, AUTO_FLUSH_INTERVAL);
	}

	stopAutoFlush() {
		this._stopAutoFlush = true;
	}

	async _get(store: Store, id: number | string): Promise<any> {
		await this._waitForStatus("full");
		const value = this._rowsOf(store, id)[id];
		changeTracker.noteRead(store, id, value);
		if (value) {
			this._noteUsed(store, [value]);
		}
		return value;
	}

	async _getAll(store: Store): Promise<any[]> {
		await this._waitForStatus("full");
		let rows = Object.values(this._data[store]);
		if (store === "players") {
			rows = rows.filter((p: any) => !isSchoolTid(p.tid));
		}
		this._noteReads(store, rows);
		return rows;
	}

	// Players on schools' rosters (SCHOOL PLAYERS above), or everyone.
	async _getPlayers(which: "schools" | "everyone"): Promise<any[]> {
		await this._waitForStatus("full");
		const players = Object.values<any>(this._data.players);
		this._noteUsed("players", players);
		const rows =
			which === "everyone"
				? players
				: players.filter((p: any) => isSchoolTid(p.tid));
		this._noteReads("players", rows);
		return rows;
	}

	async _getAllByKey(store: Store): Promise<Record<number | string, any>> {
		await this._waitForStatus("full");
		this._noteReads(store, Object.values(this._data[store]));
		return this._data[store];
	}

	// Rows handed out, which are not folded up while they may be worked on
	// (foldAway.ts).
	_noteUsed(store: Store, rows: any[]) {
		if (!env.mobile || (store !== "players" && store !== "games")) {
			return;
		}
		for (const row of rows) {
			if (mayBeFolded(store, row)) {
				noteUsed(row);
			}
		}
	}

	// Sync: the records an edit reads, as it first saw them (changeTracker).
	// Only the ones handed out: a read of the pros' players used to note every
	// college player there is as well.
	_noteReads(store: Store, rows: any[]) {
		if (!changeTracker.takingBases(store)) {
			return;
		}
		const pk = storeInfos[store].pk;
		for (const row of rows) {
			changeTracker.noteRead(store, row[pk], row);
		}
	}

	_checkIndexFreshness(index: Index, school = false) {
		const store = index2store[index];

		if (school) {
			if (this._dirtyIndexes.has(schoolStore(store))) {
				this._refreshIndexes(store, true);
			}
			return;
		}

		if (this._dirtyIndexes.has(store)) {
			this._refreshIndexes(store);
		}
	}

	async _indexGet(
		index: Index,
		key: number | string | (number | string | boolean)[],
	): Promise<any> {
		await this._waitForStatus("full");

		const school = keyNamesSchool(index, key);
		this._checkIndexFreshness(index, school);

		// Array keys are special, because they need to be stored in a JS object and then recovered
		const actualKey = Array.isArray(key) ? stringifyInfinity(key) : key;
		const val = this._indexes[school ? schoolIndex(index) : index][actualKey];

		if (Array.isArray(val)) {
			return val[0];
		}

		return val;
	}

	// Key is kind of like IDB key range, except there is no "only" support for compound keys so in that case you have to query like [[2018, 1], [2018, 1]] instead of [2018, 1], otherwise it can't tell if it's an "only" compound key or a min/max range for a numeric key
	async _indexGetAll(
		index: Index,
		key: number | string | [any, any] | any[],
	): Promise<any[]> {
		await this._waitForStatus("full");

		// Schools' rows when the range starts at a school tid (see SCHOOL).
		const school =
			typeof key !== "number" &&
			typeof key !== "string" &&
			keyNamesSchool(index, key[0]);
		this._checkIndexFreshness(index, school);
		const indexName = school ? schoolIndex(index) : index;

		if (typeof key === "number" || typeof key === "string") {
			if (Object.hasOwn(this._indexes[indexName], key)) {
				const val = this._indexes[indexName][key];
				this._noteUsed(index2store[index], Array.isArray(val) ? val : [val]);

				if (!Array.isArray(val)) {
					return [val];
				}

				return val;
			}

			return [];
		}

		const [min, maxAsked] = key;
		// A pro range of tids (one that doesn't start at a school) stops
		// short of the schools' players (see SCHOOL PLAYERS).
		const max =
			index === "playersByTid" &&
			typeof min === "number" &&
			!isSchoolTid(min) &&
			typeof maxAsked === "number" &&
			isSchoolTid(maxAsked)
				? SCHOOL_TID_OFFSET - 1
				: maxAsked;
		// Real IndexedDB returns range queries sorted by index key, and callers
		// rely on it - e.g. writeTeamStats takes `.at(-1)` of a [tid, season-2] →
		// [tid, season] teamSeasons range to get the CURRENT season's row. This
		// in-memory index's keys come in INSERTION order, which usually matches
		// key order (rows enter in primary-key order and pks usually grow with
		// season) but not always: a synced identity reconcile can re-create an
		// old season's row under a fresh high pk, putting its index key AFTER the
		// current season's. Unsorted, that once sent a whole game result (win,
		// streak, revenue) to the PREVIOUS season's row. So the range is read
		// off the index's keys in key order (sortedKeys), found by binary search.
		const values = this._indexes[indexName];
		const keys = sortedKeys(values, index, min);
		let lo = 0;
		let hi = keys.length;
		while (lo < hi) {
			const mid = (lo + hi) >>> 1;
			if (cmp(keys[mid]!.keyParsed, min) < 0) {
				lo = mid + 1;
			} else {
				hi = mid;
			}
		}

		const output: unknown[] = [];
		for (let i = lo; i < keys.length; i++) {
			const { keyParsed, keyString } = keys[i]!;
			if (cmp(keyParsed, max) > 0) {
				break;
			}
			const val = values[keyString];
			if (Array.isArray(val)) {
				for (const row of val) {
					output.push(row);
				}
			} else {
				output.push(val);
			}
		}

		this._noteUsed(index2store[index], output);

		// A row in a multiEntry index can be under several keys in the range
		if (index2info[index].multiEntry) {
			return Array.from(new Set(output));
		}

		return output;
	}

	// Throw if another row already has the same key in an index that is unique in IndexedDB, because otherwise the error would only happen when flushing, and then keep happening on every flush
	_checkUniqueInDatabase(store: Store, obj: any) {
		const { indexes, pk } = storeInfos[store];
		if (!indexes) {
			return;
		}

		const school = this._isSchoolRow(store, obj);
		for (const index of indexes) {
			if (!index.uniqueInDatabase) {
				continue;
			}

			this._checkIndexFreshness(index.name, school);

			const key = getIndexKey(index, obj);
			const existing =
				this._indexes[school ? schoolIndex(index.name) : index.name][key];

			// The getIndexKey check is for a row whose key was changed in place but that hasn't been put back in the cache yet, so it's still indexed under its old key
			if (
				existing !== undefined &&
				existing[pk] !== obj[pk] &&
				getIndexKey(index, existing) === key
			) {
				throw new Error(
					`Duplicate key ${key} in unique index "${index.name}" of "${store}"`,
				);
			}
		}
	}

	// `owed` false: the row is already in the database as it is, and `landed`:
	// it is a league mate's, never a change of this device's own (see mirror).
	_storeObj(
		type: "add" | "put",
		store: Store,
		obj: any,
		{ owed = true, landed = false }: { owed?: boolean; landed?: boolean } = {},
	): Promise<number | string> {
		const pk = storeInfos[store].pk;
		const isNew = !Object.hasOwn(obj, pk);

		if (!isNew) {
			// This only checks primary key against the cache. Checking against IndexedDB would be slow. Alternatively, we could just not allow objects including the primary key with add, but I'm worried that could break something in the current code
			if (type === "add" && this._rowsOf(store, obj[pk])[obj[pk]]) {
				throw new Error(
					`Primary key "${obj[pk]}" already exists in "${store}"`,
				);
			}

			if (
				Object.hasOwn(this._maxIds, store) &&
				obj[pk] > this._maxIds[store] &&
				!((store === "games" || store === "schedule") && isCollegeGid(obj[pk]))
			) {
				this._maxIds[store] = obj[pk];
			}
		} else {
			if (!storeInfos[store].autoIncrement) {
				throw new Error(
					`Primary key field "${pk}" is required for non-autoincrementing store "${store}"`,
				);
			}

			// HACK - special case for schedule store, maxId can come from schedule or games because we can't rely on schedule always being populated
			if (store === "schedule" && this._maxIds.schedule < this._maxIds.games) {
				this._maxIds.schedule = this._maxIds.games;
			}

			this._maxIds[store] = nextId(store, this._maxIds[store]);
			obj[pk] = this._maxIds[store];
		}

		this._checkUniqueInDatabase(store, obj);

		const rows = this._rowsOf(store, obj[pk], obj);
		// A row can't change shelves (a school's row stays a school's).
		const otherRows = this._rowsOf(store, obj[pk]);
		if (otherRows !== rows && Object.hasOwn(otherRows, obj[pk])) {
			throw new Error(
				`Row "${obj[pk]}" of "${store}" can't move between a team and a school`,
			);
		}
		const prevObj = rows[obj[pk]];
		if (!landed) {
			changeTracker.notePut(store, obj[pk], prevObj, obj);
		}
		rows[obj[pk]] = obj;
		if (store === "games") {
			noteClockGame(obj);
		}

		// Need to have the correct type here for IndexedDB
		const idParsed =
			storeInfos[store].pkType === "number"
				? Number.parseInt(obj[pk])
				: obj[pk];

		// A write of this device's own still owed to this row is written
		// after all, with this value: a delete owed would otherwise take away
		// a row the database has, and a put owed is one write either way.
		if (
			owed ||
			this._dirtyRecords[store].has(idParsed) ||
			this._deletes[store].has(idParsed)
		) {
			this._dirtyRecords[store].add(idParsed);

			this._dirty = true;
		}

		this._markDirtyIndexes(store, obj, prevObj);

		if (!landed) {
			changeTracker.record(store, obj[pk], "put", undefined, {
				prev: prevObj,
				next: obj,
				isNew: type === "add" || isNew,
				onDisk: async () => (idb.league as any).get(store, idParsed),
			});
		}

		return obj[pk];
	}

	async _add(store: Store, obj: unknown): Promise<number | string> {
		await this._waitForStatus("full");
		return this._storeObj("add", store, obj);
	}

	async _addAll(store: Store, objs: Iterable<unknown>): Promise<void> {
		await this._waitForStatus("full");
		for (const obj of objs) {
			this._storeObj("add", store, obj);
		}
	}

	async _put(store: Store, obj: unknown): Promise<number | string> {
		await this._waitForStatus("full");
		return this._storeObj("put", store, obj);
	}

	async _putAll(store: Store, objs: Iterable<unknown>): Promise<void> {
		await this._waitForStatus("full");
		for (const obj of objs) {
			this._storeObj("put", store, obj);
		}
	}

	async _delete(store: Store, id: number | string) {
		await this._waitForStatus("full");
		this._deleteRow(store, id);
	}

	// (`owed` and `landed`: see _storeObj.)
	_deleteRow(
		store: Store,
		id: number | string,
		{ owed = true, landed = false }: { owed?: boolean; landed?: boolean } = {},
	) {
		// Snapshot the row BEFORE removing it, so the sync layer can ship an
		// identity-based delete for logically-keyed stores (teamSeasons/teamStats)
		// instead of a raw `rid` that means a different row on another device.
		const rows = this._rowsOf(store, id);
		const deletedRow = rows[id];

		if (Object.hasOwn(rows, id)) {
			delete rows[id];
		}

		// Need to have the correct type here for IndexedDB
		const idParsed =
			storeInfos[store].pkType === "number" && typeof id === "string"
				? Number.parseInt(id)
				: id;
		if (store === "games") {
			forgetClockGame(idParsed as number);
		}

		// (Gone from the database already: an owed put of it finds no row
		// and writes nothing.)
		if (owed) {
			this._deletes[store].add(idParsed);

			this._dirty = true;
		}

		this._markDirtyIndexes(store);

		if (!landed) {
			changeTracker.record(store, id, "delete", deletedRow);
		}
	}

	// Rows another transaction has just written to the database itself (a
	// league mate's version: sync/v2/applyVersion.ts), held here as they are
	// there - not written again by the next flush. A catch-up applies tens of
	// thousands of records; marked dirty, every one of them went to disk twice,
	// the second time in flushes that held up the versions still to apply.
	//
	// They are the room's already, so they are never recorded as this device's
	// own changes, and a change of its own still waiting on one stays, laid
	// over it (changeTracker.land). That row is then owed, as the database has
	// it without ours.
	//
	// `flushes` is what watchFlushes gave before that transaction was opened: a
	// row that a flush wrote since may have gone down after it, as an older
	// copy, so it is owed too. Only such a row: all of them used to be, and the
	// flush that wrote them again was itself running when the next versions
	// were written, which made all of those owed. A catch-up that one small
	// save had overlapped wrote every record twice from there on, each write
	// waiting behind the last (3-6 s at a time on a phone, 2026-12-23).
	async mirror(
		changes: readonly {
			type: "put" | "delete";
			store: string;
			id: number | string;
			value?: unknown;
			// See changeTracker.land.
			fields?: FieldPath[];
		}[],
		flushes: FlushWatch,
	) {
		await this._waitForStatus("full");
		this.unwatchFlushes(flushes);
		for (const change of changes) {
			const store = change.store as Store;
			if (!Object.hasOwn(storeInfos, store)) {
				continue;
			}
			const { id } = change;
			const stands = changeTracker.land(
				store,
				id,
				change,
				this._rowsOf(store, id)[id],
			);
			if (stands.type === "ours") {
				this._storeObj("put", store, stands.value, { landed: true });
				continue;
			}
			const owed = flushes.get(store)?.has(id) ?? false;
			if (stands.type === "gone") {
				this._deleteRow(store, id, { landed: true });
			} else if (change.type === "delete") {
				this._deleteRow(store, id, { owed, landed: true });
			} else {
				this._storeObj("put", store, change.value, { owed, landed: true });
				if (!owed) {
					this._letGoSaved(store, [id]);
				}
			}
		}
	}

	// The rows written or deleted by flushes that start from now on, until it
	// is given to mirror or unwatchFlushes.
	watchFlushes(): FlushWatch {
		const watch: FlushWatch = new Map();
		this._flushWatches.add(watch);
		return watch;
	}

	unwatchFlushes(watch: FlushWatch) {
		this._flushWatches.delete(watch);
	}

	async _clear(store: Store) {
		await this._waitForStatus("full");

		const ids = Object.keys(this._data[store]);
		if (store === "games") {
			ids.push(...Object.keys(this._collegeGames));
			resetClockGames();
		}
		if (isSchoolRowStore(store)) {
			ids.push(...Object.keys(this._schoolRows[store]));
		}
		for (const id of ids) {
			// Snapshot before removal (see _delete) so an identity-keyed row still
			// syncs a safe, identity-based delete.
			const rows = this._rowsOf(store, id);
			const deletedRow = rows[id];

			delete rows[id];

			// Need to have the correct type here for IndexedDB
			const idParsed =
				storeInfos[store].pkType === "number" ? Number.parseInt(id) : id;

			this._deletes[store].add(idParsed);

			changeTracker.record(store, idParsed, "delete", deletedRow);
		}

		this._dirty = true;

		this._markDirtyIndexes(store);
	}
}

export default Cache;
