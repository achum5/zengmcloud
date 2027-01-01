import { recruitmentsFromSchool } from "../../common/collegeRecruitments.ts";
import type { SocialAccount } from "../../common/socialAccounts.ts";
import { unwrap } from "@dumbmatter/idb";
import {
	DEFAULT_PLAY_THROUGH_INJURIES,
	DEFAULT_STADIUM_CAPACITY,
	DEFAULT_TEAM_COLORS,
	DIFFICULTY,
	LEAGUE_DATABASE_VERSION,
	PHASE,
	PLAYER,
} from "../../common/constants.ts";
import { player, season } from "../core/index.ts";
import { idb } from "./index.ts";
import { helpers, logEvent } from "../util/index.ts";
import connectIndexedDB from "./connectIndexedDB.ts";
import { databaseName } from "./leagueDatabase.ts";
import { openConnection, openTransaction } from "./packedStores.ts";
import type {
	DBSchema,
	IDBPDatabase,
	IDBPObjectStore,
	IDBPTransaction,
	StoreNames,
} from "@dumbmatter/idb";
import type {
	DraftLotteryResult,
	AllStars,
	EventBBGM,
	GameAttribute,
	Game,
	Message,
	Negotiation,
	PlayerFeat,
	Player,
	PlayoffSeries,
	ScheduleGame,
	TeamSeason,
	TeamStats,
	Team,
	Trade,
	ScheduledEvent,
	HeadToHead,
	DraftPick,
	SeasonLeaders,
	GameAttributeWithHistory,
	GameAttributesLeagueWithHistory,
	SavedTrade,
	SavedTradingBlock,
	LiveGamePlayByPlay,
	RecapReelRow,
	GameStoryRow,
	FaDayResults,
	Image,
	JerseySkin,
	TradingCard,
	Awards,
} from "../../common/types.ts";
import type {
	CollegeGame,
	LegacyCollegeStatsRow,
	LegacySchoolSeason,
	School,
} from "../../common/collegeTypes.ts";
import getInitialNumGamesConfDivSettings from "../core/season/getInitialNumGamesConfDivSettings.ts";
import { amountToLevel } from "../../common/budgetLevels.ts";
import { orderBy } from "../../common/utils.ts";
import { actualPhase } from "../util/actualPhase.ts";
import { getNumPlayersTradedAwayNormalized } from "../core/player/getNumPlayersTradedAwayNormalized.ts";
import { gameAttributesArrayToObject } from "../../common/gameAttributesArrayToObject.ts";
import { unwrapGameAttribute } from "../../common/unwrapGameAttribute.ts";
import { defaultGameAttributes } from "../../common/defaultGameAttributes.ts";
import { migrate78 } from "./migrations/78/migrate.ts";
import { migrate80 } from "./migrations/80/migrate.ts";
import { migrate81 } from "./migrations/81/migrate.ts";
import { featsOfCollegeBoxScore } from "../core/collegeLevel/feats.ts";
import {
	collegeScheduleOfLegacy,
	isLegacyCollegeGame,
	proGameOfLegacy,
} from "../../common/collegeBox.ts";
import {
	addLegacyCollegeRows,
	isLegacyCollegeStatsRow,
} from "../core/collegeLevel/stats.ts";
import {
	isLegacySchoolSeason,
	legacySchoolSeasonRows,
} from "../core/collegeLevel/seasonRows.ts";
import { loadLog, loadLogCounter } from "../util/loadLog.ts";
import {
	isLegacySchoolLineup,
	moveLegacySchoolLineup,
} from "../../common/collegeLineup.ts";
import {
	COLLEGE_GID_MIN,
	collegeTidOf,
	draftRatingsFromRows,
	isSchoolTid,
	moveLegacyCommittedProspect,
	rowOfCollegeAwards,
	schoolTid,
	scoutedFuzz,
	upgradeLegacyCollegeEvent,
	seasonsWatched,
} from "../../common/college.ts";
import {
	addLegacySchoolHeadToHeads,
	hasLegacySchoolHeadToHead,
} from "../../common/collegeHeadToHead.ts";
import {
	collegePlayoffKeyRange,
	legacyCollegePlayoffRows,
	liveLegacyCollegePlayoffRows,
	orphanCollegePostseasonGids,
} from "../../common/collegePlayoffSeries.ts";
import type { CollegePostseason } from "../../common/collegeTypes.ts";
import {
	isLegacySchool,
	schoolTeamRow,
} from "../../common/collegeSchoolRow.ts";

export interface LeagueDB extends DBSchema {
	allStars: {
		key: number;
		value: AllStars;
	};
	awards: {
		key: number;
		value: Awards;
	};
	draftLotteryResults: {
		key: number;
		value: DraftLotteryResult;
	};
	draftPicks: {
		key: number;
		value: DraftPick;
		autoIncrementKeyPath: "dpid";
	};
	events: {
		key: number;
		value: EventBBGM;
		autoIncrementKeyPath: "eid";
		indexes: {
			dpids: number;
			pids: number;
			season: number;
		};
	};
	gameAttributes: {
		key: string;
		value: GameAttribute<any>;
	};
	// Pro games and, from version 93, college games (school tids, gids from
	// COLLEGE_GID_MIN - common/college.ts).
	games: {
		key: number;
		value: Game;
		indexes: {
			noteBool: 1;
			season: number;
			// A school's games (its schedule page) and a night's college games.
			"won.tid, season": [number, number];
			"lost.tid, season": [number, number];
			"season, day": [number, number];
		};
	};
	headToHeads: {
		key: number;
		value: HeadToHead;
	};
	// Saved play-by-play of live-simmed games, so they can be re-watched later
	// (keyed by gid). Synced like any other store, so every device in a room can
	// rewatch a live game.
	liveGamePlayByPlay: {
		key: number;
		value: LiveGamePlayByPlay;
	};
	// Each recent game's recap plays, for the Nightly Recap (keyed by gid, the
	// last few nights only). Synced like any other store.
	recapReels: {
		key: number;
		value: RecapReelRow;
	};
	// Games' stories, kept past their nights (Auto-Save Stories, keyed by gid -
	// see core/game/gameStories.ts). Synced like any other store.
	gameStories: {
		key: number;
		value: GameStoryRow;
		indexes: {
			"season, day": [number, number];
		};
	};
	// Transparent results of multiplayer free-agency board days (keyed by
	// `${season}-${daysLeft}`). Synced like any other store.
	faDayResults: {
		key: string;
		value: FaDayResults;
	};
	// User-attached player/team images (uploaded to imgbb, referenced by URL).
	// Keyed by a client-generated UUID so images added independently on
	// different synced devices never collide. Synced like any other store.
	images: {
		key: string;
		value: Image;
	};
	// AI-generated trading cards (images hosted externally, referenced by URL).
	// Keyed by a client-generated UUID so cards made independently on different
	// synced devices never collide. Synced like any other store.
	tradingCards: {
		key: string;
		value: TradingCard;
	};
	// Customized social-media accounts. Sparse ON PURPOSE: every player and
	// team already has an implicit account derived from the league, so this
	// holds only edits, removals and hand-made accounts. See socialAccounts.ts
	// for why five hundred rows of "this player is a player" would be a
	// checkpoint problem rather than a convenience.
	socialAccounts: {
		key: string;
		value: SocialAccount;
	};
	// Teams' uniforms for the 3D live game, as pictures (see JerseySkin).
	// Keyed by a hash of the picture. Synced like any other store.
	jerseySkins: {
		key: string;
		value: JerseySkin;
	};
	messages: {
		key: number;
		value: Message;
		autoIncrementKeyPath: "mid";
	};
	negotiations: {
		key: number;
		value: Negotiation;
	};
	playerFeats: {
		key: number;
		value: PlayerFeat;
		autoIncrementKeyPath: "fid";
	};
	players: {
		key: number;
		value: Player;
		autoIncrementKeyPath: "pid";
		indexes: {
			"draft.year, retiredYear": [number, number];
			hof: 1;
			// In the College Hall of Fame (collegeLevel/hallOfFame.ts).
			collegeHof: 1;
			// College players who retired without reaching the pros: the
			// season each dies (collegeLevel/deaths.ts). Only they have it.
			"school.deathYear": number;
			"school.year0": number;
			noteBool: 1;
			owedByTids: number;
			srID: string;
			statsTids: number;
			tid: number;
			watch: 1;
		};
	};
	playoffSeries: {
		key: number;
		value: PlayoffSeries;
	};
	savedTrades: {
		key: string;
		value: SavedTrade;
	};
	savedTradingBlock: {
		key: 0;
		value: SavedTradingBlock;
	};
	schedule: {
		key: number;
		value: ScheduleGame;
		autoIncrementKeyPath: "gid";
	};
	scheduledEvents: {
		key: number;
		value: ScheduledEvent;
		autoIncrementKeyPath: "id";
		indexes: {
			season: number;
		};
	};
	seasonLeaders: {
		key: number;
		value: SeasonLeaders;
	};
	teamSeasons: {
		key: number;
		value: TeamSeason;
		autoIncrementKeyPath: "rid";
		indexes: {
			"season, tid": [number, number];
			"tid, season": [number, number];
			noteBool: 1;
		};
	};
	teamStats: {
		key: number;
		value: TeamStats;
		autoIncrementKeyPath: "rid";
		indexes: {
			"season, tid": [number, number];
			tid: number;
		};
	};
	teams: {
		key: number;
		value: Team;
	};
	trade: {
		key: 0;
		value: Trade;
	};
}

export type LeagueDBStoreNames = StoreNames<LeagueDB>;

export type VersionChangeTransaction = IDBPTransaction<
	LeagueDB,
	LeagueDBStoreNames[],
	"versionchange"
>;

// I did it this way (with the raw IDB API) because I was afraid it would read all players into memory before getting
// the stats and writing them back to the database. Promises/async/await would help, but Firefox before 60 does not like
// that.
const upgrade29 = (tx: IDBTransaction) => {
	let lastCentury = 0; // Iterate over players

	tx.objectStore("players").openCursor().onsuccess = (event: any) => {
		const cursor = event.target.result;

		if (cursor) {
			const p = cursor.value;

			if (!Array.isArray(p.relatives)) {
				p.relatives = [];
			}

			// This can be really slow, so need some UI for progress
			const century = Math.floor(p.draft.year / 100);

			if (century > lastCentury) {
				const text = `Upgrading players drafted in the ${century}00s...`;
				logEvent({
					type: "upgrade",
					text,
					saveToDb: false,
				});
				console.log(text);
				lastCentury = century;
			}

			tx
				.objectStore("playerStats")
				.index("pid, season, tid")
				.getAll(IDBKeyRange.bound([p.pid], [p.pid, ""])).onsuccess = (
				event2: any,
			) => {
				// Index brings them back maybe out of order
				p.stats = orderBy(event2.target.result as any[], [
					"season",
					"playoffs",
					"psid",
				]);
				cursor.update(p);
				cursor.continue();
			};
		} else {
			// This seems to trigger a memory leak in Chrome, so leave playerStats behind...
			// tx.db.deleteObjectStore("playerStats");
		}
	};
};

const upgrade31 = (tx: IDBTransaction) => {
	tx.objectStore("gameAttributes").get("season").onsuccess = (event: any) => {
		if (event.target.result === undefined) {
			throw new Error("Missing season in gameAttributes during upgrade");
		}

		const season = event.target.result.value;

		if (typeof season !== "number") {
			throw new Error("Invalid season in gameAttributes during upgrade");
		}

		tx.objectStore("gameAttributes").get("phase").onsuccess = (event2: any) => {
			if (event2.target.result === undefined) {
				throw new Error("Missing phase in gameAttributes during upgrade");
			}

			const phase = event2.target.result.value;

			if (typeof phase !== "number") {
				throw new Error("Invalid phase in gameAttributes during upgrade");
			}

			tx.objectStore("draftOrder").get(0).onsuccess = (event3: any) => {
				if (event3.target.result === undefined) {
					throw new Error(
						"Missing draftOrder in gameAttributes during upgrade",
					);
				}

				const draftOrder = event3.target.result.draftOrder;

				if (!Array.isArray(draftOrder)) {
					throw new Error(
						"Invalid draftOrder in gameAttributes during upgrade",
					);
				}

				tx.objectStore("draftPicks").openCursor().onsuccess = (event4: any) => {
					const cursor = event4.target.result;

					if (cursor) {
						const dp = cursor.value;
						dp.pick = 0;
						cursor.update(dp);
						cursor.continue();
					} else {
						for (const dp2 of draftOrder) {
							if (phase === PHASE.FANTASY_DRAFT) {
								dp2.season = "fantasy";
							} else {
								dp2.season = season;
							}

							tx.objectStore("draftPicks").put(dp2);
						}
					}
				};
			};
		};
	};
};

const upgrade33 = (transaction: VersionChangeTransaction) => {
	const tx = unwrap(transaction);
	tx.objectStore("gameAttributes").get("season").onsuccess = (event: any) => {
		if (event.target.result === undefined) {
			throw new Error("Missing season in gameAttributes during upgrade");
		}

		const season = event.target.result.value;

		if (typeof season !== "number") {
			throw new Error("Invalid season in gameAttributes during upgrade");
		}

		tx.objectStore("gameAttributes").get("phase").onsuccess = async (
			event2: any,
		) => {
			if (event2.target.result === undefined) {
				throw new Error("Missing phase in gameAttributes during upgrade");
			}

			const phase = event2.target.result.value;

			if (typeof phase !== "number") {
				throw new Error("Invalid phase in gameAttributes during upgrade");
			}

			const offset = phase >= PHASE.RESIGN_PLAYERS ? 1 : 0;
			for await (const cursor of transaction.objectStore("players")) {
				const p = cursor.value;
				if (p.tid === PLAYER.UNDRAFTED) {
					const draftYear = season + offset;

					if (p.ratings[0].season !== draftYear || p.draft.year !== draftYear) {
						p.ratings[0].season = draftYear;
						p.draft.year = draftYear;
						await cursor.update(p);
					}
				} else if (p.tid === PLAYER.UNDRAFTED_2) {
					p.tid = PLAYER.UNDRAFTED;
					p.ratings[0].season = season + 1 + offset;
					p.draft.year = p.ratings[0].season;
					await cursor.update(p);
				} else if (p.tid === PLAYER.UNDRAFTED_3) {
					p.tid = PLAYER.UNDRAFTED;
					p.ratings[0].season = season + 2 + offset;
					p.draft.year = p.ratings[0].season;
					await cursor.update(p);
				}
			}
		};
	};
};

const upgrade38 = (transaction: VersionChangeTransaction) => {
	const tx = unwrap(transaction);
	const scheduleStore = tx.objectStore("schedule");
	scheduleStore.getAll().onsuccess = (event: any) => {
		const schedule = event.target.result;

		const updated = season.addDaysToSchedule(schedule);

		scheduleStore.clear().onsuccess = () => {
			for (const game of updated) {
				scheduleStore.put(game);
			}
		};
	};
};

const upgrade45 = (transaction: VersionChangeTransaction) => {
	const tx = unwrap(transaction);

	const gameAttributesStore = tx.objectStore("gameAttributes");

	gameAttributesStore.getAll().onsuccess = (event: any) => {
		const gameAttributes = gameAttributesArrayToObject(event.target.result);

		const settings = {
			divs: unwrapGameAttribute(gameAttributes, "divs"),
			numGames: gameAttributes.numGames,
			numGamesConf: defaultGameAttributes.numGamesConf,
			numGamesDiv: defaultGameAttributes.numGamesDiv,
		};

		tx.objectStore("teams").getAll().onsuccess = (event2: any) => {
			const teams = event2.target.result;

			let numGamesDiv = null;
			let numGamesConf = null;

			try {
				const response = getInitialNumGamesConfDivSettings(teams, settings);
				numGamesDiv = response.numGamesDiv;
				numGamesConf = response.numGamesConf;
			} catch (error) {
				console.error(error);
			}

			gameAttributesStore.put({
				key: "numGamesDiv",
				value: numGamesDiv,
			});

			gameAttributesStore.put({
				key: "numGamesConf",
				value: numGamesConf,
			});
		};
	};
};

export const colaUpdate = (t: Team) => {
	const cola = (t as any).cola as number | undefined;
	if (cola !== undefined) {
		const colaOptOut = (t as any).colaOptOut as boolean | undefined;
		if (t.tid === 27) {
			console.log();
		}
		t.draftLottery = {
			type: "cola",
			chances: cola,
		};
		if (colaOptOut) {
			t.draftLottery.optOut = true;
		}
		delete (t as any).cola;
		delete (t as any).colaOptOut;
		return true;
	}
	return false;
};

export const upgradeGamesVersion65 = async ({
	transaction,
	stopIfTooMany,
	lid,
}: {
	transaction: IDBPTransaction<
		LeagueDB,
		("games" | "playerFeats" | "playoffSeries")[],
		"readwrite"
	>;
	stopIfTooMany: boolean;
	lid: number;
}) => {
	const gamesStore = transaction.objectStore("games");

	// cursor is null if there are no saved box scores. Using IDBObjectStore.count() is slower if there are a lot of games
	const cursor = await gamesStore.openKeyCursor();
	if (!cursor) {
		return;
	}

	const LIMIT_PLAYOFF_SERIES = 1000;
	const LIMIT_PLAYER_FEATS = 10000;

	const tooMany = () => {
		logEvent({
			type: "error",
			text: `<div class="mt-2">League upgrade is taking too long, so skipping some stuff doesn't matter unless you want to save box scores from finals games or games with statistical feats.</div><div class="mt-2">If you want to finish the upgrade and use those features, <a href="/l/${lid}/upgrade65">click here</a>.</div>`,
			saveToDb: false,
			persistent: true,
		});
	};

	// Add finals to game objects
	let countPlayoffSeries = 0;
	for await (const { value: playoffSeries } of transaction.objectStore(
		"playoffSeries",
	)) {
		if (stopIfTooMany) {
			countPlayoffSeries += 1;
			if (countPlayoffSeries >= LIMIT_PLAYOFF_SERIES) {
				tooMany();
				return;
			}
		}

		const lastRound = playoffSeries.series.at(-1);

		// Finals is the only one where there is only one series in the round
		const finalsSeries = lastRound?.[0];
		if (finalsSeries) {
			const gids = finalsSeries.gids;
			if (gids) {
				for (const gid of gids) {
					const game = await gamesStore.get(gid);
					if (game && !game.finals) {
						game.finals = true;
						await gamesStore.put(game);
					}
				}
			}
		}
	}

	// Add playerFeat to game objects
	let countPlayerFeats = 0;
	for await (const { value: feat } of transaction.objectStore("playerFeats")) {
		if (stopIfTooMany) {
			countPlayerFeats += 1;
			if (countPlayerFeats >= LIMIT_PLAYER_FEATS) {
				tooMany();
				return;
			}
		}

		const game = await gamesStore.get(feat.gid);
		if (game) {
			let updated;
			for (const t of game.teams) {
				if (t.tid === feat.tid && !t.playerFeat) {
					t.playerFeat = true;
					updated = true;
				}
			}

			if (updated) {
				await gamesStore.put(game);
			}
		}
	}
};

/**
 * Create a new league database with the latest structure.
 *
 * @param {Object} event Event from onupgradeneeded, with oldVersion 0.
 * @param {number} lid Integer league ID number for new league.
 */
const create = (db: IDBPDatabase<LeagueDB>) => {
	// rid ("row id") is used as the keyPath for objects without an innate unique identifier
	db.createObjectStore("awards", {
		keyPath: "season",
	});
	db.createObjectStore("draftPicks", {
		keyPath: "dpid",
		autoIncrement: true,
	});
	const eventStore = db.createObjectStore("events", {
		keyPath: "eid",
		autoIncrement: true,
	});
	db.createObjectStore("gameAttributes", {
		keyPath: "key",
	});
	const gameStore = db.createObjectStore("games", {
		keyPath: "gid",
	});
	createCollegeGamesIndexes(gameStore);
	db.createObjectStore("headToHeads", {
		keyPath: "season",
	});
	db.createObjectStore("messages", {
		keyPath: "mid",
		autoIncrement: true,
	});
	db.createObjectStore("negotiations", {
		keyPath: "pid",
	});
	db.createObjectStore("playerFeats", {
		keyPath: "fid",
		autoIncrement: true,
	});
	const playerStore = db.createObjectStore("players", {
		keyPath: "pid",
		autoIncrement: true,
	});
	db.createObjectStore("playoffSeries", {
		keyPath: "season",
	});
	db.createObjectStore("schedule", {
		keyPath: "gid",
		autoIncrement: true,
	});
	db.createObjectStore("seasonLeaders", {
		keyPath: "season",
	});
	const teamSeasonsStore = db.createObjectStore("teamSeasons", {
		keyPath: "rid",
		autoIncrement: true,
	});
	const teamStatsStore = db.createObjectStore("teamStats", {
		keyPath: "rid",
		autoIncrement: true,
	});
	db.createObjectStore("teams", {
		keyPath: "tid",
	});
	db.createObjectStore("trade", {
		keyPath: "rid",
	});
	db.createObjectStore("draftLotteryResults", {
		keyPath: "season",
	});
	db.createObjectStore("allStars", {
		keyPath: "season",
	});
	eventStore.createIndex("season", "season");
	eventStore.createIndex("pids", "pids", {
		multiEntry: true,
	});
	eventStore.createIndex("dpids", "dpids", {
		multiEntry: true,
	});
	gameStore.createIndex("noteBool", "noteBool");
	gameStore.createIndex("season", "season");
	playerStore.createIndex("draft.year, retiredYear", [
		"draft.year",
		"retiredYear",
	]);
	playerStore.createIndex("statsTids", "statsTids", {
		multiEntry: true,
	});
	playerStore.createIndex("tid", "tid");
	playerStore.createIndex("hof", "hof");
	playerStore.createIndex("collegeHof", "collegeHof");
	playerStore.createIndex("noteBool", "noteBool");
	playerStore.createIndex("srID", "srID");
	playerStore.createIndex("watch", "watch");
	createOwedByTidsIndex(playerStore);
	playerStore.createIndex("school.deathYear", "school.deathYear");
	createSchoolYear0Index(playerStore);
	teamSeasonsStore.createIndex("season, tid", ["season", "tid"], {
		unique: true,
	});
	teamSeasonsStore.createIndex("tid, season", ["tid", "season"], {
		unique: true,
	});
	teamSeasonsStore.createIndex("noteBool", "noteBool");
	teamStatsStore.createIndex("season, tid", ["season", "tid"]);
	teamStatsStore.createIndex("tid", "tid");

	const scheduledEventsStore = db.createObjectStore("scheduledEvents", {
		keyPath: "id",
		autoIncrement: true,
	});
	scheduledEventsStore.createIndex("season", "season");

	db.createObjectStore("savedTrades", {
		keyPath: "hash",
	});

	db.createObjectStore("savedTradingBlock", {
		keyPath: "rid",
	});

	db.createObjectStore("liveGamePlayByPlay", {
		keyPath: "gid",
	});

	db.createObjectStore("faDayResults", {
		keyPath: "key",
	});

	db.createObjectStore("images", {
		keyPath: "id",
	});

	db.createObjectStore("tradingCards", {
		keyPath: "id",
	});

	db.createObjectStore("socialAccounts", {
		keyPath: "id",
	});

	db.createObjectStore("jerseySkins", {
		keyPath: "id",
	});

	db.createObjectStore("recapReels", {
		keyPath: "gid",
	});

	createGameStories(db);
};

const createGameStories = (db: IDBPDatabase<LeagueDB>) => {
	db.createObjectStore("gameStories", {
		keyPath: "gid",
	}).createIndex("season, day", ["season", "day"]);
};

// A school's games (its schedule page): the ones it won and the ones it
// lost, by the school's tid (college games are saved as pro games).
const createSchoolGamesIndexes = (
	store: IDBPObjectStore<LeagueDB, any, "games", "versionchange">,
) => {
	store.createIndex("won.tid, season", ["won.tid", "season"], {
		unique: false,
	});
	store.createIndex("lost.tid, season", ["lost.tid", "season"], {
		unique: false,
	});
};

// A night's games league-wide (the college Daily Schedule and the ticker).
const createCollegeDayIndex = (
	store: IDBPObjectStore<LeagueDB, any, "games", "versionchange">,
) => {
	store.createIndex("season, day", ["season", "day"], { unique: false });
};

// The games store's indexes for college games (version 93).
const createCollegeGamesIndexes = (
	store: IDBPObjectStore<LeagueDB, any, "games", "versionchange">,
) => {
	createSchoolGamesIndexes(store);
	createCollegeDayIndex(store);
};

// Notes on a school's season and on a college game (the Notes page), as the
// pro teamSeasons and games stores have.
const createCollegeNoteIndexes = (
	schoolSeasons: IDBPObjectStore<LeagueDB, any, any, "versionchange">,
	collegeGames: IDBPObjectStore<LeagueDB, any, "games", "versionchange">,
) => {
	schoolSeasons.createIndex("noteBool" as never, "noteBool");
	collegeGames.createIndex("noteBool", "noteBool");
};

// (The college level has no stores of its own: college games are in the
// games store, version 93; schools' seasons in teamSeasons and teamStats,
// version 94; the college schedule in the schedule store, version 95;
// college awards in the awards store, version 96; schools in the teams
// store, version 102; college feats in playerFeats, version 106.)

// College feats' own store, versions 83-103 (now rows of playerFeats).
export const LEGACY_COLLEGE_FEATS = "collegeFeats";

// The schools' own store of versions 83-101 (keyed by sid; now rows of the
// teams store, common/collegeSchoolRow.ts).
export const LEGACY_SCHOOLS = "schools";
const legacySchoolsStore = (transaction: any) =>
	transaction.objectStore(LEGACY_SCHOOLS) as IDBPObjectStore<
		LeagueDB,
		any,
		"teams",
		"versionchange"
	>;

// Players who played (or will play) college ball, by freshman season.
const createSchoolYear0Index = (
	playerStore: IDBPObjectStore<LeagueDB, any, "players", "versionchange">,
) => {
	playerStore.createIndex("school.year0", "school.year0");
};

// Only players who are still owed money by a team that released them have owedByTids, so this index is only those, which is what payroll needs
const createOwedByTidsIndex = (
	playerStore: IDBPObjectStore<LeagueDB, any, "players", "versionchange">,
) => {
	playerStore.createIndex("owedByTids", "owedByTids", {
		multiEntry: true,
	});
};

// The college games store of versions 83-92 (now the games store).
export const LEGACY_COLLEGE_GAMES = "collegeGames";
// The college schedule's own store until version 95.
export const LEGACY_COLLEGE_SCHEDULE = "collegeSchedule";
// College awards' own store, versions 88-95.
export const LEGACY_COLLEGE_AWARDS = "collegeAwards";

// The schools' seasons store of versions 83-93 (now teamSeasons and
// teamStats rows).
export const LEGACY_SCHOOL_SEASONS = "schoolSeasons";
const legacyCollegeGamesStore = (transaction: any) =>
	transaction.objectStore(LEGACY_COLLEGE_GAMES) as IDBPObjectStore<
		LeagueDB,
		any,
		"games",
		"versionchange"
	>;

const migrate = async ({
	db,
	lid,
	oldVersion,
	transaction,
}: {
	db: IDBPDatabase<LeagueDB>;
	lid: number;
	oldVersion: number;
	transaction: VersionChangeTransaction;
}) => {
	console.log(db, lid, oldVersion, transaction);
	let upgradeMsg = `Upgrading league${lid} database from version ${oldVersion} to version ${db.version}.`;
	let slowUpgradeCalled = false;

	const slowUpgrade = () => {
		if (slowUpgradeCalled) {
			return;
		}

		slowUpgradeCalled = true;
		upgradeMsg += " For large leagues, this can take several minutes or more.";
		console.log(upgradeMsg);
		logEvent({
			type: "upgrade",
			text: upgradeMsg,
			saveToDb: false,
		});
	};

	if (__SPORT === "basketball" || __SPORT === "football") {
		if (oldVersion < 16) {
			throw new Error(`League is too old to upgrade (version ${oldVersion})`);
		}

		if (oldVersion < 17) {
			const teamSeasonsStore = db.createObjectStore("teamSeasons", {
				keyPath: "rid",
				autoIncrement: true,
			});
			const teamStatsStore = db.createObjectStore("teamStats", {
				keyPath: "rid",
				autoIncrement: true,
			});
			teamSeasonsStore.createIndex("tid, season", ["tid", "season"], {
				unique: true,
			});
			teamSeasonsStore.createIndex("season, tid", ["season", "tid"], {
				unique: true,
			});
			teamStatsStore.createIndex("tid", "tid");
			teamStatsStore.createIndex("season, tid", ["season", "tid"]);

			for await (const cursor of transaction.objectStore("teams")) {
				const t = cursor.value;
				for (const teamStats of (t as any).stats) {
					teamStats.tid = t.tid;

					if (!Object.hasOwn(teamStats, "ba")) {
						teamStats.ba = 0;
					}

					teamStatsStore.add(teamStats);
				}

				for (const teamSeason of (t as any).seasons) {
					teamSeason.tid = t.tid;
					teamSeasonsStore.add(teamSeason);
				}

				delete (t as any).stats;
				delete (t as any).seasons;
				await cursor.update(t);
			}
		}

		if (oldVersion < 18) {
			// This used to upgrade team logos to the new ones, but Firefox
		}

		if (oldVersion < 19) {
			// Split old single string p.name into two names
			for await (const cursor of transaction.objectStore("players")) {
				const p = cursor.value;
				if ((p as any).name) {
					const bothNames = (p as any).name.split(" ");
					p.firstName = bothNames[0];
					p.lastName = bothNames[1];
					delete (p as any).name;

					await cursor.update(p);
				}
			}
		}

		if (oldVersion < 20) {
			// New best records format in awards
			for await (const cursor of transaction.objectStore("awards")) {
				const a = cursor.value as any;
				if (a.bre && a.brw) {
					a.bestRecordConfs = [a.bre, a.brw];
					a.bestRecord = a.bre.won >= a.brw.won ? a.bre : a.brw;
					delete a.bre;
					delete a.brw;
					await cursor.update(a);
				}
			}
		}

		if (oldVersion < 21) {
			// Removing indexes when upgrading to cache version
			transaction.objectStore("draftPicks").deleteIndex("season");
			transaction.objectStore("draftPicks").deleteIndex("tid");
			transaction.objectStore("playerFeats").deleteIndex("pid");
			transaction.objectStore("playerFeats").deleteIndex("tid");
			transaction.objectStore("players").deleteIndex("draft.year");
			transaction.objectStore("players").deleteIndex("retiredYear");
			// releasedPlayers no longer exists, but it did when this upgrade ran
			transaction
				.objectStore("releasedPlayers" as "players")
				.deleteIndex("tid" as any);
			transaction
				.objectStore("releasedPlayers" as "players")
				.deleteIndex("contract.exp" as any);
		}

		if (oldVersion < 22) {
			transaction
				.objectStore("players")
				.createIndex("draft.year, retiredYear", ["draft.year", "retiredYear"]);
			for await (const cursor of transaction.objectStore("players")) {
				const p = cursor.value;
				if (p.retiredYear === null || p.retiredYear === undefined) {
					p.retiredYear = Infinity;
					await cursor.update(p);
				}
			}
		}

		if (oldVersion < 23) {
			db.createObjectStore("draftLotteryResults", {
				keyPath: "season",
			});
		}

		if (oldVersion < 24) {
			for await (const cursor of transaction.objectStore("players")) {
				const p = cursor.value;
				for (const r of p.ratings) {
					r.hgt = player.heightToRating(p.hgt);
				}

				await cursor.update(p);
			}
		}

		if (oldVersion < 25) {
			for await (const cursor of transaction.objectStore("teamStats")) {
				const ts = cursor.value;
				ts.oppBlk = ts.ba;
				delete ts.ba;
				await cursor.update(ts);
			}
		}

		if (oldVersion < 26) {
			for await (const cursor of transaction.objectStore("games")) {
				const gm = cursor.value;
				for (const t of gm.teams) {
					delete t.trb;

					for (const p of t.players) {
						delete p.trb;
					}
				}

				await cursor.update(gm);
			}
			for await (const cursor of transaction.objectStore(
				"playerStats" as any,
			)) {
				const ps = cursor.value;
				delete ps.trb;
				await cursor.update(ps);
			}
			for await (const cursor of transaction.objectStore("teamStats")) {
				const ts = cursor.value;
				delete ts.trb;
				delete ts.oppTrb;
				await cursor.update(ts);
			}
		}

		if (oldVersion < 27) {
			slowUpgrade();

			// Only non-retired players, for efficiency
			for await (const cursor of transaction.objectStore("players")) {
				const p = cursor.value;
				for (const r of p.ratings as any[]) {
					// Replace blk/stl with diq
					if (typeof r.diq !== "number") {
						if (typeof r.blk === "number" && typeof r.stl === "number") {
							r.diq = Math.round((r.blk + r.stl) / 2);
							delete r.blk;
							delete r.stl;
						} else {
							r.diq = 50;
						}
					}

					// Add oiq
					if (typeof r.oiq !== "number") {
						r.oiq = Math.round((r.drb + r.pss + r.tp + r.ins) / 4);

						if (typeof r.oiq !== "number") {
							r.oiq = 50;
						}
					}

					// Scale ratings
					const ratingKeys = [
						"stre",
						"spd",
						"jmp",
						"endu",
						"ins",
						"dnk",
						"ft",
						"fg",
						"tp",
						"oiq",
						"diq",
						"drb",
						"pss",
						"reb",
					];

					for (const key of ratingKeys) {
						if (typeof r[key] === "number") {
							// 100 -> 80
							// 0 -> 20
							// Linear in between
							r[key] -= (20 * (r[key] - 50)) / 50;
						} else {
							console.log(p);
							throw new Error(`Missing rating: ${key}`);
						}
					}

					r.ovr = player.ovr(r);
					r.skills = player.skills(r);

					// Don't want to deal with monteCarloPot now being async
					r.pot = r.ovr;

					if (p.draft.year === r.season) {
						p.draft.ovr = r.ovr;
						p.draft.skills = r.skills;
						p.draft.pot = r.pot;
					}
				}

				if (!Array.isArray(p.relatives)) {
					p.relatives = [];
				}

				await cursor.update(p);
			}
		}

		if (oldVersion < 28) {
			for await (const cursor of transaction.objectStore("teamSeasons")) {
				const ts = cursor.value;
				if (typeof ts.stadiumCapacity !== "number") {
					ts.stadiumCapacity = 25000;
					await cursor.update(ts);
				}
			}
		}

		if (oldVersion < 30) {
			slowUpgrade();
			upgrade29(unwrap(transaction));
		}

		if (oldVersion === 29) {
			// === rather than <= is to prevent the 30 and 27/29 upgrades from having a race condition on updating players
			for await (const cursor of transaction.objectStore("players")) {
				const p = cursor.value;
				if (!Array.isArray(p.relatives)) {
					p.relatives = [];
					await cursor.update(p);
				}
			}
		}

		if (oldVersion < 31) {
			upgrade31(unwrap(transaction));
		}

		if (oldVersion < 32) {
			// Gets need to use raw IDB API because Firefox < 60
			const tx = unwrap(transaction);

			tx.objectStore("gameAttributes").get("difficulty").onsuccess = (
				event: any,
			) => {
				let difficulty =
					event.target.result !== undefined
						? event.target.result.value
						: undefined;

				if (typeof difficulty === "number") {
					// Migrating from initial test implementation
					difficulty -= 0.5;
				} else {
					difficulty = 0;
				}

				tx.objectStore("gameAttributes").put({
					key: "difficulty",
					value: difficulty,
				});

				idb.meta.transaction("leagues").then((transaction) => {
					unwrap(transaction.objectStore("leagues")).get(lid).onsuccess = (
						event2: any,
					) => {
						const l = event2.target.result;
						l.difficulty = difficulty;
						idb.meta.put("leagues", l);
					};
				});
			};
		}

		if (oldVersion < 33) {
			upgrade33(transaction);
		}

		if (oldVersion < 34) {
			db.createObjectStore("allStars", {
				keyPath: "season",
			});
		}

		if (oldVersion < 35) {
			const teamsDefault = helpers.getTeamsDefault();
			for await (const cursor of transaction.objectStore("teams")) {
				const t = cursor.value;
				if (!(t as any).colors) {
					const td = teamsDefault[t.tid];
					if (td?.region === t.region && td.name === t.name) {
						t.colors = td.colors;
					} else {
						t.colors = DEFAULT_TEAM_COLORS;
					}

					await cursor.update(t);
				}
			}
		}

		if (oldVersion < 36) {
			slowUpgrade();
			for await (const cursor of transaction.objectStore("players")) {
				const p = cursor.value;
				if (!(p as any).injuries) {
					p.injuries = [];
					await cursor.update(p);
				}
			}
		}

		if (oldVersion < 37) {
			const scheduledEventsStore = db.createObjectStore("scheduledEvents", {
				keyPath: "id",
				autoIncrement: true,
			});
			scheduledEventsStore.createIndex("season", "season");
		}

		if (oldVersion < 38) {
			upgrade38(transaction);
		}

		if (oldVersion < 39) {
			slowUpgrade();

			let lastCentury = 0; // Iterate over players

			for await (const cursor of transaction.objectStore("players")) {
				const p = cursor.value;
				// This can be really slow, so need some UI for progress
				const century = Math.floor(p.draft.year / 100);
				if (century > lastCentury) {
					const text = `Upgrading players drafted in the ${century}00s...`;
					logEvent({
						type: "upgrade",
						text,
						saveToDb: false,
					});
					console.log(text);
					lastCentury = century;
				}

				delete (p as any).freeAgentMood;
				p.moodTraits = player.genMoodTraits();
				p.numDaysFreeAgent = 0;
				await cursor.update(p);
			}
			for await (const cursor of transaction.objectStore("teamStats")) {
				const ts = cursor.value;
				ts.numPlayersTradedAway = 0;
				await cursor.update(ts);
			}
		}

		if (oldVersion < 40) {
			transaction.objectStore("events").createIndex("dpids", "dpids", {
				multiEntry: true,
			});
		}

		if (oldVersion < 41) {
			const tx = unwrap(transaction);
			tx.objectStore("gameAttributes").get("userTids").onsuccess = (
				event: any,
			) => {
				let userTids: number[] = [];
				console.log("userTids result", event.target.result);
				if (event.target.result) {
					userTids = event.target.result.value;
				}

				tx.objectStore("gameAttributes").get("keepRosterSorted").onsuccess =
					async (event: any) => {
						let keepRosterSorted = true;
						if (event.target.result) {
							keepRosterSorted = !!event.target.result.value;
						}

						for await (const cursor of transaction.objectStore("teams")) {
							const t = cursor.value;
							t.keepRosterSorted = userTids.includes(t.tid)
								? keepRosterSorted
								: true;

							t.adjustForInflation ??= true;
							t.disabled ??= false;

							await cursor.update(t);
						}
					};
			};
		}

		if (oldVersion < 42) {
			db.createObjectStore("headToHeads", {
				keyPath: "season",
			});
		}

		if (oldVersion < 43) {
			const tx = unwrap(transaction);
			tx.objectStore("gameAttributes").get("season").onsuccess = (
				event: any,
			) => {
				if (event.target.result === undefined) {
					throw new Error("Missing season in gameAttributes during upgrade");
				}

				const season = event.target.result.value;

				if (typeof season !== "number") {
					throw new Error("Invalid season in gameAttributes during upgrade");
				}

				tx.objectStore("gameAttributes").get("phase").onsuccess = (
					event2: any,
				) => {
					if (event2.target.result === undefined) {
						throw new Error("Missing phase in gameAttributes during upgrade");
					}

					const phase = event2.target.result.value;

					if (typeof phase !== "number") {
						throw new Error("Invalid phase in gameAttributes during upgrade");
					}

					tx.objectStore("gameAttributes").get("nextPhase").onsuccess = (
						event3: any,
					) => {
						if (event3.target.result === undefined) {
							throw new Error(
								"Missing nextPhase in gameAttributes during upgrade",
							);
						}

						const nextPhase = event3.target.result.value;

						let currentSeason = season;
						if (actualPhase(phase as any, nextPhase) >= PHASE.PLAYOFFS) {
							currentSeason += 1;
						}

						// Apply default tiebreakers, while keeping track of when that happened
						const tiebreakers = [
							{
								start: -Infinity,
								value: ["coinFlip"],
							},
							{
								start: currentSeason,
								value: defaultGameAttributes.tiebreakers[0].value,
							},
						];

						transaction.objectStore("gameAttributes").put({
							key: "tiebreakers",
							value: tiebreakers,
						});
					};
				};
			};
		}
	}

	if (oldVersion < 44) {
		for await (const cursor of transaction.objectStore("teams")) {
			const t = cursor.value;
			if (!t.playThroughInjuries) {
				t.playThroughInjuries = DEFAULT_PLAY_THROUGH_INJURIES;
				await cursor.update(t);
			}
		}
	}

	if (oldVersion < 45) {
		upgrade45(transaction);
	}

	if (oldVersion < 46) {
		transaction.objectStore("gameAttributes").put({
			key: "playIn",
			value: false,
		});
	}

	if (oldVersion < 47) {
		slowUpgrade();

		for await (const cursor of transaction.objectStore("players")) {
			const p = cursor.value;
			if ((p as any).mood) {
				// Delete mood property that was accidentally saved previously
				delete (p as any).mood;
				await cursor.update(p);
			}
		}
	}

	if (oldVersion < 49) {
		// Gets need to use raw IDB API because Firefox < 60
		const tx = unwrap(transaction);

		tx.objectStore("gameAttributes").get("difficulty").onsuccess = (
			event: any,
		) => {
			let difficulty =
				event.target.result !== undefined
					? event.target.result.value
					: undefined;

			tx.objectStore("gameAttributes").get("easyDifficultyInPast").onsuccess = (
				event: any,
			) => {
				let easyDifficultyInPast =
					event.target.result !== undefined
						? event.target.result.value
						: undefined;

				if (typeof difficulty !== "number") {
					difficulty = 0;
				}
				if (typeof easyDifficultyInPast !== "boolean") {
					easyDifficultyInPast = false;
				}

				let lowestDifficulty = difficulty;
				if (easyDifficultyInPast && lowestDifficulty > DIFFICULTY.Easy) {
					lowestDifficulty = DIFFICULTY.Easy;
				}

				console.log(difficulty, easyDifficultyInPast, lowestDifficulty);

				tx.objectStore("gameAttributes").put({
					key: "lowestDifficulty",
					value: lowestDifficulty,
				});
			};
		};
	}

	if (oldVersion < 48) {
		slowUpgrade();

		for await (const cursor of transaction.objectStore("players")) {
			const p = cursor.value;
			for (const key of ["hof", "watch"] as const) {
				if (p[key]) {
					p[key] = 1;
				} else {
					delete p[key];
				}
			}

			if (p.note) {
				p.noteBool = 1;
			} else {
				delete p.note;
			}

			await cursor.update(p);
		}

		const playerStore = transaction.objectStore("players");

		// Had hof index in version 49, others in 50. Merged together here so the upgrade could happen together for people who have not yet upgraded to 49
		if (oldVersion < 50) {
			playerStore.createIndex("hof", "hof");
		}
		playerStore.createIndex("noteBool", "noteBool");
		playerStore.createIndex("watch", "watch");
	}

	if (oldVersion < 51) {
		const store = transaction.objectStore("gameAttributes");
		const hardCap = await store.get("hardCap");

		if (hardCap) {
			const newValue = hardCap.value ? "hard" : "soft";
			await store.put({
				key: "salaryCapType",
				value: newValue,
			});
			await store.delete("hardCap");
		}
	}

	if (oldVersion < 52) {
		// Non-basketball sports may have had a basketball pace stored in gameAttributes if they were created before gameAttributesKeysSportSpecific
		if (__SPORT !== "basketball") {
			const store = transaction.objectStore("gameAttributes");
			const pace = await store.get("pace");

			if (pace?.value === 100) {
				await store.put({
					key: "pace",
					value: 1,
				});
			}
		}
	}

	if (oldVersion < 53) {
		db.createObjectStore("seasonLeaders", {
			keyPath: "season",
		});
	}

	if (oldVersion < 54) {
		const store = transaction.objectStore("gameAttributes");
		const challengeThanosMode = await store.get("challengeThanosMode");

		await store.put({
			key: "challengeThanosMode",
			value: challengeThanosMode?.value ? 20 : 0,
		});
	}

	if (oldVersion < 55) {
		type OldBudgetItem = {
			amount: number;
			rank: number;
		};

		const store = transaction.objectStore("gameAttributes");
		const salaryCap: number =
			(await store.get("salaryCap"))?.value ?? defaultGameAttributes.salaryCap;

		const budgetsByTid: Record<number, Team["budget"]> = {};

		for await (const cursor of transaction.objectStore("teams")) {
			const t = cursor.value;

			// Compute equivalent levels for the budget values
			for (const key of helpers.keys(t.budget)) {
				const value = t.budget[key] as unknown as OldBudgetItem;
				if (typeof value !== "number") {
					if (key === "ticketPrice") {
						t.budget[key] = value.amount;
					} else {
						t.budget[key] = amountToLevel(value.amount, salaryCap);
					}
				}
			}

			t.initialBudget = {
				coaching: t.budget.coaching,
				facilities: t.budget.facilities,
				health: t.budget.health,
				scouting: t.budget.scouting,
			};

			budgetsByTid[t.tid] = t.budget;

			await cursor.update(t);
		}

		for await (const cursor of transaction.objectStore("teamSeasons")) {
			const ts = cursor.value;
			ts.tied ??= 0;
			ts.otl ??= 0;
			const gp = helpers.getTeamSeasonGp(ts);
			ts.gpHome ??= Math.round(gp / 2);

			// Move the amount to root, no more storing rank
			for (const key of helpers.keys(ts.revenues)) {
				const value = ts.revenues[key] as unknown as OldBudgetItem;
				if (typeof value !== "number") {
					ts.revenues[key] = value.amount;
				}
			}
			for (const key of helpers.keys(ts.expenses)) {
				const value = ts.expenses[key] as unknown as OldBudgetItem;
				if (typeof value !== "number") {
					ts.expenses[key] = value.amount;
				}
			}

			// Compute historical expense levels, assuming budget was the same as it is now. In theory could come up with a better estimate from expenses, but historical salary cap data is not stored so it wouldn't be perfect, and also who cares
			const expenseLevelsKeys = [
				"coaching",
				"facilities",
				"health",
				"scouting",
			] as const;
			ts.expenseLevels = {} as any;
			for (const key of expenseLevelsKeys) {
				ts.expenseLevels[key] = gp * budgetsByTid[ts.tid]![key];
			}

			await cursor.update(ts);
		}
	}

	// Bug here! But leave so upgrade below works
	if (oldVersion < 56) {
		const store = transaction.objectStore("gameAttributes");
		const repeatSeason = await store.get("repeatSeason");

		if (repeatSeason) {
			await store.put({
				key: "repeatSeason",
				value: {
					type: "playersAndRosters",
					...repeatSeason,
				},
			});
		}
	}

	// Fix old broken upgrade
	if (oldVersion < 57) {
		const store = transaction.objectStore("gameAttributes");
		const repeatSeason = (await store.get("repeatSeason"))?.value;

		if (repeatSeason && repeatSeason.type === "playersAndRosters") {
			if (repeatSeason.value === undefined) {
				await store.put({
					key: "repeatSeason",
					value: undefined,
				});
			} else {
				await store.put({
					key: "repeatSeason",
					value: {
						type: "playersAndRosters",
						...repeatSeason.value,
					},
				});
			}
		}
	}

	if (oldVersion < 58) {
		const store = transaction.objectStore("gameAttributes");
		const ties = (await store.get("ties"))?.value as
			| boolean
			| GameAttributeWithHistory<boolean>
			| undefined;

		if (ties !== undefined) {
			let maxOvertimes: GameAttributesLeagueWithHistory["maxOvertimes"];

			if (ties === true || ties === false) {
				maxOvertimes = [
					{
						start: -Infinity,
						value: ties ? 1 : null,
					},
				];
			} else {
				maxOvertimes = ties.map((row) => {
					return {
						start: row.start,
						value: row.value ? 1 : null,
					};
				}) as any;
			}

			await store.put({
				key: "maxOvertimes",
				value: maxOvertimes,
			});
		}

		await store.delete("ties");
	}

	if (oldVersion < 59) {
		db.createObjectStore("savedTrades", {
			keyPath: "hash",
		});
	}

	if (oldVersion < 60) {
		for await (const cursor of transaction.objectStore("playerFeats")) {
			const feat = cursor.value;

			const pts = feat.score.split("-").map((x) => Number.parseInt(x)) as [
				number,
				number,
			];
			let diff = -Infinity;
			if (!Number.isNaN(pts[0]) && !Number.isNaN(pts[1])) {
				diff = pts[0] - pts[1];
			}

			feat.result = diff === 0 ? "T" : (feat as any).won ? "W" : "L";

			delete (feat as any).won;

			await cursor.update(feat);
		}
	}

	if (oldVersion < 61) {
		if (__SPORT === "hockey") {
			for await (const cursor of transaction.objectStore("players")) {
				const p = cursor.value;
				for (const row of p.stats) {
					const gp = row.gp ?? 0;
					if (gp > 0) {
						// Glitchy because a goalie generally plays the whole game but a skater doesn't. Maybe `60 * row.gpGoalie` would have been better. https://discord.com/channels/290013534023057409/290015591216054273/1252453706679582741
						row.gMin = ((row.min ?? 0) * (row.gpGoalie ?? 0)) / gp;
					} else {
						row.gMin = 0;
					}
				}
				await cursor.update(p);
			}
		}
	}

	if (oldVersion < 62) {
		const teamSeasonsStore = transaction.objectStore("teamSeasons");
		teamSeasonsStore.createIndex("noteBool", "noteBool");
	}

	if (oldVersion < 63) {
		db.createObjectStore("savedTradingBlock", {
			keyPath: "rid",
		});
	}

	if (oldVersion < 64) {
		transaction.objectStore("games").createIndex("noteBool", "noteBool");
	}

	if (oldVersion < 65) {
		slowUpgrade();

		// Convert autoDeleteOldBoxScores to saveOldBoxScores
		const gameAttributesStore = transaction.objectStore("gameAttributes");
		const autoDeleteOldBoxScores = (
			await gameAttributesStore.get("autoDeleteOldBoxScores")
		)?.value;
		// If autoDeleteOldBoxScores was true, just let the new default apply. Only override if it was false
		if (autoDeleteOldBoxScores === false) {
			const saveOldBoxScores = {
				pastSeasons: "all",
				pastSeasonsType: "all",
			};
			await gameAttributesStore.put({
				key: "saveOldBoxScores",
				value: saveOldBoxScores,
			});
			await gameAttributesStore.delete("autoDeleteOldBoxScores");
		}

		await upgradeGamesVersion65({
			transaction: transaction as any,
			stopIfTooMany: true,
			lid,
		});
	}

	if (oldVersion < 66) {
		for await (const cursor of transaction
			.objectStore("players")
			.index("tid")
			.iterate(IDBKeyRange.lowerBound(PLAYER.FREE_AGENT))) {
			const p = cursor.value;
			const row = p.stats.at(-1);
			if (
				row?.jerseyNumber !== undefined &&
				row.jerseyNumber !== p.jerseyNumber
			) {
				// Previously, p.jerseyNumber was only used for new players (new real players league, relative, or custom league file) so it'd be stale in existing leagues. Now we need it to match the current value, because it is the actual source of truth.
				p.jerseyNumber = row.jerseyNumber;
				await cursor.update(p);
			}
		}
	}

	if (oldVersion < 67) {
		slowUpgrade();

		transaction.objectStore("players").createIndex("srID", "srID");
	}

	if (oldVersion < 68) {
		const keys = ["imgURL", "imgURLSmall"] as const;
		const stores = ["teams", "teamSeasons"] as const;
		for (const store of stores) {
			for await (const cursor of transaction.objectStore(store)) {
				const t = cursor.value;

				let updated;
				for (const key of keys) {
					if (t[key] === "/img/logos-primary/CHI.svg") {
						t[key] = "/img/logos-primary/CHW.svg";
						updated = true;
					} else if (t[key] === "/img/logos-secondary/CHI.svg") {
						t[key] = "/img/logos-secondary/CHW.svg";
						updated = true;
					}
				}

				if (updated) {
					await cursor.update(t);
				}
			}
		}
	}

	if (oldVersion < 69) {
		// By thorough with recent Team change, even though it only affects very old leagues
		for await (const cursor of transaction.objectStore("teams")) {
			const t = cursor.value;
			if (t.pop === undefined || t.stadiumCapacity === undefined) {
				// Get most recent teamSeason
				const cursor2 = await transaction
					.objectStore("teamSeasons")
					.index("tid, season")
					.openCursor(IDBKeyRange.bound([t.tid], [t.tid, []]), "prev");
				const teamSeason = cursor2?.value;

				t.pop = teamSeason?.pop ?? 1;
				t.stadiumCapacity = teamSeason?.pop ?? DEFAULT_STADIUM_CAPACITY;
				await cursor.update(t);
			}
		}

		for await (const cursor of transaction.objectStore("playoffSeries")) {
			const row = cursor.value;
			if ((row as any).byConf === true) {
				// This setting only worked with 2 conferences in the past, so 2 is what `true` used to mean
				row.byConf = 2;
				await cursor.update(row);
			}
		}
	}

	if (oldVersion < 70) {
		const season = (
			await transaction.objectStore("gameAttributes").get("season")
		)?.value;
		if (season !== undefined) {
			const numPlayersTradedAwayNormalized: Record<number, number> = {};

			const teamSeasons = await transaction
				.objectStore("teamSeasons")
				.index("season, tid")
				.getAll(IDBKeyRange.bound([season - 2], [season, ""]));
			const teamSeasonsByTid = Object.groupBy(teamSeasons, (row) => row.tid);

			const teams = await transaction.objectStore("teams").getAll();
			for (const t of teams) {
				if (t.disabled) {
					continue;
				}

				numPlayersTradedAwayNormalized[t.tid] =
					getNumPlayersTradedAwayNormalized(
						teamSeasonsByTid[t.tid] ?? [],
						season,
					);
			}

			for await (const cursor of transaction
				.objectStore("players")
				.index("tid")
				.iterate(PLAYER.FREE_AGENT)) {
				const p = cursor.value;
				if (!p.numPlayersTradedAwayNormalized) {
					p.numPlayersTradedAwayNormalized = numPlayersTradedAwayNormalized;
					await cursor.update(p);
				}
			}
		}
	}

	if (oldVersion < 71) {
		// Just cleaning up some deprecated options that were cluttering up the code still

		const disableInjuries = (
			await transaction.objectStore("gameAttributes").get("disableInjuries")
		)?.value;
		if (disableInjuries !== undefined) {
			await transaction.objectStore("gameAttributes").delete("disableInjuries");

			if (disableInjuries) {
				await transaction.objectStore("gameAttributes").put({
					key: "injuryRate",
					value: 0,
				});
			}
		}

		const aiTrades = (
			await transaction.objectStore("gameAttributes").get("aiTrades")
		)?.value;
		if (aiTrades !== undefined) {
			await transaction.objectStore("gameAttributes").delete("aiTrades");

			const aiTradesFactor = (
				await transaction.objectStore("gameAttributes").get("aiTradesFactor")
			)?.value;
			if (aiTrades === false && aiTradesFactor === 1) {
				await transaction.objectStore("gameAttributes").put({
					key: "aiTradesFactor",
					value: 0,
				});
			}
		}
	}

	if (oldVersion < 72) {
		for await (const cursor of transaction.objectStore("teams")) {
			const t = cursor.value;
			const updated = colaUpdate(t);
			if (updated) {
				await cursor.update(t);
			}
		}
	}

	if (oldVersion < 73) {
		db.createObjectStore("liveGamePlayByPlay", {
			keyPath: "gid",
		});
	}

	if (oldVersion < 74) {
		db.createObjectStore("faDayResults", {
			keyPath: "key",
		});
	}

	if (oldVersion < 75) {
		db.createObjectStore("images", {
			keyPath: "id",
		});
	}

	if (oldVersion < 76) {
		db.createObjectStore("tradingCards", {
			keyPath: "id",
		});
	}

	if (oldVersion < 77) {
		db.createObjectStore("socialAccounts", {
			keyPath: "id",
		});
	}

	if (oldVersion < 78) {
		slowUpgrade();
		await migrate78(transaction);
	}

	if (oldVersion < 79) {
		db.createObjectStore("jerseySkins", {
			keyPath: "id",
		});
	}

	// (Upstream's version 74, renumbered: a fork league is past 74 already.)
	if (oldVersion < 80) {
		await migrate80(transaction);
	}

	// (Upstream's version 75, renumbered: a fork league is past 75 already.)
	if (oldVersion < 81) {
		slowUpgrade();
		createOwedByTidsIndex(transaction.objectStore("players"));
		await migrate81(transaction);
		db.deleteObjectStore("releasedPlayers" as any);
	}

	if (oldVersion < 82) {
		db.createObjectStore("recapReels", {
			keyPath: "gid",
		});
	}

	// Version 84's college alumni store, gone again (Alex kept college
	// players as full players) for the index of their death years.
	if (oldVersion < 85) {
		if (oldVersion === 84) {
			db.deleteObjectStore("collegeAlumni" as any);
		}
		loadLog("v85 players school.deathYear index");
		transaction
			.objectStore("players")
			.createIndex("school.deathYear", "school.deathYear");
	}

	// (Version 91 makes them again, by tid.)
	if (oldVersion < 86 && oldVersion >= 83) {
		const store = legacyCollegeGamesStore(transaction) as any;
		store.createIndex("won.sid, season", ["won.sid", "season"], {
			unique: false,
		});
		store.createIndex("lost.sid, season", ["lost.sid", "season"], {
			unique: false,
		});
	}

	if (oldVersion < 87 && oldVersion >= 83) {
		createCollegeDayIndex(legacyCollegeGamesStore(transaction));
	}

	// (Version 88 made the collegeAwards store: since version 96 college
	// awards are in the awards store, so nothing to make.)

	// College feats, from the box scores still kept (into playerFeats, where
	// they're kept since version 106).
	if (oldVersion < 89 && oldVersion >= 83) {
		const featsStore = transaction.objectStore("playerFeats");
		const counter = loadLogCounter("v89 college feats from box scores");
		for await (const { value: game } of legacyCollegeGamesStore(transaction)) {
			counter.add();
			for (const feat of featsOfCollegeBoxScore(
				isLegacyCollegeGame(game)
					? proGameOfLegacy(game)
					: (game as CollegeGame),
			)) {
				await featsStore.add(feat as PlayerFeat);
			}
		}
		counter.done();
	}

	if (oldVersion < 90 && oldVersion >= 83) {
		createCollegeNoteIndexes(
			transaction.objectStore(LEGACY_SCHOOL_SEASONS as any),
			legacyCollegeGamesStore(transaction),
		);
	}

	// College games saved as pro games (collegeTypes.ts CollegeGame).
	if (oldVersion < 91 && oldVersion >= 83) {
		const store = legacyCollegeGamesStore(transaction);
		const names = store.indexNames as unknown as DOMStringList;
		for (const name of ["won.sid, season", "lost.sid, season"]) {
			if (names.contains(name)) {
				store.deleteIndex(name as any);
			}
		}
		createSchoolGamesIndexes(store);
		const counter = loadLogCounter("v91 college games");
		for await (const cursor of store) {
			counter.add();
			if (isLegacyCollegeGame(cursor.value)) {
				await cursor.update(proGameOfLegacy(cursor.value));
			}
		}
		counter.done();
	}

	// College stat lines saved as pro stats rows in the players' own stats
	// (collegeLevel/stats.ts), not a store of their own; who played college
	// ball in a season found by his freshman season.
	if (oldVersion < 92) {
		loadLog("v92 players school.year0 index");
		slowUpgrade();
		const playersStore = transaction.objectStore("players");
		createSchoolYear0Index(playersStore);
		if (oldVersion >= 83) {
			const oldStore = transaction.objectStore("collegeStats" as any);
			const rows = (await oldStore.getAll()) as LegacyCollegeStatsRow[];
			loadLog(`v92 college stat rows: ${rows.length}`);
			for (const [pid, olds] of Map.groupBy(rows, (row) => row.pid)) {
				const p = await playersStore.get(pid);
				if (p) {
					addLegacyCollegeRows(p, olds.filter(isLegacyCollegeStatsRow));
					await playersStore.put(p);
				}
			}
			db.deleteObjectStore("collegeStats" as any);
		}
	}

	// College games in the games store, by their own gids and school tids
	// (Alex 12-05: college saved exactly the way BBGM saves).
	// (A real league always has both stores; some upgrade tests build only
	// the stores they look at.)
	if (oldVersion < 93 && db.objectStoreNames.contains("games")) {
		// (Three passes over every saved box score: minutes in a big league.)
		loadLog("v93 games store college indexes");
		slowUpgrade();
		const gamesStore = transaction.objectStore("games");
		createCollegeGamesIndexes(gamesStore);
		if (db.objectStoreNames.contains(LEGACY_COLLEGE_GAMES as any)) {
			const counter = loadLogCounter("v93 college games moved");
			for await (const cursor of legacyCollegeGamesStore(transaction)) {
				counter.add();
				const game = cursor.value;
				await gamesStore.put(
					isLegacyCollegeGame(game) ? proGameOfLegacy(game) : game,
				);
			}
			counter.done();
			db.deleteObjectStore(LEGACY_COLLEGE_GAMES as any);
		}
	}

	// Schools' seasons saved as pro team seasons and team stats (tid = the
	// school's tid; collegeTypes.ts SchoolSeason), not a store of their own.
	if (
		oldVersion < 94 &&
		db.objectStoreNames.contains(LEGACY_SCHOOL_SEASONS as any)
	) {
		const schools = new Map<number, School>();
		if (db.objectStoreNames.contains(LEGACY_SCHOOLS as any)) {
			for (const s of await legacySchoolsStore(transaction).getAll()) {
				schools.set((s as any).sid, s as any);
			}
		}
		const oldStore = transaction.objectStore(LEGACY_SCHOOL_SEASONS as any);
		const teamSeasonsStore = transaction.objectStore("teamSeasons");
		const teamStatsStore = transaction.objectStore("teamStats");
		const olds = (await oldStore.getAll()) as LegacySchoolSeason[];
		loadLog(`v94 school seasons: ${olds.length}`);
		for (const old of olds) {
			if (!isLegacySchoolSeason(old)) {
				continue;
			}
			const { teamSeason, teamStats } = legacySchoolSeasonRows(
				old,
				schools.get(old.sid),
			);
			await teamSeasonsStore.add(teamSeason as any);
			for (const row of teamStats) {
				await teamStatsStore.add(row);
			}
		}
		db.deleteObjectStore(LEGACY_SCHOOL_SEASONS as any);
	}

	// The college schedule as rows of the pro schedule store (college gids,
	// school tids: collegeTypes.ts CollegeScheduleGame), not a store of its
	// own.
	if (
		oldVersion < 95 &&
		db.objectStoreNames.contains(LEGACY_COLLEGE_SCHEDULE as any)
	) {
		const scheduleStore = transaction.objectStore("schedule");
		const oldStore = transaction.objectStore(LEGACY_COLLEGE_SCHEDULE as any);
		for (const old of await oldStore.getAll()) {
			await scheduleStore.put(collegeScheduleOfLegacy(old));
		}
		db.deleteObjectStore(LEGACY_COLLEGE_SCHEDULE as any);
	}

	// College awards as rows of the pro awards store, keyed apart
	// (common/college.ts collegeAwardsKey), not a store of their own.
	if (
		oldVersion < 96 &&
		db.objectStoreNames.contains(LEGACY_COLLEGE_AWARDS as any)
	) {
		const awardsStore = transaction.objectStore("awards");
		const oldStore = transaction.objectStore(LEGACY_COLLEGE_AWARDS as any);
		for (const old of await oldStore.getAll()) {
			await awardsStore.put(rowOfCollegeAwards(old as Awards));
		}
		db.deleteObjectStore(LEGACY_COLLEGE_AWARDS as any);
	}

	// Schools' head-to-head as rows of the pro headToHeads store
	// (common/collegeHeadToHead.ts), not on their season rows.
	if (
		oldVersion < 97 &&
		db.objectStoreNames.contains("teamSeasons") &&
		db.objectStoreNames.contains("headToHeads")
	) {
		const teamSeasonsStore = transaction.objectStore("teamSeasons");
		const headToHeadsStore = transaction.objectStore("headToHeads");
		const olds: any[] = [];
		for await (const cursor of teamSeasonsStore.iterate()) {
			const row = cursor.value;
			if (isSchoolTid(row.tid) && hasLegacySchoolHeadToHead(row)) {
				olds.push(row);
			}
		}
		for (const [season, rows] of Map.groupBy(olds, (row) => row.season)) {
			await headToHeadsStore.put(
				addLegacySchoolHeadToHeads(
					await headToHeadsStore.get(season),
					season,
					rows,
					schoolTid,
				),
			);
			for (const row of rows) {
				delete row.h2h;
				delete row.h2hPost;
				await teamSeasonsStore.put(row);
			}
		}
	}

	// The college level's tournaments as rows of the pros' playoffSeries
	// store (common/collegePlayoffSeries.ts): this season's from its live
	// brackets, earlier ones put back together from the schools' rows.
	if (
		oldVersion < 98 &&
		db.objectStoreNames.contains("teamSeasons") &&
		db.objectStoreNames.contains("playoffSeries") &&
		db.objectStoreNames.contains("gameAttributes")
	) {
		const attrs = transaction.objectStore("gameAttributes");
		const attr = async (key: string) => (await attrs.get(key as any))?.value;
		if (await attr("collegeLevel")) {
			const schoolSeasons: any[] = [];
			for await (const cursor of transaction
				.objectStore("teamSeasons")
				.iterate()) {
				if (isSchoolTid(cursor.value.tid)) {
					schoolSeasons.push(cursor.value);
				}
			}
			const games: any[] = [];
			if (db.objectStoreNames.contains("games")) {
				for await (const cursor of transaction
					.objectStore("games")
					.iterate(IDBKeyRange.lowerBound(COLLEGE_GID_MIN))) {
					if ((cursor.value as any).kind === "confTourney") {
						games.push(cursor.value);
					}
				}
			}
			const playoffSeriesStore = transaction.objectStore("playoffSeries");
			for (const row of legacyCollegePlayoffRows({
				schoolSeasons,
				games,
				confs: (await attr("collegeConfs")) ?? [],
				nationalName:
					(await attr("collegeTourneyName")) || "National Tournament",
				secondName: (await attr("collegeSecondTourneyName")) || "Invitational",
				postseason: await attr("collegePostseason"),
				hasRows: () => false,
			})) {
				await playoffSeriesStore.put(row);
			}
		}
	}

	// The college level's tournaments are played from their rows since
	// version 99 (collegeLevel/postseason.ts): the season being played gets
	// its rows again from the working copy an older build kept, with the
	// events' placing games, and the copy goes.
	if (
		oldVersion < 99 &&
		db.objectStoreNames.contains("playoffSeries") &&
		db.objectStoreNames.contains("gameAttributes")
	) {
		const attrs = transaction.objectStore("gameAttributes");
		const postseason = (await attrs.get("collegePostseason" as any))?.value as
			| CollegePostseason
			| undefined;
		if (postseason?.brackets) {
			const cids = new Map<number, number>();
			if (db.objectStoreNames.contains(LEGACY_SCHOOLS as any)) {
				for (const s of await legacySchoolsStore(transaction).getAll()) {
					cids.set((s as any).sid, (s as any).cid);
				}
			}
			const playoffSeriesStore = transaction.objectStore("playoffSeries");
			const [lo, hi] = collegePlayoffKeyRange(postseason.season);
			await playoffSeriesStore.delete(IDBKeyRange.bound(lo, hi));
			const rows = liveLegacyCollegePlayoffRows(
				postseason,
				(sid) => cids.get(sid) ?? 0,
			);
			for (const row of rows) {
				await playoffSeriesStore.put(row);
			}
			if (db.objectStoreNames.contains("schedule")) {
				const scheduleStore = transaction.objectStore("schedule");
				for (const gid of orphanCollegePostseasonGids(
					rows,
					postseason.season,
					(await scheduleStore.getAllKeys()) as number[],
				)) {
					await scheduleStore.delete(gid);
				}
			}
		}
		await attrs.delete("collegePostseason" as any);
	}

	// College players on a school's roster are saved under its tid since
	// version 100 (common/college.ts collegeTidOf), as a pro under his
	// team's; before, everyone at the college level was PLAYER.COLLEGE.
	if (
		oldVersion < 100 &&
		db.objectStoreNames.contains("players") &&
		db.objectStoreNames.contains("gameAttributes")
	) {
		const season = (
			await transaction.objectStore("gameAttributes").get("season" as any)
		)?.value as number | undefined;
		if (season !== undefined) {
			let moved = 0;
			const playersStore = transaction.objectStore("players");
			for (const p of await playersStore.index("tid").getAll(PLAYER.COLLEGE)) {
				const tid = collegeTidOf(p, season);
				if (tid !== p.tid) {
					await playersStore.put({ ...p, tid });
					moved += 1;
				}
			}
			loadLog(`v100 college players onto school tids: ${moved}`);
		}
	}

	// A school's lineup is its players' rosterOrder and ptModifier since
	// version 101 (collegeLevel/lineup.ts), as BBGM keeps a team's; before,
	// the coach's was on the school (common/collegeLineup.ts).
	if (
		oldVersion < 101 &&
		db.objectStoreNames.contains(LEGACY_SCHOOLS as any) &&
		db.objectStoreNames.contains("players")
	) {
		const schoolsStore = legacySchoolsStore(transaction);
		const playersStore = transaction.objectStore("players");
		let moved = 0;
		for (const s of await schoolsStore.getAll()) {
			if (!isLegacySchoolLineup(s)) {
				continue;
			}
			const roster = await playersStore
				.index("tid")
				.getAll(schoolTid((s as any).sid));
			for (const p of moveLegacySchoolLineup(s as any, roster)) {
				await playersStore.put(p);
				moved += 1;
			}
			await schoolsStore.put(s);
		}
		loadLog(`v101 school lineups onto players: ${moved}`);
	}

	// Schools are rows of the pro teams store since version 102 (tid = the
	// school's tid, common/collegeTypes.ts School), not a store of their own.
	if (
		oldVersion < 102 &&
		db.objectStoreNames.contains(LEGACY_SCHOOLS as any) &&
		db.objectStoreNames.contains("teams")
	) {
		const teamsStore = transaction.objectStore("teams");
		const olds = await legacySchoolsStore(transaction).getAll();
		for (const s of olds) {
			if (isLegacySchool(s)) {
				await teamsStore.put(schoolTeamRow(s) as any);
			}
		}
		loadLog(`v102 schools onto teams: ${olds.length}`);
		db.deleteObjectStore(LEGACY_SCHOOLS as any);
	}

	// The scouts' error in a college player's ratings shrinks with every
	// season he plays since version 103 (common/college.ts scoutedFuzz);
	// before, it never did. Players at school get the seasons they've played,
	// this one included. (The same on every device of a shared league.)
	if (
		oldVersion < 103 &&
		db.objectStoreNames.contains("players") &&
		db.objectStoreNames.contains("gameAttributes")
	) {
		const season = (
			await transaction.objectStore("gameAttributes").get("season" as any)
		)?.value as number | undefined;
		if (season !== undefined) {
			let scouted = 0;
			const playersStore = transaction.objectStore("players");
			for (const p of await playersStore
				.index("tid")
				.getAll(IDBKeyRange.lowerBound(schoolTid(0)))) {
				const row = p.ratings?.at(-1);
				if (
					!isSchoolTid(p.tid) ||
					!p.school ||
					p.school.year0 > season ||
					!row ||
					!row.fuzz
				) {
					continue;
				}
				row.fuzz = scoutedFuzz(
					row.fuzz,
					seasonsWatched(p.school.year0, season),
				);
				await playersStore.put(p);
				scouted += 1;
			}
			loadLog(`v103 college players scouted: ${scouted}`);
		}
	}

	// The college level's news is logged with BBGM's own event types since
	// version 105 (common/college.ts upgradeLegacyCollegeEvent); before, it
	// had types of its own ("collegeSigned"...).
	if (oldVersion < 105 && db.objectStoreNames.contains("events")) {
		let upgraded = 0;
		let cursor = await transaction.objectStore("events").openCursor();
		while (cursor) {
			const event = cursor.value;
			if (upgradeLegacyCollegeEvent(event)) {
				await cursor.update(event);
				upgraded += 1;
			}
			cursor = await cursor.continue();
		}
		loadLog(`v105 college events onto BBGM types: ${upgraded}`);
	}

	// College feats are rows of playerFeats since version 106, found and
	// kept by the pros' code (player/checkStatisticalFeat.ts): the old
	// store's rows move there after the pros' (keys in order after the
	// highest, the same on every device of a shared league), and it goes.
	if (
		oldVersion < 106 &&
		db.objectStoreNames.contains(LEGACY_COLLEGE_FEATS as any) &&
		db.objectStoreNames.contains("playerFeats")
	) {
		const featsStore = transaction.objectStore("playerFeats");
		const oldStore = transaction.objectStore(LEGACY_COLLEGE_FEATS as any);
		const lastKey = (await featsStore.openKeyCursor(null, "prev"))?.key as
			| number
			| undefined;
		let fid = (lastKey ?? 0) + 1;
		let moved = 0;
		for (const feat of (await oldStore.getAll()) as PlayerFeat[]) {
			await featsStore.put({ ...feat, fid });
			fid += 1;
			moved += 1;
		}
		db.deleteObjectStore(LEGACY_COLLEGE_FEATS as any);
		loadLog(`v106 college feats into playerFeats: ${moved}`);
	}

	// The College Hall of Fame is a flag on its players since version 106
	// (p.collegeHof, as p.hof is the pros'), not a list of pids in the game
	// attributes.
	if (
		oldVersion < 106 &&
		db.objectStoreNames.contains("players") &&
		db.objectStoreNames.contains("gameAttributes")
	) {
		const playerStore = transaction.objectStore("players");
		if (!playerStore.indexNames.contains("collegeHof")) {
			playerStore.createIndex("collegeHof", "collegeHof");
		}
		const attrs = transaction.objectStore("gameAttributes");
		const pids = (await attrs.get("collegeHof" as any))?.value as
			| number[]
			| undefined;
		let inducted = 0;
		for (const pid of pids ?? []) {
			const p = await playerStore.get(pid);
			if (p && p.collegeHof !== 1) {
				p.collegeHof = 1;
				await playerStore.put(p);
				inducted += 1;
			}
		}
		if (pids !== undefined) {
			await attrs.delete("collegeHof" as any);
		}
		loadLog(`v106 College Hall of Fame onto players: ${inducted}`);
	}

	// A player's recruitments (out of high school, through the transfer
	// portal) are kept on him since version 107 (p.recruitments, rows kept
	// once each is over); before, only p.school said where he'd come from.
	// Those players get rows made from it (common/collegeRecruitments.ts).
	if (oldVersion < 107 && db.objectStoreNames.contains("players")) {
		let kept = 0;
		let cursor = await transaction.objectStore("players").openCursor();
		while (cursor) {
			const p = cursor.value;
			if (p.school && p.recruitments === undefined) {
				const rows = recruitmentsFromSchool(p);
				if (rows) {
					p.recruitments = rows;
					await cursor.update(p);
					kept += 1;
				}
			}
			cursor = await cursor.continue();
		}
		loadLog(`v107 players' recruitments from their schools: ${kept}`);
	}

	// A high schooler committed to a school when college arrived waits as a
	// college player since version 108, as a signee does
	// (common/college.ts isCommittedHighSchooler); before, he waited as a
	// draft prospect.
	if (
		oldVersion < 108 &&
		db.objectStoreNames.contains("players") &&
		db.objectStoreNames.contains("gameAttributes")
	) {
		const season = (
			await transaction.objectStore("gameAttributes").get("season" as any)
		)?.value as number | undefined;
		if (season !== undefined) {
			let moved = 0;
			const playersStore = transaction.objectStore("players");
			for (const p of await playersStore
				.index("tid")
				.getAll(PLAYER.UNDRAFTED)) {
				if (moveLegacyCommittedProspect(p, season)) {
					await playersStore.put(p);
					moved += 1;
				}
			}
			loadLog(`v108 committed high schoolers to the college level: ${moved}`);
		}
	}

	// A college player's draft numbers (Draft History's "At Draft") follow
	// his ratings till a team takes him since version 109; before, they stayed
	// as of when he was last a prospect, out of high school. And since version
	// 111 a pick keeps them; before, it set them back to his first season's
	// (common/college.ts draftRatingsFromRows).
	if (oldVersion < 111 && db.objectStoreNames.contains("players")) {
		let fixed = 0;
		let cursor = await transaction.objectStore("players").openCursor();
		while (cursor) {
			const p = cursor.value;
			if (draftRatingsFromRows(p)) {
				await cursor.update(p);
				fixed += 1;
			}
			cursor = await cursor.continue();
		}
		loadLog(`v111 college players' draft numbers from their ratings: ${fixed}`);
	}

	// Games' stories, kept past their nights (Auto-Save Stories).
	if (oldVersion < 110 && !db.objectStoreNames.contains("gameStories")) {
		createGameStories(db);
	}

	// (Version 112: saved replays and past seasons' box scores can be packed in
	// their stores, packedStores.ts. They are, a few at a time, once the league
	// is open: packAway.ts.)

	// Next update - do similar to `oldVersion < 71` above for numPlayoffRounds and draftType, from loadGameAttributes
	// Also draftLotteryResult.draftType should be nba1994 if undefined, see views/draftLottery.ts, maybe add comment about hardcoded 14 there if that is also a similar issue
};

// By name: the one it is kept in, but for whoever moves it to another.
export const openLeague = async (lid: number, quiet: boolean, name?: string) =>
	connectIndexedDB<LeagueDB>({
		name: name ?? (await databaseName(lid)),
		version: LEAGUE_DATABASE_VERSION,
		lid,
		create,
		migrate: (a) =>
			migrate(
				// (No row was packed before version 112.)
				a.oldVersion < 112
					? a
					: { ...a, transaction: openTransaction(lid, a.transaction) },
			),
		quiet,
	});

// Safari's IndexedDB can fail an open with an UnknownError for a passing
// reason (its storage process restarting, memory pressure: "Failed to store
// new database version in database", a league mate's phone 12-05), so one
// more try after a moment before calling the league broken.
//
// season: the league's, for one that doesn't have it in its database yet.
const connectLeague = async (
	lid: number,
	{ quiet = false, season }: { quiet?: boolean; season?: number } = {},
) => {
	const connect = async () => {
		const db = await openLeague(lid, quiet);
		const packBefore =
			season ??
			(db.objectStoreNames.contains("gameAttributes")
				? (await db.get("gameAttributes", "season"))?.value
				: undefined);
		return openConnection(lid, db, packBefore);
	};
	try {
		return await connect();
	} catch (error) {
		if ((error as Error | undefined)?.name !== "UnknownError") {
			throw error;
		}
		loadLog(
			`league${lid}: open failed (${(error as Error).message}), trying again`,
		);
		await new Promise((resolve) => {
			setTimeout(resolve, 1000);
		});
		return await connect();
	}
};

export default connectLeague;
