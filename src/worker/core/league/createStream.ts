import { ImportBuffer } from "./importBuffer.ts";
import { storedFromText } from "../../../common/packedRow/storedRow.ts";
import { importError } from "./importError.ts";
import type { LeagueFileRow } from "./leagueFileRows.ts";
import { isCollegeTid } from "../../../common/college.ts";
import { moveLegacySchoolHeadToHeads } from "../collegeLevel/headToHead.ts";
import { moveLegacyCollegeTournaments } from "../collegeLevel/playoffSeries.ts";
import { placeCollegePlayers } from "../collegeLevel/players.ts";
import { moveCommittedProspects } from "../collegeLevel/setup.ts";
import { moveLegacySchoolLineups } from "../collegeLevel/lineup.ts";
import { moveLegacyCollegeHof } from "../collegeLevel/hallOfFame.ts";
import {
	addLegacyCollegeRows,
	isLegacyCollegeStatsRow,
} from "../collegeLevel/stats.ts";
import type {
	LegacyCollegeStatsRow,
	LegacySchoolSeason,
} from "../../../common/collegeTypes.ts";
import {
	isLegacySchoolSeason,
	legacySchoolSeasonRows,
} from "../collegeLevel/seasonRows.ts";
import {
	collegeScheduleOfLegacy,
	isLegacyCollegeGame,
	proGameOfLegacy,
} from "../../../common/collegeBox.ts";
import {
	isCollegeGid,
	isSchoolTid,
	rowOfCollegeAwards,
	schoolTid,
	sidOfTid,
	upgradeLegacyCollegeEvent,
} from "../../../common/college.ts";
import {
	isLegacySchool,
	schoolTeamRow,
} from "../../../common/collegeSchoolRow.ts";
import { applyFaceAgingToLeague } from "../player/applyFaceAgingToLeague.ts";
import type { IDBPDatabase } from "@dumbmatter/idb";
import {
	draft,
	finances,
	freeAgents,
	league,
	player,
	season,
	team,
} from "../index.ts";
import {
	DEFAULT_REAL_DRAFT_RATINGS,
	DEFAULT_STADIUM_CAPACITY,
	DEPTH_CHART_NAME,
	LEAGUE_DATABASE_VERSION,
	PHASE,
	PLAYER,
} from "../../../common/constants.ts";
import type {
	Conditions,
	Conf,
	Div,
	GameAttributesLeague,
	GameAttributesLeagueWithHistory,
	GetLeagueOptions,
	Phase,
	Player,
	PlayerWithoutKey,
	RealPlayerPhotos,
	RealTeamInfo,
	Team,
	TeamBasic,
	TeamSeasonWithoutKey,
	TeamStatsWithoutKey,
} from "../../../common/types.ts";
import type { NewLeagueTeam } from "../../../ui/views/NewLeague/types.ts";
import { CUMULATIVE_OBJECTS } from "./leagueFileObjects.ts";
import { Cache, connectLeague, idb } from "../../db/index.ts";
import {
	helpers,
	local,
	lock,
	sim,
	logEvent,
	toUI,
	updatePhase,
	updateStatus,
} from "../../util/index.ts";
import g, { wrapNewValueIfCurrentlyWrapped } from "../../util/g.ts";
import type { NewLeagueSettings, Settings } from "../../views/settings.ts";
import { getAutoTicketPriceByTid } from "../game/attendance.ts";
import addRelatives from "../realRosters/addRelatives.ts";
import loadDataBasketball from "../realRosters/loadData.basketball.ts";
import addDraftProspects from "./create/addDraftProspects.ts";
import { createRandomPlayers } from "./create/createRandomPlayers.ts";
import {
	openArrivedYears,
	seasonYearUnderWay,
} from "../player/dailyProgsLeague.ts";
import createCollegePlayers from "../college/createCollegePlayers.ts";
import getRealTeamPlayerData from "./create/getRealTeamPlayerData.ts";
import createGameAttributes from "./createGameAttributes.ts";
import initRandomDebutsForRandomPlayersLeague from "./initRandomDebutsForRandomPlayersLeague.ts";
import { putPastLooks } from "./realTeamInfoNow.ts";
import setRepeatSeason from "./setRepeatSeason.ts";
import processPlayerNewLeague from "./processPlayerNewLeague.ts";
import { getCurrentContract } from "../../../common/contracts.ts";
import {
	addContract,
	createContract,
	updateOwedByTids,
} from "../contract/index.ts";
import {
	applyLegacyReleasedPlayers,
	estimatePaymentTeams,
	type LegacyReleasedPlayer,
} from "../contract/convertLegacyContracts.ts";
import remove from "./remove.ts";
import { TOO_MANY_TEAMS_TOO_SLOW } from "../season/getInitialNumGamesConfDivSettings.ts";
import { DEFAULT_LEVEL, amountToLevel } from "../../../common/budgetLevels.ts";
import {
	colaUpdate,
	upgradeGamesVersion65,
	type LeagueDB,
	type LeagueDBStoreNames,
} from "../../db/connectLeague.ts";
import { getNumPlayersTradedAwayNormalized } from "../player/getNumPlayersTradedAwayNormalized.ts";
import { applyRealTeamInfo } from "../../../common/applyRealTeamInfo.ts";
import { realTeamLooks } from "../../../common/realTeamLooks.ts";
import {
	applyRealNational,
	applyRealAllStar,
	applyRealTrophy,
	applyRealLeagueLogos,
	applyRealLeagueNames,
	applyRealTeamLooks,
} from "../../util/courtPictures.ts";
import { applyRealGear } from "../../util/realGear.ts";
import { applyRealBalls } from "../../util/realBall.ts";
import { applyRealTrophyShapes } from "../../util/realTrophyShapes.ts";
import { applyRealShoes } from "../../util/realShoes.ts";
import { getMetaAttribute } from "../../db/metaAttributes.ts";
import { last } from "../../../common/utils.ts";
import { newLeagueGodModeLimits } from "../../util/newLeagueGodModeLimits.ts";
import { choice, shuffle } from "../../../common/random.ts";
import {
	updatePlayerAwards,
	type AwardByPlayerMigrate73,
} from "../../db/migrations/78/updatePlayerAwards.ts";
import { oldAwardsToNewAwards } from "../../db/migrations/78/oldAwardsToNewAwards.ts";
import { getOldAwardsByPlayer } from "../../db/migrations/78/getOldAwardsByPlayer.ts";
import { getNewAwardsByPlayer } from "../../db/migrations/78/getNewAwardsByPlayer.ts";
import { migrateScheduledEvents80 } from "../../db/migrations/80/migrate.ts";
import { unwrapGameAttribute } from "../../../common/unwrapGameAttribute.ts";

export type TeamInfo = TeamBasic & {
	disabled?: boolean;
	stadiumCapacity?: number;
	seasons?: TeamSeasonWithoutKey[];
	stats?: TeamStatsWithoutKey[];
};

const closeLeagueConnection = () => {
	// A PRIOR failed import can leave idb.league as a still-open handle to this
	// same lid (the worker survives the failure on desktop's SharedWorker, and
	// nothing else ever closes it). remove() only closes the handle when
	// the league is properly OPEN (g.lid matches), so a leaked handle would
	// block deleteDB forever ("Please close any other open tabs" with no other
	// tab open) or die mid-close. Close any dangling handle explicitly first.
	if (idb.league !== undefined && g.get("lid") === undefined) {
		try {
			idb.league.close();
		} catch {
			// Already closed/terminated - all we wanted.
		}
		// @ts-expect-error
		idb.league = undefined;
	}
};

const addLeagueMeta = async ({
	lid,
	name,
	teams,
	tid,
}: {
	lid: number;
	name: string;
	teams: Team[];
	tid: number;
}) => {
	const t = teams[tid]!;

	await idb.meta.add("leagues", {
		lid,
		name,
		tid,
		phaseText: "",
		teamName: t.name,
		teamRegion: t.region,
		heartbeatID: undefined,
		heartbeatTimestamp: undefined,
		difficulty: g.get("difficulty"),
		created: new Date(),
		lastPlayed: new Date(),
		startingSeason: g.get("startingSeason"),
		season: g.get("season"),
		imgURL: t.imgURLSmall ?? t.imgURL,
	});
};

export type PreProcessParams = {
	activeTids: number[];
	averagePopulation: number | undefined;
	hasRookieContracts: boolean | undefined;
	migrationData: {
		73?: {
			awardsToDelete: AwardByPlayerMigrate73[];
			awardsToSave: AwardByPlayerMigrate73[];
		};
	};
	noStartingInjuries: boolean;
	preserveAutoIncrementKeys: boolean;
	realPlayerPhotos: RealPlayerPhotos | undefined;
	realTeamInfo: RealTeamInfo | undefined;
	scoutingLevel: number;
	version: number | undefined;
};

// Per-device/personal state that must not travel between league-mates through a
// shared league file. A synced-league export includes the EXPORTING device's
// staged trade, saved trades, and trading-block shopping list; importing it to
// join the room would put a friend's personal state on this device (e.g. their
// team's trading block showing up on yours). The stores are skipped entirely on
// import - the app recreates pristine defaults where needed (the trade store's
// row 0 is created for the CHOSEN team when absent). Non-synced imports keep the
// old behavior: in single-player, restoring your own backup should restore
// everything. Mirrors DEVICE_LOCAL_STORES in sync/changeset.ts.
export const isDeviceLocalStoreForSyncedImport = (
	key: string,
	syncedLeagueFile: boolean,
) =>
	syncedLeagueFile &&
	(key === "trade" || key === "savedTrades" || key === "savedTradingBlock");

// Whether a new league's faces get their careers replayed (see catchUpFace).
// Random and real-player leagues draw every face at prospect age, so they need
// it. A league file brings its own faces - already lived, often picked by hand
// - and replaying the careers again regrows beards and redraws eyes and noses
// on every one of them.
export const shouldCatchUpFacesOnCreate = ({
	fileHasPlayers,
	realPlayers,
}: {
	fileHasPlayers: boolean;
	realPlayers: boolean;
}) => realPlayers || !fileHasPlayers;

// These objects have auto incrementing primary keys that aren't referenced by anything else, so it's safe to delete them when importing, and also prevents any issues from people manually editing league files and accidentally repeating a primary key, resulting in the latest one overwriting any earlier ones
const PRIMARY_KEYS_TO_DELETE: Record<string, string> = {
	messages: "mid",
	playerFeats: "fid",
	scheduledEvents: "id",
	teamSeasons: "rid",
	teamStats: "rid",
};

const preProcess = async (
	key: string,
	x: any,
	{
		activeTids,
		averagePopulation,
		hasRookieContracts,
		migrationData,
		noStartingInjuries,
		preserveAutoIncrementKeys,
		realPlayerPhotos,
		realTeamInfo,
		scoutingLevel,
		version,
	}: PreProcessParams,
) => {
	// A file exported from a SYNCED league is machine-generated (consistent,
	// unique keys) and its keys must survive the import: every device in a sync
	// room addresses records by these autoincrement keys, so renumbering them
	// here made the joining device's keys diverge from the rest of the room -
	// after which a synced write landed on whatever unrelated row held the
	// author's key, silently overwriting it (the "2000 season wiped for half the
	// teams" corruption). For any other file, keep deleting them: hand-edited
	// files can repeat a key, and renumbering is the safe default.
	const primaryKeyToDelete = PRIMARY_KEYS_TO_DELETE[key];
	if (primaryKeyToDelete !== undefined && !preserveAutoIncrementKeys) {
		delete x[primaryKeyToDelete];
	}

	if (key === "awards") {
		// Version 73 upgrade
		if (version !== undefined && version < 73) {
			// Quick sanity check in case awards is actually in the new format somehow
			if (!x.awards) {
				const newAwards = oldAwardsToNewAwards(x);

				migrationData[73] ??= {
					awardsToDelete: [],
					awardsToSave: [],
				};
				migrationData[73].awardsToDelete.push(...getOldAwardsByPlayer(x));
				migrationData[73].awardsToSave.push(...getNewAwardsByPlayer(newAwards));

				x = newAwards;
			}
		}
	} else if (key === "draftPicks") {
		if (typeof x.pick !== "number") {
			x.pick = 0;
		}
	} else if (key === "liveGamePlayByPlay") {
		// (An export can have them packed: makeExportStream.ts.)
		x = storedFromText(x);
	} else if (key === "games") {
		// Fix missing +/-, blocks against in boxscore
		if (__SPORT === "basketball") {
			if (x.teams[0].ba === undefined) {
				x.teams[0].ba = 0;
				x.teams[1].ba = 0;
			}
			for (const t of x.teams) {
				for (const p of t.players) {
					p.ba ??= 0;
					p.pm ??= 0;
				}
			}
		}
	} else if (key === "players") {
		x = await processPlayerNewLeague({
			p: x,
			activeTids,
			hasRookieContracts,
			noStartingInjuries,
			realPlayerPhotos,
			scoutingLevel,
			version,
		});
	} else if (key === "scheduledEvents") {
		if (averagePopulation !== undefined) {
			if (x.type === "expansionDraft") {
				for (const t of x.info.teams) {
					t.pop = averagePopulation;
				}
			} else if (x.type === "teamInfo" && x.info.pop !== undefined) {
				x.info.pop = averagePopulation;
			}
		}

		// This is not really needed, since applyRealTeamInfo is called again in processScheduledEvents. It's just to make it look more normal in the database, for when I eventually build a GUI editor for scheduled events.
		if (realTeamInfo) {
			if (x.type === "expansionDraft") {
				for (const t of x.info.teams) {
					applyRealTeamInfo(t, realTeamInfo, x.season);
				}
			} else if (x.type === "teamInfo") {
				applyRealTeamInfo(x.info, realTeamInfo, x.season);
			}
		}
	} else if (key === "playerFeats") {
		// Version 60 upgrade
		const score = x.score;
		if (
			x.won !== undefined &&
			x.result === undefined &&
			typeof score === "string"
		) {
			const pts = score.split("-").map((y) => Number.parseInt(y));
			let diff = -Infinity;
			if (
				pts[0] !== undefined &&
				!Number.isNaN(pts[0]) &&
				pts[1] !== undefined &&
				!Number.isNaN(pts[1])
			) {
				diff = pts[0] - pts[1];
			}

			x.result = diff === 0 ? "T" : x.won ? "W" : "L";

			delete x.won;
		}
	} else if (key === "playoffSeries") {
		// Version 69 upgrade
		if (x.byConf === true) {
			x.byConf = 2;
		}
	}

	return x;
};

type ExtraFromStream = {
	activePlayers: PlayerWithoutKey[];
	hasEvents: boolean;

	// From league files before p.contracts (version 75), where contracts owed to released players were in their own store
	legacyReleasedPlayers: LegacyReleasedPlayer[];

	teamHasRosterOrder: Set<number>;

	// From league files before college stat lines went into the players' own
	// stats (version 92): the old college stats store's rows.
	legacyCollegeStats: LegacyCollegeStatsRow[];

	// From league files before schools' seasons were pro team seasons (version
	// 94): the old schoolSeasons store's rows.
	legacySchoolSeasons: LegacySchoolSeason[];

	// The schools' rows of teams (a school's tid), with their seasons and
	// stats as a team's are in a file, and the schools of files before
	// schools were rows of teams (version 102, the old schools store): written
	// after the pro teams, which are the only ones made from the file's
	// teams.
	schools: any[];
};

// Not a store anymore (schools are rows of teams), but can be in old league
// files
const LEGACY_SCHOOLS = "schools" as LeagueDBStoreNames;

// Not a store anymore, but can be in old league files
const LEGACY_COLLEGE_STATS = "collegeStats" as LeagueDBStoreNames;

// Not a store anymore (schools' seasons are teamSeasons and teamStats rows),
// but can be in old league files
const LEGACY_SCHOOL_SEASONS = "schoolSeasons" as LeagueDBStoreNames;

// Not a store anymore (college games are in games), but can be in old league
// files
const LEGACY_COLLEGE_GAMES = "collegeGames" as LeagueDBStoreNames;

// Not a store anymore (the college schedule is rows of schedule), but can
// be in old league files
const LEGACY_COLLEGE_SCHEDULE = "collegeSchedule" as LeagueDBStoreNames;

// Not a store anymore (college awards are rows of awards, keyed apart:
// common/college.ts), but can be in old league files
const LEGACY_COLLEGE_AWARDS = "collegeAwards" as LeagueDBStoreNames;

// Not a store anymore (college feats are rows of playerFeats, with their
// schools' tids), but can be in old league files
const LEGACY_COLLEGE_FEATS = "collegeFeats" as LeagueDBStoreNames;

// Not a store anymore, but can be in old league files
const LEGACY_RELEASED_PLAYERS = "releasedPlayers" as LeagueDBStoreNames;

// Old files' stores that go into others now, as they're kept or not
const LEGACY_ALWAYS_READ = new Set<string>([
	LEGACY_COLLEGE_STATS,
	LEGACY_SCHOOL_SEASONS,
]);

// Whether createStream has any use for this part of a league file.
export const createStreamReadsKey = (
	key: string,
	keptKeys: Set<LeagueDBStoreNames>,
) => LEGACY_ALWAYS_READ.has(key) || keptKeys.has(key as LeagueDBStoreNames);

// College games from before they were in the games store (a league file's
// collegeGames): rows of games, kept with the box scores; its college
// schedule from before it was in the schedule store (collegeSchedule): rows
// of schedule; its college awards from before they were in the awards store
// (collegeAwards): rows of awards; its college feats from before they were in
// the playerFeats store (collegeFeats, the same shape): rows of playerFeats.
// Any other row as it is; undefined to skip it.
export const legacyCollegeGameRow = (
	key: LeagueDBStoreNames,
	value: any,
	keptKeys: Set<string>,
): { key: LeagueDBStoreNames; value: any } | undefined => {
	if (key === LEGACY_COLLEGE_SCHEDULE) {
		if (!keptKeys.has(key) || !keptKeys.has("schedule")) {
			return undefined;
		}
		return { key: "schedule", value: collegeScheduleOfLegacy(value) };
	}
	if (key === LEGACY_COLLEGE_AWARDS) {
		if (!keptKeys.has(key) || !keptKeys.has("awards")) {
			return undefined;
		}
		return { key: "awards", value: rowOfCollegeAwards(value) };
	}
	if (key === LEGACY_COLLEGE_FEATS) {
		if (!keptKeys.has(key) || !keptKeys.has("playerFeats")) {
			return undefined;
		}
		return { key: "playerFeats", value };
	}
	if (key !== LEGACY_COLLEGE_GAMES) {
		return { key, value };
	}
	if (!keptKeys.has(key) || !keptKeys.has("games")) {
		return undefined;
	}
	return {
		key: "games",
		value: isLegacyCollegeGame(value) ? proGameOfLegacy(value) : value,
	};
};

const getSaveToDB = ({
	buffer,
	keptKeys,
	maxGid,
	preProcessParams,
	saveTeamHistory,
	setLeagueCreationStatus,
}: {
	buffer: ImportBuffer;
	keptKeys: Set<LeagueDBStoreNames>;
	maxGid: number | undefined;
	preProcessParams: PreProcessParams;
	saveTeamHistory: ReturnType<typeof getSaveTeamHistory> | undefined;
	setLeagueCreationStatus: CreateStreamProps["setLeagueCreationStatus"];
}) => {
	const extraFromStream: ExtraFromStream = {
		activePlayers: [],
		hasEvents: false,
		legacyReleasedPlayers: [],
		teamHasRosterOrder: new Set(),
		legacyCollegeStats: [],
		legacySchoolSeasons: [],
		schools: [],
	};

	let currentScheduleGid = maxGid ?? -1;

	let prevKey: LeagueDBStoreNames | undefined;

	let currentPid = -1;

	const write = async ({
		key: keyIn,
		value: valueIn,
		bytes,
	}: {
		key: LeagueDBStoreNames;
		value: any;
		// Its size in the file, if it's from one
		bytes?: number;
	}) => {
		const row = legacyCollegeGameRow(keyIn, valueIn, keptKeys);
		if (!row) {
			return;
		}
		const key = row.key;
		const value = row.value;

		if (
			key === "teams" &&
			keptKeys.has("teams") &&
			typeof value?.tid === "number" &&
			isSchoolTid(value.tid)
		) {
			await saveTeamHistory?.(value, bytes);
			extraFromStream.schools.push(value);
			return;
		}
		if (key === LEGACY_SCHOOLS) {
			if (keptKeys.has(key) && isLegacySchool(value)) {
				await saveTeamHistory?.(value, bytes);
				extraFromStream.schools.push(value);
			}
			return;
		}
		if (key === "teams" && keptKeys.has("teams")) {
			// The team itself we already have from basicInfo
			await saveTeamHistory?.(value, bytes);
			return;
		}

		if (CUMULATIVE_OBJECTS.has(key) || key === "teams") {
			// Currently skipped:
			// - meta because it doesn't get written to DB
			// - gameAttributes/startingSeason/version/teams because we already have it from basicInfo.
			return;
		}

		// A synced-league file carries the EXPORTING device's per-device state
		// (staged trade, saved trades, trading block) - never import someone
		// else's onto this device.
		if (
			isDeviceLocalStoreForSyncedImport(
				key,
				preProcessParams.preserveAutoIncrementKeys,
			)
		) {
			return;
		}

		if (key !== prevKey) {
			// console.timeLog("createStream");
			// console.log("loading", key);
			setLeagueCreationStatus(`Processing ${key}...`);
			prevKey = key;
		}

		// Overwrite schedule with known safe gid (higher than any game) in case it is somehow conflicting with games, because schedule gids are not referenced anywhere else but game gids are
		// Skipped for synced-league files (preserveAutoIncrementKeys): the room
		// addresses schedule rows by these gids (games played delete their
		// schedule row by gid), so renumbering them here would make every
		// subsequent synced schedule delete hit the wrong row on this device.
		// A machine-generated export can't have the games/schedule gid
		// conflict this guards against anyway.
		// (College games keep theirs: numbered on their own, common/college.ts.)
		if (
			key === "schedule" &&
			keptKeys.has("schedule") &&
			!preProcessParams.preserveAutoIncrementKeys &&
			!isCollegeGid(value.gid)
		) {
			currentScheduleGid += 1;
			value.gid = currentScheduleGid;
		}

		if (key === "events" && keptKeys.has("events")) {
			extraFromStream.hasEvents = true;
			// (An older build's college news, on BBGM's types now.)
			upgradeLegacyCollegeEvent(value);
		}

		if (key === LEGACY_SCHOOL_SEASONS) {
			if (keptKeys.has("teamSeasons") && isLegacySchoolSeason(value)) {
				extraFromStream.legacySchoolSeasons.push(value);
			}
			return;
		}

		if (key === LEGACY_COLLEGE_STATS) {
			if (keptKeys.has("players") && isLegacyCollegeStatsRow(value)) {
				extraFromStream.legacyCollegeStats.push(value);
			}
			return;
		}

		if (key === LEGACY_RELEASED_PLAYERS) {
			if (keptKeys.has(key) && keptKeys.has("players")) {
				extraFromStream.legacyReleasedPlayers.push(value);
			}
			return;
		}

		const isPlayers = key === "players" && keptKeys.has("players");

		if (isPlayers) {
			if (value.pid === undefined) {
				currentPid += 1;
				value.pid = currentPid;
			} else if (value.pid > currentPid) {
				currentPid = value.pid;
			}
		}

		if (keptKeys.has(key)) {
			const processed = await preProcess(key, value, preProcessParams);

			if (
				isPlayers &&
				(processed.tid >= PLAYER.UNDRAFTED ||
					processed.tid === PLAYER.UNDRAFTED_FANTASY_TEMP)
			) {
				extraFromStream.activePlayers.push(processed);

				if (__SPORT !== "basketball" || typeof value.rosterOrder === "number") {
					extraFromStream.teamHasRosterOrder.add(value.tid);
				}
			} else {
				await buffer.add(key, processed, bytes);
			}
		}
	};

	const close = async () => {
		await buffer.finalize();
	};

	return {
		close,
		extraFromStream,
		write,
	};
};

const finalizeStartingSeason = (
	startingSeasonFromFile: number | undefined,
	startingSeasonFromInput: string | undefined,
) => {
	if (startingSeasonFromFile !== undefined) {
		return startingSeasonFromFile;
	}

	if (startingSeasonFromInput) {
		const startingSeason2 = Number.parseInt(startingSeasonFromInput);
		if (!Number.isNaN(startingSeason2)) {
			return startingSeason2;
		}
	}

	return new Date().getFullYear();
};

type GameAttributeOverrides = Partial<Record<keyof GameAttributesLeague, any>>;

const finalizeGameAttributes = ({
	conditions,
	gameAttributes,
	gameAttributeOverrides,
	getLeagueOptions,
	randomization,
	startingSeason,
	teamsCameFromFile,
	teamInfos,
	tid,
	version,
}: {
	conditions?: Conditions;
	gameAttributes: any;
	gameAttributeOverrides: GameAttributeOverrides;
	getLeagueOptions: GetLeagueOptions | undefined;
	randomization:
		| "none"
		| "shuffle"
		| "debuts"
		| "debutsKeepCurrent"
		| "debutsForever"
		| "debutsForeverKeepCurrent";
	startingSeason: number;
	teamsCameFromFile: boolean;
	teamInfos: TeamInfo[];
	tid: number;
	version: number | undefined;
}) => {
	const finalized = {
		...gameAttributes,
	};

	for (const key of helpers.keys(gameAttributeOverrides)) {
		let phase = finalized.phase ?? PHASE.PRESEASON;
		if (phase < 0) {
			if (finalized.nextPhase !== undefined) {
				phase = finalized.nextPhase;
			}
		}

		// If we're overriding a value with history, keep the history
		finalized[key] = wrapNewValueIfCurrentlyWrapped(
			finalized,
			key,
			gameAttributeOverrides[key],
			{
				season: finalized.season ?? startingSeason,
				phase,
			},
		);
	}

	if (
		(randomization === "debutsForever" ||
			randomization === "debutsForeverKeepCurrent") &&
		finalized.randomDebutsForever === undefined
	) {
		finalized.randomDebutsForever = 1;
	}

	if (
		getLeagueOptions?.type === "real" &&
		getLeagueOptions?.realStats === "all"
	) {
		let start = finalized.season;
		if (getLeagueOptions.phase > PHASE.PLAYOFFS) {
			start += 1;
		}

		// startingSeason is 1947, so use userTid history to denote when user actually started managing team
		finalized.userTid = [
			{ start: -Infinity, value: PLAYER.DOES_NOT_EXIST },
			{
				start,
				value: tid,
			},
		];
	}

	// Check if we need to set godModeInPast because some custom teams are too powerful
	if (!teamsCameFromFile) {
		// Only for new leagues, not created from file!

		let godModeInPastOverride = false;
		const godModeLimits = newLeagueGodModeLimits();
		for (const t of teamInfos) {
			if (t.pop > godModeLimits.pop) {
				godModeInPastOverride = true;
				break;
			}
			if (
				t.stadiumCapacity !== undefined &&
				t.stadiumCapacity > godModeLimits.stadiumCapacity
			) {
				godModeInPastOverride = true;
				break;
			}
		}
		if (godModeInPastOverride) {
			finalized.godModeInPast = true;
		}
	}

	// Also mutates teamInfos
	const finalized2 = createGameAttributes(
		{
			gameAttributesInput: finalized,
			startingSeason,
			teamInfos,
			userTid: tid,
			version,
		},
		conditions,
	);

	return finalized2;
};

const finalizeDBExceptPlayers = async ({
	db,
	teamSeasons,
	teamStats,
	teams,
}: {
	db: IDBPDatabase<LeagueDB>;
	teamSeasons: TeamSeasonWithoutKey[];
	teamStats: TeamStatsWithoutKey[];
	teams: Team[];
}) => {
	const tx = db.transaction(
		["games", "schedule", "teamSeasons", "teamStats", "teams", "trade"],
		"readwrite",
	);

	const tradeStore = tx.objectStore("trade");
	const trade = await tradeStore.get(0);
	if (!trade) {
		const tid = g.get("userTid");
		await tradeStore.add({
			rid: 0,
			teams: [
				{
					tid,
					pids: [],
					pidsExcluded: [],
					dpids: [],
					dpidsExcluded: [],
				},
				{
					// Load initial trade view with the lowest-numbered non-user team (so, either 0 or 1).
					tid: tid === 0 ? 1 : 0,
					pids: [],
					pidsExcluded: [],
					dpids: [],
					dpidsExcluded: [],
				},
			],
		});
	}

	// Don't await each put individually, since that is slow when there are many rows
	const promises: Promise<unknown>[] = [];

	// Handle schedule with no "day" property
	const scheduleStore = tx.objectStore("schedule");
	const schedule = await scheduleStore.getAll();
	if (schedule.length > 0) {
		const missingDay = schedule.some(
			(matchup) => typeof matchup.day !== "number",
		);

		if (missingDay) {
			const gamesThisSeason = await tx
				.objectStore("games")
				.index("season")
				.getAll(g.get("season"));

			const updatedSchedule = season.addDaysToSchedule(
				schedule,
				gamesThisSeason,
			);

			for (const game of updatedSchedule) {
				promises.push(scheduleStore.put(game));
			}
		}
	}
	const teamsStore = tx.objectStore("teams");
	for (const t of teams) {
		promises.push(teamsStore.put(t));
	}

	const teamSeasonsStore = tx.objectStore("teamSeasons");
	for (const ts of teamSeasons) {
		promises.push(teamSeasonsStore.put(ts));
	}

	const teamStatsStore = tx.objectStore("teamStats");
	for (const ts of teamStats) {
		promises.push(teamStatsStore.put(ts));
	}

	promises.push(tx.done);

	await Promise.all(promises);
};

const confirmSequential = <Key extends string>(
	objs: Record<Key, unknown>[],
	key: Key,
	objectName: string,
) => {
	const values = new Set<number>();

	for (const obj of objs) {
		const value = obj[key];

		if (typeof value !== "number") {
			throw new Error(`Missing or invalid ${key} for ${objectName}`);
		}

		values.add(value);
	}

	for (let i = 0; i < values.size; i++) {
		if (!values.has(i)) {
			throw new Error(
				`${key} values must be sequential with no gaps starting from 0, but no ${objectName} has a value of ${i}`,
			);
		}
	}
};

// Decide whether imported teamSeasons rows keep their `rid`s. Preservation is
// all-or-nothing: it's only safe when EVERY row carries a unique numeric rid
// (a machine-generated export always does). Any inconsistency - a missing rid,
// a duplicate - falls back to stripping them all so IndexedDB renumbers, since
// a partial preserve could silently drop rows (two rows, one key).
export const applyTeamSeasonRidPolicy = (
	teamSeasons: { rid?: unknown }[],
	preserveAutoIncrementKeys: boolean,
) => {
	let preserve = preserveAutoIncrementKeys;
	if (preserve) {
		const rids = new Set();
		for (const teamSeason of teamSeasons) {
			if (typeof teamSeason.rid !== "number" || rids.has(teamSeason.rid)) {
				preserve = false;
				break;
			}
			rids.add(teamSeason.rid);
		}
	}

	if (!preserve) {
		for (const teamSeason of teamSeasons) {
			delete teamSeason.rid;
		}
	}
};

const applyRealTeamInfoToSeasons = (
	teamSeasons: any[],
	realTeamInfo: RealTeamInfo,
	srID: string | undefined,
) => {
	for (const teamSeason of teamSeasons) {
		applyRealTeamInfo(teamSeason, realTeamInfo, teamSeason.season, {
			srIDOverride: teamSeason.srID ?? srID,
		});
	}
};

// A team's seasons and stats from a file, as they're saved now.
const processTeamHistory = (
	// Its row in the file, or as much of it as this needs
	teamInfo: any,
	t: Team,
	version: number | undefined,
) => {
	let teamSeasonsLocal: TeamSeasonWithoutKey[];

	if (teamInfo.seasons) {
		teamSeasonsLocal = teamInfo.seasons;
		const last = teamSeasonsLocal.at(-1);

		// This used to check for `last.season !== g.get("season")` but that is a false positive when re-activating teams in the offseason such as with an expansion draft
		if (
			last &&
			(last.season > g.get("season") || last.season === undefined) &&
			!t.disabled
		) {
			last.season = g.get("season");

			// Remove any past seasons that claim to be from this season or a future season
			teamSeasonsLocal = [
				...teamSeasonsLocal.filter((ts) => ts.season < last.season),
				last,
			];
		}

		for (const teamSeason of teamSeasonsLocal) {
			// Version 55 upgrade
			// Move the amount to root, no more storing rank
			for (const type of ["revenues", "expenses"] as const) {
				if (teamSeason[type]) {
					for (const key of Object.keys(teamSeason[type])) {
						const value = (teamSeason[type] as any)[key];
						if (typeof value !== "number") {
							(teamSeason[type] as any)[key] = value?.amount ?? 0;
						}
					}
				}
			}
			if (!teamSeason.expenseLevels) {
				// Compute historical expense levels, assuming budget was the same as it is now. In theory could come up with a better estimate from expenses, but historical salary cap data is not stored so it wouldn't be perfect, and also who cares
				const expenseLevelsKeys = [
					"coaching",
					"facilities",
					"health",
					"scouting",
				] as const;
				teamSeason.expenseLevels = {} as any;
				const gp = helpers.getTeamSeasonGp({
					// This is needed in case teamSeason is still partial
					won: teamSeason.won ?? 0,
					lost: teamSeason.lost ?? 0,
					tied: teamSeason.tied ?? 0,
					otl: teamSeason.otl ?? 0,
				});
				for (const key of expenseLevelsKeys) {
					// Careful, teamSeason.tid might not be defined for imported leagues yet!
					teamSeason.expenseLevels[key] =
						gp * (t.budget?.[key] ?? DEFAULT_LEVEL);
				}
			}

			// Version 68 upgrade
			if (version !== undefined && version < 68) {
				const keys = ["imgURL", "imgURLSmall"] as const;
				for (const key of keys) {
					if (teamSeason[key] === "/img/logos-primary/CHI.svg") {
						teamSeason[key] = "/img/logos-primary/CHW.svg";
					} else if (teamSeason[key] === "/img/logos-secondary/CHI.svg") {
						teamSeason[key] = "/img/logos-secondary/CHW.svg";
					}
				}
			}

			// See similar code in team.getFormattedAll
			const copyFromTeamIfUndefined = [
				// For upgrades, or manually edited league files
				"cid",
				"did",
				"region",
				"name",
				"abbrev",
				"imgURL",
				"colors",
				"jersey",

				// These ones too, they might be on team object but for very old leagues they aren't. This is not for upgrades, since these being on the root is new, they were always on teamSeason
				"pop",
				"stadiumCapacity",
			] as const;
			for (const key of copyFromTeamIfUndefined) {
				// @ts-expect-error
				teamSeason[key] ??= t[key];
			}

			const defaultZero = [
				"gpHome",
				"att",
				"won",
				"lost",
				"tied",
				"otl",
				"wonHome",
				"lostHome",
				"tiedHome",
				"otlHome",
				"wonAway",
				"lostAway",
				"tiedAway",
				"otlAway",
				"wonDiv",
				"lostDiv",
				"tiedDiv",
				"otlDiv",
				"wonConf",
				"lostConf",
				"tiedConf",
				"otlConf",
				"streak",
				"payrollEndOfSeason",
				"numPlayersTradedAway",
			] as const;
			for (const key of defaultZero) {
				teamSeason[key] ??= 0;
			}

			// Keep these in sync with genSeasonRow
			teamSeason.cash ??= 10000;
			teamSeason.hype ??= Math.random();
			teamSeason.pop ??= 1;
			teamSeason.stadiumCapacity ??= DEFAULT_STADIUM_CAPACITY;
			teamSeason.playoffRoundsWon ??= -1;
			teamSeason.lastTen ??= [];
			teamSeason.ownerMood ??= {
				wins: 0,
				playoffs: 0,
				money: 0,
			};
			teamSeason.revenues ??= {
				luxuryTaxShare: 0,
				merch: 0,
				sponsor: 0,
				ticket: 0,
				nationalTv: 0,
				localTv: 0,
			};
			teamSeason.expenses ??= {
				salary: 0,
				luxuryTax: 0,
				minTax: 0,
				scouting: 0,
				coaching: 0,
				health: 0,
				facilities: 0,
			};
			teamSeason.expenseLevels ??= {
				scouting: 0,
				coaching: 0,
				health: 0,
				facilities: 0,
			};
		}
	} else if (!t.disabled) {
		const row = team.genSeasonRow(t);
		row.pop = teamInfo.pop;
		row.stadiumCapacity = teamInfo.stadiumCapacity;
		teamSeasonsLocal = [row];
	} else {
		teamSeasonsLocal = [];
	}

	for (const teamSeason of teamSeasonsLocal) {
		teamSeason.tid = t.tid;

		if (typeof teamSeason.stadiumCapacity !== "number") {
			teamSeason.stadiumCapacity =
				t.stadiumCapacity !== undefined
					? t.stadiumCapacity
					: g.get("defaultStadiumCapacity");
		}
	}

	// Like teamSeasons above, ignore any stats rows that claim to be from a future season. Otherwise they would sit unused until the league reaches that season, and then there would be two rows for the same season.
	const teamStatsLocal: TeamStatsWithoutKey[] = (teamInfo.stats ?? []).filter(
		(ts: TeamStatsWithoutKey) => ts.season <= g.get("season"),
	);

	for (const ts of teamStatsLocal) {
		ts.tid = t.tid;

		if (__SPORT === "basketball") {
			if (
				(typeof ts.oppBlk !== "number" || Number.isNaN(ts.oppBlk)) &&
				ts.ba !== undefined
			) {
				ts.oppBlk = ts.ba;
				delete ts.ba;
			}

			if (typeof ts.oppBlk !== "number" || Number.isNaN(ts.oppBlk)) {
				ts.oppBlk = 0;
			}
		}
	}

	return { teamSeasons: teamSeasonsLocal, teamStats: teamStatsLocal };
};

// (tid, season) has to be unique, otherwise it's an error when saving to IndexedDB
const makeTeamSeasonsUniqueCheck = () => {
	const seasonsByTid = new Map<number, Set<number>>();
	return (teamSeasons: { tid: number; season: number }[]) => {
		const errorCounts: Record<string, number> = {};
		for (const { tid, season } of teamSeasons) {
			let seasons = seasonsByTid.get(tid);
			if (!seasons) {
				seasons = new Set();
				seasonsByTid.set(tid, seasons);
			}
			if (seasons.has(season)) {
				const uniqueKey = `${tid}/${season}`;
				errorCounts[uniqueKey] ??= 1;
				errorCounts[uniqueKey] += 1;
			}
			seasons.add(season);
		}

		const errors = Object.entries(errorCounts);
		if (errors.length > 0) {
			throw new Error(
				`Duplicate team season entries for the following tid/season combinations: ${errors.map(([key, count]) => `${key}${count > 2 ? ` (${count} times)` : ""}`).join(", ")}`,
			);
		}
	};
};

// Saves what a league file's team rows say of their past, pro teams and
// schools, as the rows come. A league hundreds of seasons old has more of it
// than fits in a phone's memory.
const getSaveTeamHistory = ({
	averagePopulation,
	buffer,
	preserveAutoIncrementKeys,
	realTeamInfo,
	teamInfos,
	teams,
	version,
}: {
	averagePopulation: number | undefined;
	buffer: ImportBuffer;
	preserveAutoIncrementKeys: boolean;
	realTeamInfo: RealTeamInfo | undefined;
	teamInfos: any[];
	teams: Team[];
	version: number | undefined;
}) => {
	const checkUnique = makeTeamSeasonsUniqueCheck();

	// The pro teams' rows come in the order that basicInfo has them in
	let i = -1;

	// Takes the history off the row
	return async (row: any, bytes: number | undefined) => {
		const { seasons, stats } = row;
		delete row.seasons;
		delete row.stats;

		let teamSeasons: any[];
		let teamStats: any[];
		if (isSchoolTid(row.tid) || isLegacySchool(row)) {
			const tid = schoolTid(row.sid ?? sidOfTid(row.tid));
			teamSeasons = Array.isArray(seasons) ? seasons : [];
			teamStats = Array.isArray(stats) ? stats : [];
			for (const ts of [...teamSeasons, ...teamStats]) {
				ts.tid = tid;
			}
		} else {
			i += 1;
			const last = seasons?.at(-1);
			if (last && averagePopulation !== undefined) {
				last.pop = averagePopulation;
			}
			const teamInfo = teamInfos[i];
			if (seasons && realTeamInfo) {
				applyRealTeamInfoToSeasons(seasons, realTeamInfo, teamInfo.srID);
			}
			({ teamSeasons, teamStats } = processTeamHistory(
				{ ...teamInfo, seasons, stats },
				teams[i]!,
				version,
			));
		}

		checkUnique(teamSeasons);

		// Synced-league files keep their rids: the whole sync room addresses rows by them (renumbering here is what made a joining device's rids diverge and let synced writes overwrite unrelated seasons). Other files get them stripped, so IndexedDB renumbers.
		const rows = teamSeasons.length + teamStats.length;
		const rowBytes = bytes === undefined ? undefined : bytes / rows;
		for (const [store, storeRows] of [
			["teamSeasons", teamSeasons],
			["teamStats", teamStats],
		] as const) {
			for (const ts of storeRows) {
				if (!preserveAutoIncrementKeys) {
					delete ts.rid;
				}
				await buffer.add(store, ts, rowBytes);
			}
		}
	};
};

const processTeamInfos = async ({
	gameAttributes,
	preserveAutoIncrementKeys,
	realTeamInfo,
	teamInfos,
	userTid,
	version,
}: {
	gameAttributes: {
		salaryCap: number;
		season: number;
	};
	preserveAutoIncrementKeys: boolean;
	realTeamInfo: RealTeamInfo | undefined;
	teamInfos: any[];
	userTid: number;
	version: number | undefined;
}) => {
	const { salaryCap, season } = gameAttributes;

	if (realTeamInfo) {
		for (const t of teamInfos) {
			applyRealTeamInfo(t, realTeamInfo, season);

			// This is especially needed for new real players leagues started after the regular season. Arguably makes sense to always do, for consistency, since applyRealTeamInfo will overwrite even existing data for a team.
			if (t.seasons) {
				applyRealTeamInfoToSeasons(t.seasons, realTeamInfo, t.srID);
			}
		}
	}

	// If these are teams uploaded from a sport with depth (like FBGM) to a sport without depth (like BBGM) need to remove depth
	if (DEPTH_CHART_NAME === undefined) {
		for (const t of teamInfos) {
			if (Object.hasOwn(t, "depth")) {
				delete t.depth;
			}
		}
	}

	// Version 55 upgrade
	for (const t of teamInfos) {
		if (t.budget) {
			for (const key of Object.keys(t.budget)) {
				const value = t.budget[key];
				if (typeof value !== "number") {
					if (key === "ticketPrice") {
						t.budget[key] = value.amount;
					} else {
						t.budget[key] = amountToLevel(
							value?.amount ?? DEFAULT_LEVEL,
							salaryCap,
						);
					}
				}
			}

			// initialBudget will be created in team.generate below
		}

		// Version 72 upgrade
		colaUpdate(t);
	}

	// Version 68 upgrade
	if (version !== undefined && version < 68) {
		const keys = ["imgURL", "imgURLSmall"] as const;
		for (const t of teamInfos) {
			for (const key of keys) {
				if (t[key] === "/img/logos-primary/CHI.svg") {
					t[key] = "/img/logos-primary/CHW.svg";
				} else if (t[key] === "/img/logos-secondary/CHI.svg") {
					t[key] = "/img/logos-secondary/CHW.svg";
				}
			}
		}
	}

	// Version 69 upgrade
	if (version !== undefined && version < 69) {
		for (const t of teamInfos) {
			if (t.pop === undefined || t.stadiumCapacity === undefined) {
				const teamSeason = t.seasons?.at(-1);
				t.pop = teamSeason?.pop ?? 1;
				t.stadiumCapacity = teamSeason?.pop ?? DEFAULT_STADIUM_CAPACITY;
			}
		}
	}

	const teams = teamInfos.map((t) => team.generate(t));

	const teamSeasons: TeamSeasonWithoutKey[] = [];
	const teamStats: TeamStatsWithoutKey[] = [];

	let scoutingLevel: number | undefined;

	for (const [i, t] of teams.entries()) {
		const history = processTeamHistory(teamInfos[i], t, version);
		for (const ts of history.teamSeasons) {
			teamSeasons.push(ts);
		}
		for (const ts of history.teamStats) {
			teamStats.push(ts);
		}

		// Save scoutingLevel for later
		if (i === userTid) {
			scoutingLevel = await finances.getLevelLastThree("scouting", {
				t,
				teamSeasons: history.teamSeasons,
			});
		}
	}

	makeTeamSeasonsUniqueCheck()(teamSeasons);

	if (scoutingLevel === undefined) {
		throw new Error("scoutingLevel should be defined");
	}

	applyTeamSeasonRidPolicy(teamSeasons, preserveAutoIncrementKeys);

	return {
		scoutingLevel,
		teams,
		teamSeasons,
		teamStats,
	};
};

// Old league files have contracts owed to released players in their own store, which now go in the players' contracts
const applyLegacyReleasedPlayersToPlayers = async (
	players: Player[],
	legacyReleasedPlayers: ExtraFromStream["legacyReleasedPlayers"],
) => {
	const legacyReleasedPlayersByPid = Map.groupBy(
		legacyReleasedPlayers,
		(rp) => rp.pid,
	);
	const leagueState = {
		fractionCurrentSeasonPaid: 0,
		phase: g.get("phase"),
		season: g.get("season"),
	};

	const apply = (p: Player, releasedPlayers: LegacyReleasedPlayer[]) => {
		applyLegacyReleasedPlayers({
			contractDemand: p.contractDemand,
			contracts: p.contracts,
			leagueState,
			releasedPlayers,
			releaseEvents: [],
			tid: p.tid,
		});
		estimatePaymentTeams({
			contracts: p.contracts,
			currentTid: p.tid >= 0 ? p.tid : undefined,
			payerInfo: {
				stats: p.stats,
				transactions: p.transactions ?? [],
			},
		});
		updateOwedByTids(p);
	};

	// Active players are in the cache, but their objects are still being modified, so they are saved later
	for (const p of players) {
		const releasedPlayers = legacyReleasedPlayersByPid.get(p.pid);
		if (releasedPlayers) {
			legacyReleasedPlayersByPid.delete(p.pid);
			apply(p, releasedPlayers);
		}
	}

	// Released players who are not active anymore (like if they retired) were already saved. Now that they're owed money, they belong in the cache.
	for (const [pid, releasedPlayers] of legacyReleasedPlayersByPid) {
		const p = await idb.league.get("players", pid);
		if (p) {
			apply(p, releasedPlayers);
			await idb.cache.players.put(p);
		}
	}
};

// Old league files' college stat lines (their own store before version 92)
// into the players' own stats, as rows with their schools' tids.
const applyLegacyCollegeStats = async (rows: LegacyCollegeStatsRow[]) => {
	for (const [pid, olds] of Map.groupBy(rows, (row) => row.pid)) {
		const cached = await idb.cache.players.get(pid);
		if (cached) {
			addLegacyCollegeRows(cached, olds);
			await idb.cache.players.put(cached);
			continue;
		}
		const p = await idb.league.get("players", pid);
		if (p) {
			addLegacyCollegeRows(p, olds);
			await idb.league.put("players", p);
		}
	}
};

// Players on a team who don't have a contract yet, like random players, sign their contract demand. Except unsigned draft picks, who will sign during the re-signing phase.
const finalizeContract = (p: PlayerWithoutKey, phase: Phase) => {
	const rookieContract = !!(p as any).rookieContract;
	delete (p as any).rookieContract;

	if (p.contractDemand) {
		delete p.contractDemand.temp;
		if (rookieContract) {
			p.contractDemand.rookie = true;
		}
	}

	if (p.tid < 0) {
		return;
	}

	const currentContract = getCurrentContract(p);
	if (currentContract) {
		if (rookieContract && currentContract.type === "unknown") {
			currentContract.type = "rookie";
		}
	} else if (p.contractDemand) {
		const unsignedDraftPick =
			p.draft.year === g.get("season") &&
			phase >= PHASE.DRAFT &&
			p.contractDemand.exp <= g.get("season");
		if (!unsignedDraftPick) {
			const contract = createContract({
				contract: p.contractDemand,
				type: p.contractDemand.rookie ? "rookie" : "unknown",
			});
			addContract(p, contract);
		}
	}
};

const finalizeActivePlayers = async ({
	fileHasPlayers,
	legacyReleasedPlayers,
	phase,
}: {
	fileHasPlayers: boolean;
	legacyReleasedPlayers: ExtraFromStream["legacyReleasedPlayers"];
	phase: Phase;
}) => {
	// If no players were uploaded in custom league file, add some relatives!
	if (!fileHasPlayers && g.get("numTeams") < TOO_MANY_TEAMS_TOO_SLOW) {
		const players0 = await idb.cache.players.getAll();
		for (const p of players0) {
			await player.addRelatives(p);
		}
	}

	// A new loop, because addRelatives updates the database
	const players1 = await idb.cache.players.getAll();
	for (const p of players1) {
		if (fileHasPlayers) {
			// Fix jersey numbers, which matters for league files where that data might be invalid (conflicts) or incomplete. Important to do this here at the end, so incomplete jersey numbers can be filled in with full knowledge of any teammate jersey numbers, otherwise you might randomly pick one on import and have that unknowingly conflict with a manually specified one
			if (
				p.tid >= 0 &&
				p.jerseyNumber === undefined &&
				phase <= PHASE.PLAYOFFS
			) {
				player.setJerseyNumber(p, await player.genJerseyNumber(p));
			}
		}

		await player.updateValues(p);
	}

	// Before normalizeContractDemands, so payrolls include these contracts
	if (legacyReleasedPlayers.length > 0) {
		await applyLegacyReleasedPlayersToPlayers(players1, legacyReleasedPlayers);
	}
	for (const p of players1) {
		// Contract demands that will be normalized become contracts after that
		if (!p.contractDemand?.temp) {
			finalizeContract(p, phase);
		}
	}

	// players1 are the objects stored in the cache, so mutations above are already visible to cache reads. This just marks them as dirty
	await idb.cache.players.putAll(players1);

	const pidsToNormalize = players1
		.filter((p) => p.contractDemand?.temp)
		.map((p) => p.pid);
	await freeAgents.normalizeContractDemands({
		type: "newLeague",
		pids: pidsToNormalize,
	});

	// WHY IS THIS NEEDED? Can't use players0 because the addRelatives call above might make a copy of a player object and write it to the cache, in which case the prior objects for those players in players0 will be stale.
	const players = await idb.cache.players.getAll();

	// Adjustment for hard cap - lower contracts of random players for teams above cap. Their contract demands become their contracts below.
	if (!fileHasPlayers) {
		const tidsOverCap =
			await freeAgents.lowerContractDemandsForHardCap(players);
		if (tidsOverCap.length > 0) {
			throw new Error(
				"Invalid combination of salaryCapType, salaryCap, and minContract - a team full of min contract players is still over the hard cap",
			);
		}
	}

	for (const p of players) {
		finalizeContract(p, phase);
	}

	// Maybe not needed, but let's be sure
	await idb.cache.players.putAll(players);
};

type CreateStreamProps = {
	conditions?: Conditions;
	confs: Conf[];
	divs: Div[];
	fromFile: {
		gameAttributes: Record<string, unknown> | undefined;
		hasRookieContracts: boolean;
		// True when the file carries a sync checkpoint (meta.syncCheckpoint), i.e.
		// it's a machine-generated export of a synced league being (re)imported to
		// join its room. Autoincrement primary keys are then PRESERVED instead of
		// renumbered, so this device addresses records by the same keys as every
		// other device in the room.
		hasSyncCheckpoint?: boolean;
		// And its teams' seasons and stats all have rids of their own
		teamRidsUnique?: boolean;
		maxGid: number | undefined;
		startingSeason: number | undefined;
		teams: any[] | undefined;
		version: number | undefined;
	};
	getLeagueOptions: GetLeagueOptions | undefined;
	keptKeys: Set<LeagueDBStoreNames>;
	lid: number;
	name: string;
	setLeagueCreationStatus: (status: string) => void;
	settings: NewLeagueSettings;
	shuffleRosters: boolean;
	startingSeasonFromInput: string | undefined;
	teamsFromInput: NewLeagueTeam[];
	tid: number;
};

const isRandomDebuts = (randomization: Settings["randomization"]) =>
	randomization === "debuts" ||
	randomization === "debutsKeepCurrent" ||
	randomization === "debutsForever" ||
	randomization === "debutsForeverKeepCurrent";

const beforeDBStream = async ({
	conditions,
	confs,
	divs,
	fromFile,
	getLeagueOptions,
	keptKeys,
	lid,
	settings,
	startingSeasonFromInput,
	teamsFromInput,
	tid,
}: Pick<
	CreateStreamProps,
	| "conditions"
	| "confs"
	| "divs"
	| "fromFile"
	| "getLeagueOptions"
	| "keptKeys"
	| "lid"
	| "settings"
	| "startingSeasonFromInput"
	| "teamsFromInput"
	| "tid"
>) => {
	// These wouldn't be needed here, except the beforeView logic is fucked up
	sim.reset();
	lock.reset();
	local.reset();

	// Single out all the weird settings that don't go directly into gameAttributes
	const {
		noStartingInjuries,
		randomization,
		repeatSeason,

		// realStats is already in getLeagueOptions
		realStats,

		...otherSettings
	} = settings;

	const gameAttributeOverrides: GameAttributeOverrides = {
		...otherSettings,
		confs,
		divs,
	};

	// This setting is allowed to be undefined, so make it that way when it does nothing - it's only used for real players leagues and random debuts
	if (getLeagueOptions?.type !== "real" && !isRandomDebuts(randomization)) {
		delete gameAttributeOverrides.realDraftRatings;
	}

	const startingSeason = finalizeStartingSeason(
		fromFile.startingSeason,
		startingSeasonFromInput,
	);

	const filteredFromFile = {
		teams:
			!!fromFile.teams && keptKeys.has("teams") ? fromFile.teams : undefined,
		gameAttributes:
			!!fromFile.gameAttributes && keptKeys.has("gameAttributes")
				? fromFile.gameAttributes
				: undefined,
	};

	let teamInfos = helpers.addPopRank(filteredFromFile.teams ?? teamsFromInput);
	for (const t of teamInfos) {
		for (const key of ["imgURL", "imgURLSmall"] as const) {
			if (typeof t[key] === "string") {
				t[key] = helpers.stripBbcode(t[key]);
			}
		}
	}

	// Validation of some identifiers
	confirmSequential(teamInfos, "tid", "team");

	const gameAttributes = finalizeGameAttributes({
		conditions,
		// Use fromFile.gameAttributes in addition to gameAttributeOverrides because it preserves history and any non-standard settings
		gameAttributes: filteredFromFile.gameAttributes ?? {},
		gameAttributeOverrides,
		getLeagueOptions,
		randomization,
		startingSeason,
		teamsCameFromFile: !!filteredFromFile.teams,
		teamInfos,
		tid,
		version: fromFile.version,
	});

	let averagePopulation: number | undefined;
	if (gameAttributes.equalizeRegions) {
		let totalPopulation = 0;
		for (const t of teamInfos) {
			totalPopulation += t.pop;
		}

		// Round to 2 digits
		averagePopulation =
			Math.round((totalPopulation / teamInfos.length) * 100) / 100;

		for (const t of teamInfos) {
			t.pop = averagePopulation;

			const last = t.seasons?.at(-1);
			if (last) {
				last.pop = t.pop;
			}
		}
		teamInfos = helpers.addPopRank(teamInfos);
	}

	const { realPlayerPhotos, realTeamInfo } = await getRealTeamPlayerData(
		{
			fileHasPlayers:
				keptKeys.has("players") ||
				teamInfos.some((t) => t.usePlayers) ||
				isRandomDebuts(randomization),
			// (Or a random players league's real teams - see NewLeague's
			// Fake/Real switch - which get Team Info too.)
			fileHasTeams: !!filteredFromFile.teams || teamInfos.some((t) => t.srID),
		},
		conditions,
	);

	// Hacky - put gameAttributes in g so they can be seen by functions called from this function
	helpers.resetG();
	gameAttributes.lid = lid;
	Object.assign(g, gameAttributes);

	// Needs to be done after g is set
	const { scoutingLevel, teams, teamSeasons, teamStats } =
		await processTeamInfos({
			gameAttributes,
			preserveAutoIncrementKeys: !!fromFile.hasSyncCheckpoint,
			realTeamInfo,
			teamInfos,
			userTid: tid,
			version: fromFile.version,
		});

	// Update after applying real team info and any other changes in processTeamInfos
	gameAttributes.teamInfoCache = teams.map((t) => ({
		abbrev: t.abbrev,
		disabled: t.disabled,
		imgURL: t.imgURL,
		imgURLSmall: t.imgURLSmall,
		name: t.name,
		region: t.region,
	}));

	const activeTids = teams.filter((t) => !t.disabled).map((t) => t.tid);

	return {
		activeTids,
		averagePopulation,
		gameAttributes,
		noStartingInjuries,
		realPlayerPhotos,
		realTeamInfo,
		// Team Info's looks go on a new real players league's teams, or a
		// random players league's real teams - not a league file's, which
		// come as they were.
		realLooksOnCreate: !!getLeagueOptions || !filteredFromFile.teams,
		repeatSeason,
		scoutingLevel,
		teamInfos,
		teamSeasons,
		teamStats,
		teams,
	};
};

const adjustSeasonPlayer = (p: Partial<PlayerWithoutKey>) => {
	const season = g.get("season");

	const playerSeason = p.ratings!.at(-1)!.season;

	const diff = season - playerSeason;

	if (diff !== 0) {
		const keys = ["awards", "injuries", "ratings"] as const;
		for (const key of keys) {
			if (p[key]) {
				for (const row of p[key]) {
					row.season += diff;
				}
			}
		}

		p.born!.year += diff;

		if (p.draft) {
			p.draft.year += diff;
		}
	}
};

// A league file's schools (rows of teams, or an old file's schools store),
// with the seasons and team stats an export keeps on each team row, the
// same as a pro team's (processTeamInfos): their rids kept only for a synced
// league's file.
export const addSchoolsFromFile = async (
	schools: any[],
	preserveAutoIncrementKeys: boolean,
) => {
	const teamSeasons: any[] = [];
	const teamStats: any[] = [];
	for (const value of schools) {
		const { seasons, stats, ...row } = value;
		if (typeof row.sid !== "number") {
			row.sid = sidOfTid(row.tid);
		}
		const s = schoolTeamRow(row);
		for (const ts of Array.isArray(seasons) ? seasons : []) {
			teamSeasons.push({ ...ts, tid: s.tid });
		}
		for (const ts of Array.isArray(stats) ? stats : []) {
			teamStats.push({ ...ts, tid: s.tid });
		}
		await idb.cache.schools.put(s);
	}
	applyTeamSeasonRidPolicy(teamSeasons, preserveAutoIncrementKeys);
	applyTeamSeasonRidPolicy(teamStats, preserveAutoIncrementKeys);
	for (const ts of teamSeasons) {
		await idb.cache.teamSeasons.add(ts);
	}
	for (const ts of teamStats) {
		await idb.cache.teamStats.add(ts);
	}
};

const afterDBStream = async ({
	activeTids,
	db,
	extraFromStream,
	fromFile,
	hasRookieContracts,
	gameAttributes,
	getLeagueOptions,
	historySaved,
	lid,
	migrationData,
	noStartingInjuries,
	randomization,
	realPlayerPhotos,
	realTeamInfo,
	realLooksOnCreate,
	repeatSeason,
	scoutingLevel,
	shuffleRosters,
	teamInfos,
	teamSeasons,
	teamStats,
	teams,
}: {
	db: IDBPDatabase<LeagueDB>;
	extraFromStream: ExtraFromStream;
	hasRookieContracts: boolean;
	// The teams' seasons and stats are in the database already
	historySaved: boolean;
	migrationData: PreProcessParams["migrationData"];
	noStartingInjuries: boolean;
	randomization: Settings["randomization"];
	realPlayerPhotos: RealPlayerPhotos | undefined;
} & Pick<
	CreateStreamProps,
	"fromFile" | "getLeagueOptions" | "lid" | "shuffleRosters"
> &
	Pick<
		Awaited<ReturnType<typeof beforeDBStream>>,
		| "activeTids"
		| "gameAttributes"
		| "realTeamInfo"
		| "realLooksOnCreate"
		| "repeatSeason"
		| "scoutingLevel"
		| "teamInfos"
		| "teamSeasons"
		| "teamStats"
		| "teams"
	>) => {
	if (shuffleRosters) {
		// Assign the team ID of all players to the 'playerTids' array.
		// Check tid to prevent draft prospects from being swapped with established players
		const numPlayersToShuffle = extraFromStream.activePlayers.filter(
			(p) => p.tid > PLAYER.FREE_AGENT,
		).length;

		const playerTids = [];
		while (playerTids.length < numPlayersToShuffle) {
			// Shuffle each set of tids individually, because if we did all at once, rosters might wind up unbalanced
			const shuffled = [...activeTids];
			shuffle(shuffled);
			playerTids.push(...shuffled);
		}

		for (const p of extraFromStream.activePlayers) {
			p.transactions = [];

			// Stats stay with the team the player was on, like after a trade. A row for the new team is added after the first game for it.
			if (p.tid > PLAYER.FREE_AGENT) {
				p.tid = playerTids.pop()!;
			}
		}
	}

	const fileHasPlayers = extraFromStream.activePlayers.length > 0;

	// Version 70 upgrade
	if (fileHasPlayers) {
		let numPlayersTradedAwayNormalized: Record<number, number> | undefined;
		for (const p of extraFromStream.activePlayers) {
			if (p.tid !== PLAYER.FREE_AGENT || p.numPlayersTradedAwayNormalized) {
				continue;
			}

			if (!numPlayersTradedAwayNormalized) {
				numPlayersTradedAwayNormalized = {};
				const teamSeasonsByTid = Object.groupBy(
					teamSeasons.filter((row) => row.season >= gameAttributes.season - 2),
					(row) => row.tid,
				);
				for (const t of teams) {
					if (t.disabled) {
						continue;
					}

					numPlayersTradedAwayNormalized[t.tid] =
						getNumPlayersTradedAwayNormalized(
							teamSeasonsByTid[t.tid] ?? [],
							gameAttributes.season,
						);
				}
			}

			p.numPlayersTradedAwayNormalized = numPlayersTradedAwayNormalized;
		}
	}

	const randomDebuts = isRandomDebuts(randomization);

	let activePlayers = fileHasPlayers
		? extraFromStream.activePlayers
		: g.get("college")
			? await createCollegePlayers({
					activeTids,
					scoutingLevel,
					teams,
				})
			: await createRandomPlayers({
					activeTids,
					onlyFreeAgents: randomDebuts,
					openDailyYears: repeatSeason === "disabled" && seasonYearUnderWay(),
					scoutingLevel,
					teams,
				});

	// If players are specified for some team on import (from CustomizeTeams), replace the randomly generated players
	const replaceTids = new Set<number>();
	const extraActivePlayers: PlayerWithoutKey[] = [];
	const draftPickAutoContract = g.get("draftPickAutoContract");
	const rookieSalaries = draftPickAutoContract ? draft.getRookieSalaries() : [];
	for (const t of teamInfos) {
		if (t.usePlayers && t.players) {
			replaceTids.add(t.tid);

			for (const p of t.players) {
				delete p.pid;
				delete p.relatives;
				delete p.transactions;
				delete p.contract;
				delete p.salaries;
				delete p.contracts;
				delete p.owedByTids;
				delete p.contractDemand;
				delete p.awards;
				delete p.hof;
				delete p.diedYear;
				p.gamesUntilTradable = 0;
				p.ptModifier = 1;
				p.stats = [];
				p.tid = t.tid;
				adjustSeasonPlayer(p);

				const p2 = await processPlayerNewLeague({
					p,
					activeTids,
					hasRookieContracts,
					noStartingInjuries,
					realPlayerPhotos,
					scoutingLevel,
					version: LEAGUE_DATABASE_VERSION,
				});

				// This may not be ideal for a season before the rookie contract scale existed, but whatever
				if ((p2 as any).rookieContract && draftPickAutoContract) {
					// Not temp, so this won't be normalized. Then it becomes his contract in finalizeActivePlayers.
					player.setContractDemand(p2, {
						amount: draft.getRookieSalary(p2.draft, rookieSalaries),
						exp: p2.contractDemand!.exp,
						rookie: true,
					});
				}

				// Do this after processPlayerNewLeague so it can impute rookie contract status based on draft round
				if (p2.draft) {
					p2.draft = {
						...p2.draft,
						tid: -1,
						originalTid: -1,
						round: 0,
						pick: 0,
					};
				}

				extraActivePlayers.push(p2);
			}
		}
	}
	if (replaceTids.size > 0) {
		activePlayers = activePlayers.filter((p) => !replaceTids.has(p.tid));
		activePlayers.push(...extraActivePlayers);
	}

	// Run this for random debuts only in random players leagues, since in real players leagues it's done in getLeague already
	if (
		(!getLeagueOptions || getLeagueOptions.type === "legends") &&
		randomDebuts
	) {
		// Delete any random players that are somehow in draft class, such as if this is an imported league
		activePlayers = activePlayers.filter((p) => p.tid !== PLAYER.UNDRAFTED);

		const basketball = await loadDataBasketball();

		const realPlayers = await initRandomDebutsForRandomPlayersLeague({
			activeTids,
			players: activePlayers,
			basketball,
			numActiveTeams: gameAttributes.numActiveTeams,
			realDraftRatings:
				gameAttributes.realDraftRatings ?? DEFAULT_REAL_DRAFT_RATINGS,
			phase: gameAttributes.phase,
			season: gameAttributes.season,
		});
		for (const p of realPlayers) {
			const p2 = await processPlayerNewLeague({
				p,
				activeTids,
				hasRookieContracts,
				noStartingInjuries,
				realPlayerPhotos,
				scoutingLevel,
				version: LEAGUE_DATABASE_VERSION,
			});
			if (p2.tid !== PLAYER.UNDRAFTED) {
				// Draft prospects already have ratings season set to their draft year, and need to keep it or their age will be wrong when recomputing pot
				last(p2.ratings).season = gameAttributes.season;
			}
			activePlayers.push(p2);
		}
	}

	if (activePlayers.some((p) => p.srID !== undefined)) {
		const basketball = await loadDataBasketball();

		// Depending on how we got to this point, there may already be pids and here (normal real players league) or there may not (individual team selected from Customize Teams, or maybe random debuts in random players league)
		let maxPid = 0;
		for (const p of activePlayers) {
			if (p.pid !== undefined && p.pid > maxPid) {
				maxPid = p.pid;
			}
		}
		for (const p of activePlayers) {
			if (p.pid === undefined) {
				maxPid += 1;
				p.pid = maxPid;
			}
		}

		// This is redundant for a normal real players league, but oh well, it's not very slow. Can't get rid of it in getLeague because that runs on all players, not just active. Can't get rid of it here because it's needed for other types of leagues
		addRelatives(activePlayers as Player[], basketball.relatives);
	}

	// For random debuts we don't want addDraftProspects to be called, since it will fill in with random players. However this does imply that future pick value is going to be messed up for those transition years between random debuts generations, since getPickValues does not support partial draft classes.
	// College leagues already have their high school class. A league file
	// whose college level is under way (schools' players, recruits) already
	// has the classes its college engine keeps: the overseas share made up,
	// the rest left for its college leavers (collegeLevel/draftClass.ts, as
	// draft.genPlayers makes them). Filling them up here with made-up
	// prospects, as before 2026-12-08, crowded its college leavers out of
	// the next three drafts.
	if (
		!randomDebuts &&
		!g.get("college") &&
		!collegeLevelUnderWay(activePlayers)
	) {
		await addDraftProspects({
			players: activePlayers,
			scoutingLevel,
		});
	}

	// Unless we got strategy from a league file, calculate it here
	const activePlayersByTid = Object.groupBy(activePlayers, (p) => p.tid);
	for (const [i, t] of teams.entries()) {
		if (teamInfos[i].strategy === undefined) {
			const teamPlayers = (activePlayersByTid[i] ?? []).map((p) => ({
				injury: p.injury,
				value: p.value,
				ratings: last(p.ratings),
			}));
			const ovr = team.ovr(teamPlayers);
			t.strategy = ovr >= 60 ? "contending" : "rebuilding";
		}
	}

	// Write final versions of everything to the DB, except active players because some post-processing uses functions that read from the cache
	await finalizeDBExceptPlayers({
		db,
		teamSeasons: historySaved ? [] : teamSeasons,
		teamStats: historySaved ? [] : teamStats,
		teams,
	});

	// Version 80 upgrade (upstream's 74, renumbered - and a file from this fork
	// at 74-79 still has the old events; splitting again is a no-op)
	// Needs to be done after all the scheduled events are in the database, because it depends on the order of them (okay could stream it but that'd be more complex)
	if (fromFile.version !== undefined && fromFile.version < 80) {
		await migrateScheduledEvents80({
			confs: unwrapGameAttribute(gameAttributes, "confs"),
			divs: unwrapGameAttribute(gameAttributes, "divs"),
			scheduledEventsStore: db.transaction("scheduledEvents", "readwrite")
				.store,
		});
	}

	// Everything above wrote to db directly. From here on, the new league becomes the current league, and the code below uses idb.league and idb.cache like the rest of the app.
	idb.league = db;

	// Clear old game attributes from g, to make sure the new ones are saved to the db in setGameAttributes
	helpers.resetG();
	g.setWithoutSavingToDB("lid", lid);
	await toUI("resetLeague", []);

	if (idb.cache) {
		idb.cache.stopAutoFlush();
	}

	idb.cache = new Cache();
	idb.cache.newLeague = true;
	await idb.cache.fill(gameAttributes.season);

	const gameAttributesToUpdate: Partial<GameAttributesLeagueWithHistory> = {
		...gameAttributes,
	};

	// Hack! Need to not include lid in the update here, because then it gets sent to the UI and is seen in Controller before the URL changes, which interferes with running beforeLeague when the first view in the new league is loaded. lol
	delete gameAttributesToUpdate.lid;

	// This gets put on in createGameAttributes, but we don't want to write it to DB
	g.setWithoutSavingToDB("teamInfoCache", gameAttributes.teamInfoCache);
	delete gameAttributesToUpdate.teamInfoCache;

	// Need this before calling setGameAttributes, so the "cola" draftType can see recent top draft picks
	await idb.cache.players.putAll(activePlayers);

	// Write gameAttributes to DB in special way, to get extra functionality from setGameAttributes and because it's not in the database native format in leagueData (object, not array like others).
	// BUT - league.setGameAttributes is not expecting gameAttributes with history, so this could break in subtle ways in the future!
	await league.setGameAttributes(gameAttributesToUpdate as any, {
		// This is needed or some real draft picks may be overwritten
		skipDraftGenPicks: true,
	});

	// A new league's teams in their real looks for the season (see
	// realTeamLooks and realLooksOnCreate).
	if (realTeamInfo && realLooksOnCreate) {
		for (const t of await idb.cache.teams.getAll()) {
			await applyRealTeamLooks(
				t,
				realTeamLooks(realTeamInfo, t.srID, gameAttributes.season),
			);
		}
		// And the seasons gone by, in theirs.
		await putPastLooks(realTeamInfo);
		// And the national networks, trophy and shoes it lists (see
		// applyRealNational, applyRealTrophy, applyRealShoes).
		await applyRealNational(await getMetaAttribute("realNational"), (x) =>
			league.setGameAttributes(x),
		);
		await applyRealTrophy(await getMetaAttribute("realTrophy"), (x) =>
			league.setGameAttributes(x),
		);
		await applyRealAllStar(await getMetaAttribute("realAllStar"), (x) =>
			league.setGameAttributes(x),
		);
		await applyRealLeagueLogos(await getMetaAttribute("realLeagueLogos"), (x) =>
			league.setGameAttributes(x),
		);
		await applyRealLeagueNames(await getMetaAttribute("realLeagueNames"), (x) =>
			league.setGameAttributes(x),
		);
		await applyRealShoes(await getMetaAttribute("realShoes"), (x) =>
			league.setGameAttributes(x),
		);
		await applyRealGear(await getMetaAttribute("realGear"), (x) =>
			league.setGameAttributes(x),
		);
		await applyRealTrophyShapes(
			await getMetaAttribute("realTrophyShapes"),
			(x) => league.setGameAttributes(x),
		);
		await applyRealBalls(await getMetaAttribute("realBall"), (x) =>
			league.setGameAttributes(x),
		);
	}

	if (extraFromStream.legacyCollegeStats.length > 0) {
		await applyLegacyCollegeStats(extraFromStream.legacyCollegeStats);
	}

	// The schools, rows of teams after the pro ones, and the seasons and stats
	// a file keeps on them as on a team.
	await addSchoolsFromFile(
		extraFromStream.schools,
		!!fromFile.hasSyncCheckpoint,
	);

	// Old schools' seasons as pro team seasons and team stats.
	for (const old of extraFromStream.legacySchoolSeasons) {
		const { teamSeason, teamStats } = legacySchoolSeasonRows(
			old,
			await idb.cache.schools.get(old.sid),
		);
		await idb.cache.teamSeasons.add(teamSeason as any);
		for (const row of teamStats) {
			await idb.cache.teamStats.add(row);
		}
	}

	if (g.get("collegeLevel")) {
		// (These two read every school season there is.)
		const fileVersion = fromFile.version ?? 0;
		if (fileVersion < 97) {
			// Schools' head-to-head kept on their season rows (files before
			// version 97): rows of headToHeads.
			await moveLegacySchoolHeadToHeads();
		}
		if (fileVersion < 98) {
			// Tournaments kept on school rows and the live brackets (files before
			// version 98): rows of playoffSeries.
			await moveLegacyCollegeTournaments();
		}
		// Committed high schoolers kept as draft prospects (files before
		// version 108): college players.
		await moveCommittedProspects();
		// College players kept at PLAYER.COLLEGE (files before version 100):
		// under their schools' tids.
		await placeCollegePlayers();
		// Coaches' lineups kept on the school (files before version 101): on
		// the players.
		await moveLegacySchoolLineups();
		// The College Hall of Fame kept as a list of pids (files before
		// version 106): flags on the players.
		await moveLegacyCollegeHof();
	}

	await finalizeActivePlayers({
		fileHasPlayers,
		legacyReleasedPlayers: extraFromStream.legacyReleasedPlayers,
		phase: gameAttributes.phase,
	});

	// Every made-up player was drawn as a prospect and developed for years; the
	// face has to have lived them too, or a new league opens on 34-year-olds
	// with nineteen-year-old faces. Replayed from the draft age with the same
	// rules a played season uses. See catchUpFace. (A real player's face is the
	// one Player Photos lists for him, or was drawn at his age now.)
	if (
		__SPORT === "basketball" &&
		g.get("realisticFaces") &&
		shouldCatchUpFacesOnCreate({
			fileHasPlayers,
			realPlayers: !!getLeagueOptions,
		})
	) {
		await applyFaceAgingToLeague("fictional", { newLeague: true });
	}

	// Everyone who came in at this season's ratings with its years of daily
	// progs going on (real players, a file's) opens his year now.
	if (repeatSeason === "disabled") {
		await openArrivedYears(await idb.cache.players.getAllWithSchools());
	}

	// Handle repeatSeason after creating league, so we know what random players were created
	const currentRepeatSeasonType = g.get("repeatSeason")?.type ?? "disabled";
	if (repeatSeason !== currentRepeatSeasonType) {
		await setRepeatSeason(repeatSeason);
	}

	const skipNewPhase = fromFile.gameAttributes?.phase !== undefined;
	const realPlayers = !!getLeagueOptions;

	if (!skipNewPhase || realPlayers) {
		await updatePhase();
		await updateStatus();

		// Auto sort rosters
		for (const t of teams) {
			if (t.disabled) {
				continue;
			}

			// If league file has players with roster order set, don't auto sort even if skipNewPhase is false
			if (
				!extraFromStream.teamHasRosterOrder.has(t.tid) ||
				!g.get("userTids").includes(t.tid)
			) {
				await team.rosterAutoSort(t.tid);
			}
		}
	}

	if (g.get("phase") === PHASE.PLAYOFFS) {
		await season.newSchedulePlayoffsDay();
	}

	await draft.genPicks({
		realPlayers,
	});

	if (!extraFromStream.hasEvents) {
		await logEvent({
			text: "Welcome to your new league!",
			type: "newLeague",
			tids: [g.get("userTid")],
			showNotification: false,
			score: 20,
		});
	}

	{
		const teams = await idb.cache.teams.getAll();
		for (const t of teams) {
			if (!t.disabled && t.autoTicketPrice !== false) {
				t.budget.ticketPrice = await getAutoTicketPriceByTid(t.tid);
			}
		}
	}

	// Set numDraftPicksCurrent, for upgrading leagues
	if (g.get("phase") === PHASE.DRAFT) {
		const currentDraftPicks = await draft.getOrder();
		const draftNotStarted =
			currentDraftPicks.every((dp) => dp.round === 0) ||
			currentDraftPicks.some((dp) => dp.round === 1 && dp.pick === 1);
		if (draftNotStarted) {
			const numDraftPicksCurrent = currentDraftPicks.length;
			if (numDraftPicksCurrent > 0) {
				await league.setGameAttributes({
					numDraftPicksCurrent,
				});
			}
		}
	}

	// Memorials
	if (!fileHasPlayers && !g.get("playerBioInfo")) {
		let memorials;
		if (__SPORT === "hockey") {
			// https://discord.com/channels/@me/896580823057326130
			memorials = [
				{
					region: "Boston",
					firstName: "Matthew",
					lastName: "Dennison",
					bornLoc: "Rhode Island, USA",
				},
			];
		}

		if (memorials) {
			for (const memorial of memorials) {
				const tid = teams.find((t) => t.region === memorial.region)?.tid;
				if (tid !== undefined) {
					const players = (
						await idb.cache.players.indexGetAll("playersByTid", tid)
					).filter((p) => p.relatives.length === 0);
					const p = choice(players);
					if (p) {
						p.firstName = memorial.firstName;
						p.lastName = memorial.lastName;
						p.born.loc = memorial.bornLoc;
						p.real = true;
						await idb.cache.players.put(p);
					}
				}
			}
		}
	}

	await idb.cache.flush();
	idb.cache.startAutoFlush();
	local.leagueLoaded = true;

	// Version 65 upgrade
	if (fromFile.version !== undefined && fromFile.version < 65) {
		const transaction = idb.league.transaction(
			["games", "playerFeats", "playoffSeries"],
			"readwrite",
		);
		await upgradeGamesVersion65({
			transaction,
			stopIfTooMany: true,
			lid,
		});
	}

	// Version 73 upgrade
	if (migrationData["73"]) {
		// Need to do this at the end of afterDBStream because we need all players (including activePlayers) to be in the database. And then fill is to handle activePlayers already being in the cache
		await updatePlayerAwards({
			...migrationData["73"],
			playerStore: idb.league.transaction("players", "readwrite").store,
		});
		await idb.cache.fill();
	}
};

// A league file whose college level is under way: players at schools,
// recruits, committed high schoolers. (A new league's college level starts
// after it's made: collegeLevel/setup.ts.)
export const collegeLevelUnderWay = (
	players: { tid: number; school?: unknown }[],
) => players.some((p) => p.school !== undefined || isCollegeTid(p.tid));

const isFile = (
	leagueData: AsyncIterable<LeagueFileRow[]> | Record<string, unknown>,
): leagueData is AsyncIterable<LeagueFileRow[]> =>
	Symbol.asyncIterator in leagueData;

// Makes the league lid out of leagueData: a file's rows as they're read
// (leagueFileRows), or what's in memory already. A failure leaves its database
// half filled, for the caller to remove (newLeague.ts).
export const createStream = async (
	leagueData: AsyncIterable<LeagueFileRow[]> | Record<string, unknown>,
	{
		conditions,
		confs,
		divs,
		fromFile,
		getLeagueOptions,
		keptKeys,
		lid,
		name,
		setLeagueCreationStatus,
		settings,
		shuffleRosters,
		startingSeasonFromInput,
		teamsFromInput, // use if none in file
		tid,
	}: CreateStreamProps,
) => {
	const {
		activeTids,
		averagePopulation,
		gameAttributes,
		noStartingInjuries,
		realPlayerPhotos,
		realTeamInfo,
		realLooksOnCreate,
		repeatSeason,
		scoutingLevel,
		teamInfos,
		teamSeasons,
		teamStats,
		teams,
	} = await beforeDBStream({
		conditions,
		confs,
		divs,
		fromFile,
		getLeagueOptions,
		keptKeys,
		lid,
		settings,
		startingSeasonFromInput,
		teamsFromInput,
		tid,
	});

	const migrationData: PreProcessParams["migrationData"] = {};
	const preserveAutoIncrementKeys = !!fromFile.hasSyncCheckpoint;

	closeLeagueConnection();

	// Whatever is there from a league that had this lid before
	await remove(lid);

	const { season } = gameAttributes;
	const buffer = new ImportBuffer(() =>
		connectLeague(lid, { quiet: true, season }),
	);
	const historyInFile =
		isFile(leagueData) && !!fromFile.teams && keptKeys.has("teams");

	const { extraFromStream, write } = getSaveToDB({
		buffer,
		keptKeys,
		maxGid: fromFile.maxGid,
		preProcessParams: {
			activeTids,
			averagePopulation,
			hasRookieContracts: fromFile.hasRookieContracts,
			migrationData,
			noStartingInjuries,
			preserveAutoIncrementKeys,
			realPlayerPhotos,
			realTeamInfo,
			scoutingLevel,
			version: fromFile.version,
		},
		saveTeamHistory: historyInFile
			? getSaveTeamHistory({
					averagePopulation,
					buffer,
					preserveAutoIncrementKeys:
						preserveAutoIncrementKeys && !!fromFile.teamRidsUnique,
					realTeamInfo,
					teamInfos,
					teams,
					version: fromFile.version,
				})
			: undefined,
		setLeagueCreationStatus,
	});

	try {
		if (isFile(leagueData)) {
			for await (const rows of leagueData) {
				for (const { key, value, bytes } of rows) {
					await write({ key: key as LeagueDBStoreNames, value, bytes });
				}
			}
		} else {
			// Already in memory (real players leagues, random players leagues), so skip the overhead of streaming it one row at a time
			for (const [key, rows] of Object.entries(leagueData)) {
				if (Array.isArray(rows)) {
					for (const value of rows) {
						await write({ key: key as LeagueDBStoreNames, value });
					}
				}
			}
		}
		await buffer.finalize();
	} finally {
		await buffer.close();
	}

	setLeagueCreationStatus("Finalizing...");

	await addLeagueMeta({
		lid,
		name,
		teams,
		tid,
	});

	// Not assigned to idb.league yet, because another league might still be open. See the comment in afterDBStream where this league becomes the current league.
	const db = await connectLeague(lid, { season });

	try {
		await afterDBStream({
			activeTids,
			db,
			extraFromStream,
			fromFile,
			gameAttributes,
			getLeagueOptions,
			hasRookieContracts: fromFile.hasRookieContracts,
			historySaved: historyInFile,
			lid,
			migrationData,
			noStartingInjuries,
			randomization: settings.randomization,
			realPlayerPhotos,
			realTeamInfo,
			realLooksOnCreate,
			repeatSeason,
			scoutingLevel,
			shuffleRosters,
			teamInfos,
			teamSeasons,
			teamStats,
			teams,
		});
	} catch (error) {
		// Otherwise it would block deleting the league
		db.close();
		throw await importError(error);
	}
};
