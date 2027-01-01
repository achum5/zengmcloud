import type { ValidateFunction } from "ajv";
import Ajv from "ajv";
import schema from "../../../build/files/league-schema.json";
import { g, helpers, toUIWithoutWaiting } from "../util/index.ts";
import type { Conditions } from "../../common/types.ts";
import { isCollegeGid, isSchoolTid } from "../../common/college.ts";
import { LEAGUE_DATABASE_VERSION, PLAYER } from "../../common/constants.ts";
import { type PlayerList, PlayerListBuilder } from "../../common/playerList.ts";
import { packRow } from "../../common/packedRow/packRow.ts";
import {
	isStoredPacked,
	storedFromText,
} from "../../common/packedRow/storedRow.ts";
import type { LeagueDBStoreNames } from "../db/connectLeague.ts";
import { isPackedStore } from "../db/packedStores.ts";
import {
	CUMULATIVE_OBJECTS,
	type CumulativeObjects,
} from "../core/league/leagueFileObjects.ts";
import {
	type LeagueFileRow,
	leagueFileRows,
} from "../core/league/leagueFileRows.ts";
import { leagueFileStream } from "../core/league/leagueFileStream.ts";
import { fillInFilePlayer } from "../core/league/pickedPlayers.ts";

// releasedPlayers is only in old league files, from before p.contracts;
// collegeGames, collegeStats, schoolSeasons, collegeSchedule,
// collegeAwards, collegeFeats and schools only in ones from before college
// games, stat lines, schools' seasons, the college schedule, college awards,
// college feats and schools were saved in the games store, p.stats,
// teamSeasons/teamStats, the schedule store, the awards store, the
// playerFeats store and the teams store.
type LeagueFileKey =
	| LeagueDBStoreNames
	| CumulativeObjects
	| "releasedPlayers"
	| "collegeGames"
	| "collegeStats"
	| "schoolSeasons"
	| "collegeSchedule"
	| "collegeAwards"
	| "collegeFeats"
	| "schools";

// This is an object rather than an array so we can easily confirm that all LeagueDBStoreNames are present
const LEAGUE_FILE_KEYS: Record<LeagueFileKey, undefined> = {
	gameAttributes: undefined,
	meta: undefined,
	startingSeason: undefined,
	version: undefined,
	allStars: undefined,
	awards: undefined,
	socialAccounts: undefined,
	draftLotteryResults: undefined,
	draftPicks: undefined,
	events: undefined,
	faDayResults: undefined,
	games: undefined,
	headToHeads: undefined,
	images: undefined,
	jerseySkins: undefined,
	liveGamePlayByPlay: undefined,
	recapReels: undefined,
	gameStories: undefined,
	schools: undefined,
	schoolSeasons: undefined,
	collegeSchedule: undefined,
	collegeGames: undefined,
	collegeStats: undefined,
	collegeAwards: undefined,
	collegeFeats: undefined,
	messages: undefined,
	negotiations: undefined,
	playerFeats: undefined,
	players: undefined,
	playoffSeries: undefined,
	releasedPlayers: undefined,
	savedTrades: undefined,
	savedTradingBlock: undefined,
	schedule: undefined,
	scheduledEvents: undefined,
	seasonLeaders: undefined,
	teamSeasons: undefined,
	teamStats: undefined,
	tradingCards: undefined,
	teams: undefined,
	trade: undefined,
};

export const isLeagueFileKey = (key: string) =>
	Object.hasOwn(LEAGUE_FILE_KEYS, key);

// We have one big JSON Schema file for everything, but we need to run it on individual objects as they stream though. So break it up into parts.
const makeValidators = () => {
	const ajv = new Ajv({
		allErrors: true,
		verbose: true,
	});

	const validators: Record<
		string,
		{
			required: boolean;
			validate: ValidateFunction;
		}
	> = {};

	const baseSchema = {
		$schema: schema.$schema,
		$id: schema.$id,

		// Used in some parts
		definitions: schema.definitions,

		// These don't matter
		title: "",
		description: "",
	};

	const parts = helpers.keys(schema.properties) satisfies LeagueFileKey[];

	for (const part of parts) {
		const cumulative = CUMULATIVE_OBJECTS.has(part);

		const subset = cumulative
			? schema.properties[part]
			: (schema.properties[part] as any).items;

		const partSchema = {
			...baseSchema,
			$id: `${baseSchema.$id}#${part}`,
			...subset,
		};
		validators[part] = {
			required: schema.required.includes(part),
			validate: ajv.compile(partSchema),
		};
	}

	return validators;
};

let validators: ReturnType<typeof makeValidators> | undefined;

// A list of all of a file's players (all of a huge league's as they are would
// be more than a phone can hold), or its draft prospects themselves.
export type IncludePlayers = "list" | "prospects";

export type BasicInfo = {
	gameAttributes?: any;
	// A synced league's export also carries its sync checkpoint here.
	meta?: { name?: string; syncCheckpoint?: unknown } & Record<string, unknown>;
	startingSeason?: number;
	version?: number;
	teams?: any[];
	players?: unknown[]; // Only with includePlayersInBasicInfo: "prospects"
	playerList?: PlayerList; // Only with includePlayersInBasicInfo: "list"
	keys: Set<string>;
	maxGid: number;
	hasRookieContracts: boolean;
	name?: string;
	// How much of the (unzipped) file each part takes up, in bytes, white space
	// left out; and of the stores whose rows are kept packed, how much it will
	// take up packed.
	keyBytes: Record<string, number>;
	// Every team season and team stats row in the file has a rid of its own
	// (false: not looked at, the file isn't a synced league's).
	teamRidsUnique: boolean;
};

// The newest seasons a team is known by before its league is imported (its
// population now, its last three years of scouting...). The older ones, and
// its stats, are read with the rest of the file: a league hundreds of seasons
// old has more of them than a phone can hold.
export const RECENT_TEAM_SEASONS = 3;

// How many rows of each part are measured for how much of it is white space.
const NUM_ROWS_MEASURED = 20;

// ...and of those kept packed, which takes a moment for each.
const NUM_PACKED_ROWS_MEASURED = 3;

const packedLength = (row: any) =>
	(isStoredPacked(row) ? row.packedRow : packRow(row))?.length;

// Every error of a file with something wrong in each row is as big as the
// file: the first ones are kept, the others counted.
const MAX_SCHEMA_ERRORS_KEPT = 100;

const getBasicInfo = async ({
	stream,
	includePlayersInBasicInfo,
	leagueCreationID,
	conditions,
}: {
	stream: ReadableStream<Uint8Array>;
	includePlayersInBasicInfo: IncludePlayers | undefined;
	leagueCreationID: string | undefined;
	conditions: Conditions;
}) => {
	// This is stuff needed for either the league creation screen, or is needed before actually loading the file to the database in createStream
	const basicInfo: BasicInfo = {
		keys: new Set(),
		maxGid: -1,
		hasRookieContracts: false,
		keyBytes: {},
		teamRidsUnique: false,
	};

	if (includePlayersInBasicInfo === "prospects") {
		basicInfo.players = [];
	}
	const playerList =
		includePlayersInBasicInfo === "list" ? new PlayerListBuilder() : undefined;

	if (!validators) {
		validators = makeValidators();
	}

	const schemaErrors: unknown[] = [];
	let numSchemaErrors = 0;
	const addSchemaErrors = (errors: unknown[]) => {
		numSchemaErrors += errors.length;
		schemaErrors.push(
			...errors.slice(0, MAX_SCHEMA_ERRORS_KEPT - schemaErrors.length),
		);
	};

	const teamRids = {
		seasons: new Set<unknown>(),
		stats: new Set<unknown>(),
	};
	const checkTeamRids = (t: any) => {
		for (const key of ["seasons", "stats"] as const) {
			for (const row of Array.isArray(t[key]) ? t[key] : []) {
				if (typeof row.rid !== "number" || teamRids[key].has(row.rid)) {
					basicInfo.teamRidsUnique = false;
					return;
				}
				teamRids[key].add(row.rid);
			}
		}
	};

	const requiredPartsNotYetSeen = new Set();
	for (const [key, { required }] of Object.entries(validators)) {
		if (required) {
			requiredPartsNotYetSeen.add(key);
		}
	}

	const measured: Record<
		string,
		{ rows: number; bytes: number; compact: number }
	> = {};
	const measureRow = ({ key, value, bytes }: LeagueFileRow) => {
		measured[key] ??= { rows: 0, bytes: 0, compact: 0 };
		const m = measured[key];
		const packed = isPackedStore(key);
		if (m.rows < (packed ? NUM_PACKED_ROWS_MEASURED : NUM_ROWS_MEASURED)) {
			m.rows += 1;
			m.bytes += bytes;
			m.compact +=
				(packed ? packedLength(storedFromText(value)) : undefined) ??
				JSON.stringify(value).length;
		}
	};
	const asItWillBeKept = () => {
		const all = { bytes: 1, compact: 1 };
		for (const [key, { bytes, compact }] of Object.entries(measured)) {
			if (isPackedStore(key)) {
				continue;
			}
			all.bytes += bytes;
			all.compact += compact;
		}
		for (const key of Object.keys(basicInfo.keyBytes)) {
			const { bytes, compact } = measured[key] ?? all;
			basicInfo.keyBytes[key]! *= Math.min(1, compact / Math.max(1, bytes));
		}
	};

	const checkRow = (key: string, value: any) => {
		const cumulative = CUMULATIVE_OBJECTS.has(key);

		const currentValidator = validators![key];
		if (currentValidator) {
			const { validate, required } = currentValidator;
			validate(value);
			if (validate.errors) {
				addSchemaErrors(validate.errors);
			}

			if (required) {
				requiredPartsNotYetSeen.delete(key);
			}
		}

		if (key === "meta" && value) {
			if (value.name) {
				basicInfo.name = value.name;
			}
			// (Written before the teams in every export.)
			basicInfo.teamRidsUnique =
				!!value.syncCheckpoint && !basicInfo.keys.has("teams");
		}

		// Need to store max gid from games, so generated schedule does not overwrite it
		// (Pro gids: college games are numbered on their own.)
		if (
			key === "games" &&
			value.gid > basicInfo.maxGid &&
			!isCollegeGid(value.gid)
		) {
			basicInfo.maxGid = value.gid;
		}

		if (
			key === "players" &&
			(value.contract?.rookie ||
				value.contractDemand?.rookie ||
				value.contracts?.some((contract: any) => contract.type === "rookie"))
		) {
			basicInfo.hasRookieContracts = true;
		}

		if (cumulative) {
			(basicInfo as any)[key] = value;
		} else if (key === "teams") {
			if (basicInfo.teamRidsUnique && value) {
				checkTeamRids(value);
			}

			// A school's row (the college level) isn't one of the league's
			// teams: createStream adds the schools after them.
			if (isSchoolTid(value?.tid)) {
				return;
			}

			if (!basicInfo.teams) {
				basicInfo.teams = [];
			}

			const t = { ...value };
			delete t.stats;
			if (Array.isArray(t.seasons)) {
				t.seasons = t.seasons.slice(-RECENT_TEAM_SEASONS);
			}
			basicInfo.teams.push(t);
		} else if (key === "players") {
			playerList?.add(
				fillInFilePlayer(value, basicInfo.startingSeason ?? g.get("season")),
			);
			if (value.tid === PLAYER.UNDRAFTED) {
				basicInfo.players?.push(value);
			}
		}
	};

	for await (const rows of leagueFileRows(stream, {
		// What's wanted of the others is only that they are there (and how big)
		keysToRead: (key) =>
			isLeagueFileKey(key) &&
			(key === "teams" || !!validators![key] || (isPackedStore(key) && "few")),
		keyBytes: basicInfo.keyBytes,
		onKey: (key) => {
			if (!isLeagueFileKey(key)) {
				return;
			}
			basicInfo.keys.add(key);
			if (leagueCreationID !== undefined) {
				toUIWithoutWaiting(
					"updateLocal",
					[
						{
							leagueCreation: {
								id: leagueCreationID,
								status: key,
							},
						},
					],
					conditions,
				);
			}
		},
	})) {
		for (const row of rows) {
			measureRow(row);
			checkRow(row.key, row.value);
		}
	}
	asItWillBeKept();
	basicInfo.playerList = playerList?.done();

	for (const key of requiredPartsNotYetSeen) {
		let message = `"${key}" is required in the root of a JSON file, but is missing.`;
		if (key === "version") {
			message += ` The latest version is ${LEAGUE_DATABASE_VERSION}, that's probably what you want if this is a new file you're making.`;
		}
		addSchemaErrors([message]);
	}

	toUIWithoutWaiting(
		"updateLocal",
		[
			{
				leagueCreation: undefined,
			},
		],
		conditions,
	);

	return { basicInfo, schemaErrors, numSchemaErrors };
};

const initialCheck = async (
	{
		file,
		includePlayersInBasicInfo,
		leagueCreationID,
	}: {
		file: Blob;
		includePlayersInBasicInfo?: IncludePlayers;
		leagueCreationID?: string;
	},
	conditions: Conditions,
) => {
	return getBasicInfo({
		stream: await leagueFileStream(file, leagueCreationID, conditions),
		includePlayersInBasicInfo,
		leagueCreationID,
		conditions,
	});
};

export default {
	initialCheck,
};
