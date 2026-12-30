import { PHASE, PLAYER } from "../../../common/constants.ts";
import {
	isLegacySchoolLineup,
	moveLegacySchoolLineup,
} from "../../../common/collegeLineup.ts";
import { gameAttributesArrayToObject } from "../../../common/gameAttributesArrayToObject.ts";
import { unwrapGameAttribute } from "../../../common/unwrapGameAttribute.ts";
import type {
	FlatContractInfo,
	HeadToHead,
	Phase,
	PlayoffSeries,
} from "../../../common/types.ts";
import {
	addLegacySchoolHeadToHeads,
	hasLegacySchoolHeadToHead,
} from "../../../common/collegeHeadToHead.ts";
import {
	collegePlayoffKeyRange,
	isCollegePlayoffRow,
	legacyCollegePlayoffRows,
	liveLegacyCollegePlayoffRows,
	orphanCollegePostseasonGids,
} from "../../../common/collegePlayoffSeries.ts";
import { idb } from "../../db/index.ts";
import {
	addLegacyEvent,
	addLegacyReleasedPlayer,
	addReleasesFromCurrentRecord,
	applyLegacyReleasesToCurrentRecord,
	createLegacyContractInfoByPid,
	getFractionCurrentSeasonPaid,
	isLegacyPlayerRecord,
	type LeagueStateForUpgrade,
	removeStrayLegacyFields,
	upgradeLegacyPlayer,
} from "../../db/migrations/81/upgradeLegacyPlayers.ts";
import { g } from "../../util/index.ts";
import { getContractSummary } from "../contract/index.ts";
import type { SyncChange } from "./changeset.ts";
import type {
	CollegePostseason,
	School,
} from "../../../common/collegeTypes.ts";
import { collegeScheduleOfLegacy } from "../../../common/collegeBox.ts";
import {
	isLegacySchool,
	schoolTeamRow,
} from "../../../common/collegeSchoolRow.ts";
import {
	collegeTidOf,
	draftedOffFirstRow,
	draftRatingsFromRows,
	moveLegacyCommittedProspect,
	isCollegeGid,
	isSchoolTid,
	schoolTid,
	collegeAwardsKey,
	rowOfCollegeAwards,
	upgradeLegacyCollegeEvent,
} from "../../../common/college.ts";
import {
	isLegacySchoolSeason,
	legacySchoolSeasonRows,
} from "../collegeLevel/seasonRows.ts";

// ---------------------------------------------------------------------------
// OLD-SHAPE RECORDS FROM THE ROOM.
//
// League database version 81 replaced p.contract and p.salaries with
// p.contracts and p.contractDemand, and folded the releasedPlayers store into
// the players' own contracts (endedEarly + p.owedByTids). Upgrading converts
// what is on this device - but sync keeps delivering records written by other
// code: changes a league mate published before updating (which a device
// catching up replays in order), changes from a league mate still on an older
// build, and checkpoints taken before the upgrade. Nothing in the room says
// which build wrote a record, so the record's own shape decides.
//
// Everything here converts on the way IN, before a write reaches the
// database, the same way the database upgrade would have if the record had
// been on this device then. A releasedPlayers row no longer has anywhere to
// go: its release is recorded on the player's contract instead, and its
// deletes (the old build clearing contracts that were paid off) are dropped,
// since current code clears those itself (clearPaidReleasedContracts).
//
// The other direction can't be fixed from here: a device still on an older
// build that receives a player in the new shape can't read it. Once that
// device updates, its own upgrade leaves those records alone (see migrate81).
// ---------------------------------------------------------------------------

const LEGACY_RELEASED_PLAYERS = "releasedPlayers";

// amount/exp of a player record of either shape: what he's paid now, or what
// he's asking for. Undefined for a retired player, or a record with neither.
export const contractSummaryOfRecord = (
	p: any,
): FlatContractInfo | undefined => {
	if (!p || typeof p !== "object") {
		return undefined;
	}
	if (Array.isArray(p.contracts)) {
		return getContractSummary(p);
	}
	const contract = p.contract;
	if (
		contract &&
		typeof contract.amount === "number" &&
		typeof contract.exp === "number"
	) {
		const summary: FlatContractInfo = {
			amount: contract.amount,
			exp: contract.exp,
		};
		if (contract.rookie) {
			summary.rookie = true;
		}
		return summary;
	}
	return undefined;
};

const hasLegacyFields = (p: any) =>
	!!p && typeof p === "object" && ("contract" in p || "salaries" in p);

export const hasLegacyContractRecords = (changes: SyncChange[]) => {
	return changes.some(
		(change) =>
			(change.store as string) === LEGACY_RELEASED_PLAYERS ||
			(change.store === "players" &&
				change.type === "put" &&
				hasLegacyFields(change.value)),
	);
};

// Where the league is, for the conversion: this changeset's own season and
// phase if it moves them (a phase change carries the new values), otherwise
// this device's.
const getLeagueState = async (
	changes: SyncChange[],
): Promise<LeagueStateForUpgrade> => {
	let season: number = g.get("season");
	let phase: Phase = g.get("phase");
	for (const change of changes) {
		if (change.store === "gameAttributes" && change.type === "put") {
			const row = change.value as { key?: string; value?: unknown };
			if (row?.key === "season" && typeof row.value === "number") {
				season = row.value;
			} else if (row?.key === "phase" && typeof row.value === "number") {
				phase = row.value as Phase;
			}
		}
	}

	let fractionCurrentSeasonPaid = 0;
	if (phase >= PHASE.REGULAR_SEASON && phase <= PHASE.PLAYOFFS) {
		try {
			const teamSeasons = await idb.cache.teamSeasons.indexGetAll(
				"teamSeasonsBySeasonTid",
				[[season], [season, Infinity]],
			);
			fractionCurrentSeasonPaid = getFractionCurrentSeasonPaid(
				teamSeasons,
				g.get("numGames"),
			);
		} catch {
			// Only affects which seasons are recorded as paid
		}
	}

	return {
		fractionCurrentSeasonPaid,
		phase,
		season,
	};
};

// This device's current copy of a player. The cache holds every player who
// isn't retired, and retired players who are still owed money.
const getCurrentRecord = async (pid: number) => {
	try {
		const p = await idb.cache.players.get(pid);
		if (p) {
			return p;
		}
	} catch {
		// Cache not ready, fall back to the database
	}
	try {
		return await (idb.league as any).get("players", pid);
	} catch {
		return undefined;
	}
};

// An older build's college games (its collegeGames store, now rows of the
// games store - common/college.ts) go where this build keeps them. The same
// array when there are none.
// Its college schedule (its collegeSchedule store, by sids) the same way:
// rows of schedule now. And its college awards (its collegeAwards store, by
// season): rows of awards, keyed apart (collegeAwardsKey).
const LEGACY_COLLEGE_GAMES = "collegeGames";
const LEGACY_COLLEGE_SCHEDULE = "collegeSchedule";
const LEGACY_COLLEGE_AWARDS = "collegeAwards";
// And its schools (its schools store, by sid): rows of teams.
const LEGACY_SCHOOLS = "schools";
const legacyCollegeChange = (change: SyncChange): SyncChange => {
	const store = change.store as string;
	if (store === LEGACY_COLLEGE_GAMES) {
		return { ...change, store: "games" as const };
	}
	if (store === LEGACY_COLLEGE_SCHEDULE) {
		return {
			...change,
			store: "schedule" as const,
			...(change.type === "put" && change.value
				? { value: collegeScheduleOfLegacy(change.value as any) }
				: {}),
		} as SyncChange;
	}
	if (store === LEGACY_SCHOOLS) {
		// Its schools (its schools store, by sid): rows of teams. A put of a
		// school still carrying an old lineup keeps it until the next
		// checkpoint or the school's next save (the lineup is on the
		// players since version 101).
		return {
			...change,
			store: "teams" as const,
			...(typeof change.id === "number" ? { id: schoolTid(change.id) } : {}),
			...(change.type === "put" && isLegacySchool(change.value)
				? { value: schoolTeamRow({ ...change.value }) }
				: {}),
		} as SyncChange;
	}
	if (store === LEGACY_COLLEGE_AWARDS) {
		return {
			...change,
			store: "awards" as const,
			...(typeof change.id === "number"
				? { id: collegeAwardsKey(change.id) }
				: {}),
			...(change.type === "put" && change.value
				? { value: rowOfCollegeAwards(change.value as any) }
				: {}),
		} as SyncChange;
	}
	return change;
};
const LEGACY_COLLEGE_STORES = new Set([
	LEGACY_COLLEGE_GAMES,
	LEGACY_COLLEGE_SCHEDULE,
	LEGACY_COLLEGE_AWARDS,
	LEGACY_SCHOOLS,
]);
const renameLegacyCollegeGames = (changes: SyncChange[]) =>
	changes.some((change) => LEGACY_COLLEGE_STORES.has(change.store as string))
		? changes.map(legacyCollegeChange)
		: changes;

// An older build's schools' seasons (its schoolSeasons store, now rows of
// teamSeasons and teamStats - common/collegeTypes.ts SchoolSeason). A
// checkpoint's are converted (upgradeLegacySnapshotStores); a single change
// to one can't be laid over this build's rows (they're keyed differently and
// split in two), so it's dropped: the college level is hidden, and this
// build keeps its own schools' rows.
// Its college feats (its collegeFeats store, before version 106) the same
// way: this build's are rows of playerFeats, keyed apart from them.
const LEGACY_SCHOOL_SEASONS = "schoolSeasons";
const LEGACY_COLLEGE_FEATS = "collegeFeats";
const DROPPED_LEGACY_STORES = new Set([
	LEGACY_SCHOOL_SEASONS,
	LEGACY_COLLEGE_FEATS,
]);
const dropLegacySchoolSeasons = (changes: SyncChange[]) =>
	changes.some((change) => DROPPED_LEGACY_STORES.has(change.store as string))
		? changes.filter(
				(change) => !DROPPED_LEGACY_STORES.has(change.store as string),
			)
		: changes;

// A pick out of school whose draft numbers an older build set back to his
// first season's (before version 111, common/college.ts draftedOffFirstRow):
// from his ratings as the draft took him, as the database upgrade has them.
const upgradeDraftNumbers = (changes: SyncChange[]) =>
	changes.some(
		(change) =>
			change.store === "players" &&
			change.type === "put" &&
			change.value &&
			draftedOffFirstRow(change.value as any),
	)
		? changes.map((change) => {
				if (
					change.store !== "players" ||
					change.type !== "put" ||
					!change.value ||
					!draftedOffFirstRow(change.value as any)
				) {
					return change;
				}
				// (A copy: made whole from a patch, he shares his fields with this
				// device's own record of him.)
				const value = { ...(change.value as any) };
				value.draft = { ...value.draft };
				draftRatingsFromRows(value);
				return { ...change, value } as SyncChange;
			})
		: changes;

// Convert the old-shape player records and releasedPlayers rows in a list of
// synced changes to what this build stores. Returns the same array when there
// is nothing to convert, so the common case costs one scan.
// An older build's college news (types of its own), on BBGM's types
// (common/college.ts upgradeLegacyCollegeEvent).
const upgradeLegacyCollegeEvents = (changes: SyncChange[]) =>
	changes.some(
		(change) =>
			change.store === "events" &&
			change.type === "put" &&
			typeof (change.value as any)?.type === "string" &&
			(change.value as any).type.startsWith("college"),
	)
		? changes.map((change) => {
				if (change.store !== "events" || change.type !== "put") {
					return change;
				}
				const value = { ...(change.value as any) };
				return upgradeLegacyCollegeEvent(value)
					? ({ ...change, value } as SyncChange)
					: change;
			})
		: changes;

export const upgradeLegacyChanges = async (
	changesIn: SyncChange[],
): Promise<SyncChange[]> => {
	const changes = upgradeDraftNumbers(
		upgradeLegacyCollegeEvents(
			dropLegacySchoolSeasons(renameLegacyCollegeGames(changesIn)),
		),
	);
	if (!hasLegacyContractRecords(changes)) {
		return changes;
	}

	const leagueState = await getLeagueState(changes);

	// Releases and signings in this same change, which describe the contracts
	// on these records
	const info = createLegacyContractInfoByPid();
	for (const change of changes) {
		if (change.type !== "put") {
			continue;
		}
		if ((change.store as string) === LEGACY_RELEASED_PLAYERS) {
			addLegacyReleasedPlayer(info, change.value);
		} else if (change.store === "events") {
			addLegacyEvent(info, change.value);
		}
	}

	const playerPutPids = new Set<number>();
	for (const change of changes) {
		if (change.store === "players" && change.type === "put") {
			const pid = (change.value as any)?.pid;
			if (typeof pid === "number") {
				playerPutPids.add(pid);
			}
		}
	}

	const out: SyncChange[] = [];
	for (const change of changes) {
		if ((change.store as string) === LEGACY_RELEASED_PLAYERS) {
			continue;
		}

		if (
			change.store === "players" &&
			change.type === "put" &&
			hasLegacyFields(change.value)
		) {
			const p = structuredClone(change.value);
			if (isLegacyPlayerRecord(p)) {
				addReleasesFromCurrentRecord(info, await getCurrentRecord(p.pid));
				upgradeLegacyPlayer(p, leagueState, info);
			} else {
				// Already the current shape, with old fields an older build added
				// back
				removeStrayLegacyFields(p);
			}
			out.push({ ...change, value: p });
			continue;
		}

		out.push(change);
	}

	// A release whose player record isn't in this change: record it on this
	// device's copy of him
	for (const [pid, releasedPlayers] of info.releasedPlayersByPid) {
		if (playerPutPids.has(pid)) {
			continue;
		}
		const current = await getCurrentRecord(pid);
		if (!current || !Array.isArray(current.contracts)) {
			continue;
		}
		const p = structuredClone(current);
		if (
			applyLegacyReleasesToCurrentRecord(
				p,
				leagueState,
				releasedPlayers,
				info.releaseEventsByPid.get(pid) ?? [],
			)
		) {
			out.push({ store: "players", id: pid, type: "put", value: p });
		}
	}

	return out;
};

// A checkpoint's stores, from a device that hadn't upgraded yet. Converted in
// place the same way the database upgrade converts a league, with the
// checkpoint's own releasedPlayers rows and events.
export const upgradeLegacySnapshotStores = (
	stores: Record<string, unknown[]>,
) => {
	for (const event of stores.events ?? []) {
		upgradeLegacyCollegeEvent(event);
	}

	const collegeGames = stores[LEGACY_COLLEGE_GAMES];
	delete stores[LEGACY_COLLEGE_GAMES];
	if (Array.isArray(collegeGames) && Array.isArray(stores.games)) {
		stores.games.push(...collegeGames);
	}

	const collegeSchedule = stores[LEGACY_COLLEGE_SCHEDULE];
	delete stores[LEGACY_COLLEGE_SCHEDULE];
	if (Array.isArray(collegeSchedule)) {
		(stores.schedule ??= []).push(
			...collegeSchedule.map((row) => collegeScheduleOfLegacy(row as any)),
		);
	}

	const collegeAwards = stores[LEGACY_COLLEGE_AWARDS];
	delete stores[LEGACY_COLLEGE_AWARDS];
	if (Array.isArray(collegeAwards)) {
		(stores.awards ??= []).push(
			...collegeAwards.map((row) => rowOfCollegeAwards(row as any)),
		);
	}

	// College feats an older build kept in a store of their own (before
	// version 106): rows of playerFeats, numbered after its own, as the
	// database upgrade numbers them.
	const collegeFeats = stores[LEGACY_COLLEGE_FEATS];
	delete stores[LEGACY_COLLEGE_FEATS];
	if (Array.isArray(collegeFeats) && collegeFeats.length > 0) {
		const playerFeats = (stores.playerFeats ??= []) as any[];
		let fid = 0;
		for (const feat of playerFeats) {
			if (typeof feat?.fid === "number" && feat.fid > fid) {
				fid = feat.fid;
			}
		}
		for (const feat of collegeFeats as any[]) {
			fid += 1;
			playerFeats.push({ ...feat, fid });
		}
	}

	// The College Hall of Fame an older build kept as a list of pids (the
	// collegeHof game attribute, before version 106): flags on the players.
	if (Array.isArray(stores.gameAttributes)) {
		const rows = stores.gameAttributes as any[];
		const i = rows.findIndex((row) => row?.key === "collegeHof");
		if (i >= 0) {
			const pids = new Set(
				(gameAttributesArrayToObject([rows[i]]).collegeHof as
					| number[]
					| undefined) ?? [],
			);
			rows.splice(i, 1);
			for (const p of (stores.players ?? []) as any[]) {
				if (pids.has(p?.pid)) {
					p.collegeHof = 1;
				}
			}
		}
	}

	const schoolSeasons = stores[LEGACY_SCHOOL_SEASONS];
	delete stores[LEGACY_SCHOOL_SEASONS];
	if (Array.isArray(schoolSeasons) && schoolSeasons.length > 0) {
		const schools = new Map(
			((stores.schools ?? []) as School[]).map((s) => [s.sid, s]),
		);
		const teamSeasons = (stores.teamSeasons ??= []) as any[];
		const teamStats = (stores.teamStats ??= []) as any[];
		for (const old of schoolSeasons) {
			if (isLegacySchoolSeason(old)) {
				const rows = legacySchoolSeasonRows(old, schools.get(old.sid));
				teamSeasons.push(rows.teamSeason);
				teamStats.push(...rows.teamStats);
			}
		}
	}

	// Schools' head-to-head kept on their season rows by an older build: rows
	// of headToHeads (common/collegeHeadToHead.ts).
	if (Array.isArray(stores.teamSeasons)) {
		const olds = (stores.teamSeasons as any[]).filter(
			(row) => isSchoolTid(row.tid) && hasLegacySchoolHeadToHead(row),
		);
		if (olds.length > 0) {
			const headToHeads = (stores.headToHeads ??= []) as HeadToHead[];
			for (const [season, rows] of Map.groupBy(olds, (row) => row.season)) {
				const i = headToHeads.findIndex((row) => row.season === season);
				const merged = addLegacySchoolHeadToHeads(
					i >= 0 ? headToHeads[i] : undefined,
					season,
					rows,
					schoolTid,
				);
				if (i >= 0) {
					headToHeads[i] = merged;
				} else {
					headToHeads.push(merged);
				}
			}
			for (const row of olds) {
				delete row.h2h;
				delete row.h2hPost;
			}
		}
	}

	// The college level's tournaments kept on school rows and its live
	// brackets by an older build: rows of playoffSeries
	// (common/collegePlayoffSeries.ts), for seasons with none.
	if (Array.isArray(stores.teamSeasons)) {
		const schoolSeasons = (stores.teamSeasons as any[]).filter((row) =>
			isSchoolTid(row.tid),
		);
		if (schoolSeasons.length > 0) {
			const attrs = gameAttributesArrayToObject(
				((stores.gameAttributes ?? []) as any[]).filter(
					(row) => row && typeof row.key === "string",
				),
			) as Record<string, any>;
			const playoffSeries = (stores.playoffSeries ??= []) as PlayoffSeries[];
			const have = new Set(
				playoffSeries
					.filter((row) => isCollegePlayoffRow(row))
					.map((row) => row.college?.season),
			);
			playoffSeries.push(
				...legacyCollegePlayoffRows({
					schoolSeasons,
					games: ((stores.games ?? []) as any[]).filter(
						(game) => isCollegeGid(game.gid) && game.kind === "confTourney",
					),
					confs: attrs.collegeConfs ?? [],
					nationalName: attrs.collegeTourneyName || "National Tournament",
					secondName: attrs.collegeSecondTourneyName || "Invitational",
					postseason: attrs.collegePostseason,
					hasRows: (season) => have.has(season),
				}),
			);
		}
	}

	// The brackets an older build was playing from a working copy (the
	// collegePostseason game attribute, before version 99): the season's rows
	// again from it, with the events' placing games, and the copy gone.
	if (Array.isArray(stores.gameAttributes)) {
		const rows = stores.gameAttributes as any[];
		const i = rows.findIndex((row) => row?.key === "collegePostseason");
		if (i >= 0) {
			const postseason = gameAttributesArrayToObject([rows[i]])
				.collegePostseason as CollegePostseason | undefined;
			rows.splice(i, 1);
			if (postseason?.brackets) {
				const cids = new Map(
					((stores.schools ?? []) as any[]).map((s) => [s.sid, s.cid]),
				);
				const [lo, hi] = collegePlayoffKeyRange(postseason.season);
				const live = liveLegacyCollegePlayoffRows(
					postseason,
					(sid) => cids.get(sid) ?? 0,
				);
				stores.playoffSeries = [
					...((stores.playoffSeries ?? []) as PlayoffSeries[]).filter(
						(row) => row.season < lo || row.season > hi,
					),
					...live,
				];
				if (Array.isArray(stores.schedule)) {
					const orphans = new Set(
						orphanCollegePostseasonGids(
							live,
							postseason.season,
							(stores.schedule as any[]).map((game) => game.gid),
						),
					);
					stores.schedule = (stores.schedule as any[]).filter(
						(game) => !orphans.has(game.gid),
					);
				}
			}
		}
	}

	// College players on schools' rosters an older build kept at
	// PLAYER.COLLEGE: under their schools' tids (version 100,
	// common/college.ts collegeTidOf).
	if (
		Array.isArray(stores.players) &&
		stores.players.some((p: any) => p?.tid === PLAYER.COLLEGE)
	) {
		const season = unwrapGameAttribute(
			gameAttributesArrayToObject(
				((stores.gameAttributes ?? []) as any[]).filter(
					(row) => row && typeof row.key === "string",
				),
			),
			"season",
		);
		if (typeof season === "number") {
			for (const p of stores.players as any[]) {
				if (p?.tid === PLAYER.COLLEGE) {
					p.tid = collegeTidOf(p, season);
				}
			}
		}
	}

	// High schoolers committed to a school an older build kept as draft
	// prospects (before version 108): college players.
	if (
		Array.isArray(stores.players) &&
		stores.players.some(
			(p: any) => p?.tid === PLAYER.UNDRAFTED && p.school !== undefined,
		)
	) {
		const season = unwrapGameAttribute(
			gameAttributesArrayToObject(
				((stores.gameAttributes ?? []) as any[]).filter(
					(row) => row && typeof row.key === "string",
				),
			),
			"season",
		);
		if (typeof season === "number") {
			for (const p of stores.players as any[]) {
				if (p) {
					moveLegacyCommittedProspect(p, season);
				}
			}
		}
	}

	// Picks out of school set back to their first season's ratings (before
	// version 111).
	for (const p of (stores.players ?? []) as any[]) {
		if (p && draftedOffFirstRow(p)) {
			draftRatingsFromRows(p);
		}
	}

	// Coaches' lineups an older build kept on the school (before version
	// 101): on the players, as BBGM keeps a team's (common/collegeLineup.ts).
	if (
		Array.isArray(stores.schools) &&
		Array.isArray(stores.players) &&
		stores.schools.some(isLegacySchoolLineup)
	) {
		const rosters = Map.groupBy(
			(stores.players as any[]).filter((p) => isSchoolTid(p?.tid)),
			(p) => p.tid as number,
		);
		for (const s of stores.schools as any[]) {
			if (isLegacySchoolLineup(s)) {
				moveLegacySchoolLineup(s, rosters.get(schoolTid(s.sid)) ?? []);
			}
		}
	}

	// Schools an older build kept in a store of their own (before version
	// 102): rows of teams (common/collegeSchoolRow.ts).
	const schools = stores[LEGACY_SCHOOLS];
	delete stores[LEGACY_SCHOOLS];
	if (Array.isArray(schools) && schools.length > 0) {
		const teams = (stores.teams ??= []) as any[];
		for (const s of schools) {
			if (isLegacySchool(s)) {
				teams.push(schoolTeamRow(s));
			}
		}
	}

	const players = stores.players;
	const releasedPlayers = stores[LEGACY_RELEASED_PLAYERS];
	delete stores[LEGACY_RELEASED_PLAYERS];
	if (!Array.isArray(players)) {
		return;
	}
	if (!players.some(isLegacyPlayerRecord)) {
		for (const p of players) {
			removeStrayLegacyFields(p);
		}
		return;
	}

	const gameAttributes = gameAttributesArrayToObject(
		((stores.gameAttributes ?? []) as any[]).filter(
			(row) => row && typeof row.key === "string",
		),
	);
	const season = unwrapGameAttribute(gameAttributes, "season");
	const phase = unwrapGameAttribute(gameAttributes, "phase");
	if (typeof season !== "number" || typeof phase !== "number") {
		throw new Error(
			"Can't convert the checkpoint's contracts: it has no season or phase",
		);
	}
	const numGames = unwrapGameAttribute(gameAttributes, "numGames");
	const teamSeasons = ((stores.teamSeasons ?? []) as any[]).filter(
		(ts) => ts?.season === season,
	);
	const leagueState: LeagueStateForUpgrade = {
		fractionCurrentSeasonPaid: getFractionCurrentSeasonPaid(
			teamSeasons,
			typeof numGames === "number" ? numGames : 0,
		),
		phase,
		season,
	};

	const info = createLegacyContractInfoByPid();
	for (const rp of releasedPlayers ?? []) {
		addLegacyReleasedPlayer(info, rp);
	}
	for (const event of stores.events ?? []) {
		addLegacyEvent(info, event);
	}

	for (const p of players as any[]) {
		if (isLegacyPlayerRecord(p)) {
			upgradeLegacyPlayer(p, leagueState, info);
		} else if (p && !Array.isArray(p.contracts)) {
			p.contracts = [];
		} else {
			removeStrayLegacyFields(p);
		}
	}
};
