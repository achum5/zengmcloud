// THE SERVER'S OWN COPY OF THE LEAGUE, in memory.
//
// It is opened from a full copy kept in the room's storage, brought up to date
// with the versions saved since, and changed only by playing something on it
// (play), whose changes come back ready to be saved as the next versions. A
// copy whose changes couldn't be saved is thrown away and opened again.

import { LOTTERY_LEAD_MS, lotteryOver } from "../src/common/draftTimes.ts";
import { createHash, randomInt } from "node:crypto";
import { gunzip, gzip } from "node:zlib";
import { promisify } from "node:util";
import {
	SERVER_ID,
	SERVER_LID,
	SERVER_NAME,
	SERVER_UNDO_FROM,
	type OwnAttributes,
} from "../src/common/leagueServer.ts";
import { roomNow } from "../src/common/roomClock.ts";
import {
	LEAGUE_DATABASE_VERSION,
	PHASE,
	PHASE_TEXT,
} from "../src/common/constants.ts";
import type { Conditions, Phase, SyncedAutoPlay } from "../src/common/types.ts";
import Cache from "../src/worker/db/Cache.ts";
import { changeTracker } from "../src/worker/db/changeTracker.ts";
import { type Layout, layOut, layoutOf } from "../src/worker/db/layout.ts";
import { connectLeague, connectMeta, idb } from "../src/worker/db/index.ts";
import { connectionOf, rowsAsKept } from "../src/worker/db/packedStores.ts";
import {
	isStoredPacked,
	storedFromText,
	storedToText,
} from "../src/common/packedRow/storedRow.ts";
import { allStar, freeAgents, game, league } from "../src/worker/core/index.ts";
import {
	autoPlayStopsAt,
	cleanupAutoPlay,
} from "../src/worker/core/league/autoPlay.ts";
import {
	captureChangeset,
	isDeviceLocal,
	summarizeChangesetForRefresh,
	type SyncChange,
} from "../src/worker/core/sync/changeset.ts";
import { OWN_ATTRIBUTES } from "../src/worker/core/sync/serverCalls.ts";
import {
	isSingleGameSimActive,
	setAfterActionHook,
} from "../src/worker/core/sync/afterActionHook.ts";
import {
	setClockGamesSimmedHook,
	setLiveHoldHook,
	type ClockGameSimmed,
} from "../src/worker/core/sync/liveBroadcastHook.ts";
import { endLiveSimNotificationHold } from "../src/worker/core/sync/liveSimNotificationHold.ts";
import {
	buildNotifications,
	endsDay,
	type NotificationOpts,
} from "../src/worker/core/sync/notifications.ts";
import { setRoomAutoPlay } from "../src/worker/core/sync/roomAutoPlayClock.ts";
import { everyTeamReadyFor } from "../src/worker/core/sync/draftReady.ts";
import {
	setRoomAgreedToStopCheck,
	setRoomReadyRefresher,
	setTradeDeadlineGateActive,
} from "../src/worker/core/sync/tradeDeadlineGate.ts";
import {
	claimForServer,
	type SimDayClaimDoc,
} from "../src/worker/core/sync/simDayClaimPolicy.ts";
import { setServerFence } from "../src/worker/core/sync/simDayFence.ts";
import { setDraftBoardsAsker } from "../src/worker/core/sync/draftBoard.ts";
import { setFaBoardsAsker } from "../src/worker/core/sync/faBoard.ts";
import {
	setLotteryShower,
	type LotteryToShow,
} from "../src/worker/core/sync/draftNight.ts";
import { setNewsTaker } from "../src/worker/core/sync/tellRoom.ts";
import {
	COPY_FORMAT,
	layLeague,
	packLeague,
} from "../src/worker/core/sync/leagueCopy.ts";
import type {
	DraftReadyEntry,
	DraftBoardEntry,
	FaBoardEntry,
} from "../src/worker/core/sync/types.ts";
import {
	compressSerialized,
	decompressSerialized,
	deserializeChangeset,
	serializeChangeset,
} from "../src/worker/core/sync/serialize.ts";
import { applyVersionedChangeset } from "../src/worker/core/sync/v2/applyVersion.ts";
import { onePerRecord } from "../src/worker/core/sync/v2/onePerRecord.ts";
import {
	firstPart,
	queuePieces,
} from "../src/worker/core/sync/v2/payloadParts.ts";
import { APPLIED_VERSION_KEY } from "../src/worker/core/sync/v2/protocol.ts";
import {
	liveClockGames,
	setClockGamesListener,
} from "../src/worker/util/clockGames.ts";
import { env } from "../src/worker/util/env.ts";
import { g, helpers, local, sim } from "../src/worker/util/index.ts";
import { UndoLog } from "../src/worker/util/UndoLog.ts";
import type { Notice } from "./news.ts";

let captured: SyncChange[] = [];
let simmed: ClockGameSimmed[] = [];
// Which of the day's games have been simmed, or are being on a GM's device
// right now, by the room.
let simDay: SimDayClaimDoc | undefined;
let beingPlayed = false;
// What there is to tell of it (news.ts), if there's anybody to tell.
let news: Notice[] = [];
// The lottery it held, for everybody to watch.
let reveal: LotteryToShow | undefined;
setLotteryShower((lottery) => {
	reveal = lottery;
});
let toldHow: Pick<NotificationOpts, "discord" | "memberSchools"> | undefined;
let told = new Set<string>();
export const tellNews = (how: typeof toldHow) => {
	toldHow = how;
};

// What has been written since the last time, and the news in it. (A game by
// itself is none: the end of its day tells of them all.)
const gather = async (label: string) => {
	const changeset = await captureChangeset();
	captured.push(...changeset.changes);
	if (
		toldHow &&
		changeset.changes.length > 0 &&
		(!isSingleGameSimActive() || endsDay(changeset))
	) {
		try {
			const notices: Notice[] = await buildNotifications(label, changeset, {
				isHost: true,
				authorName: SERVER_NAME,
				fromServer: true,
				told,
				...toldHow,
			});
			for (const notice of notices) {
				if (reveal && notice.path === "draft_lottery") {
					notice.notBefore = lotteryOver(
						Date.now() + LOTTERY_LEAD_MS,
						reveal.picks,
					);
				}
			}
			news.push(...notices);
		} catch (error) {
			// (The league goes on without.)
			console.error("Its news couldn't be made", error);
		}
	}
};

// Something one of its people does, as part of what is played.
export const asMoveOf = async <T>(
	by: string | undefined,
	label: string,
	run: () => Promise<T>,
) => {
	const from = news.length;
	const value = await run();
	await gather(label);
	for (const notice of news.slice(from)) {
		notice.by = by;
	}
	return value;
};

// (The game's own sync layer, imported with its worker, has set these to a
// device's. Here everything a play writes is gathered up in play, below.)
export const takeOverHooks = () => {
	setAfterActionHook(async (type, name) => {
		await gather(`${type}.${name}`);
		return true;
	});
	setNewsTaker((notice) => {
		if (toldHow) {
			news.push(notice);
		}
	});
	setClockGamesSimmedHook(async (games) => {
		simmed.push(...games);
	});
	setLiveHoldHook(() => {
		const live = liveClockGames(roomNow()).filter(
			(game) => g.get("phase") === PHASE.PLAYOFFS || game.playoffs,
		);
		return live.length > 0
			? { till: Math.max(...live.map(({ endsAt }) => endsAt)) }
			: undefined;
	});
	// Nobody's screen hangs on this: no scores bar, ticker or pop-ups to work
	// out, and no live games to keep moving on one.
	env.onServer = true;
	setClockGamesListener(undefined);
	setServerFence((ask) => {
		const claimed = claimForServer(simDay, {
			...ask,
			holderId: SERVER_ID,
			now: Date.now(),
		});
		if (!claimed) {
			beingPlayed = true;
			return false;
		}
		simDay = claimed;
		return true;
	});
	// Stops the league has set wait for every team to be ready.
	setTradeDeadlineGateActive(true);
	newUndoLog();
};

// What can still be undone, by whoever did it. (Numbered from somewhere else
// each time: a move of an hour ago isn't one of now.)
const newUndoLog = () => {
	local.undoLog = new UndoLog(
		SERVER_UNDO_FROM + randomInt(1_000_000) * 100_000,
		() => g.get("userTid"),
	);
};

// What the game asks a device's listeners, the room is asked here: whether
// every team has readied up for a stop (a stop in front of the league), with
// auto play there to play it, and which free agents and prospects each team is
// after.
export const askTheRoom = (
	room: {
		readyUps(): Promise<Record<string, DraftReadyEntry | null>>;
		faBoards(): Promise<Record<string, FaBoardEntry | null>>;
		draftBoards(): Promise<Record<string, DraftBoardEntry | null>>;
	},
	autoPlayOn: () => boolean,
) => {
	let ready: Record<string, DraftReadyEntry | null> = {};
	setRoomReadyRefresher(
		async () => {
			ready = await room.readyUps();
			return true;
		},
		() => true,
	);
	setRoomAgreedToStopCheck(
		(stop) =>
			stop.kind === "day" && autoPlayOn() && everyTeamReadyFor(stop, ready),
	);
	setFaBoardsAsker(() => room.faBoards());
	setDraftBoardsAsker(() => room.draftBoards());
};

const stores = () => [...(idb.league as any).objectStoreNames] as string[];

const emptyDatabase = async () => {
	(idb as any).meta ??= await connectMeta();
	await idb.meta.put("leagues", {
		lid: SERVER_LID,
		name: "",
		tid: 0,
		phaseText: "",
		teamName: "",
		teamRegion: "",
	});
	idb.cache?.stopAutoFlush();
	(idb.league as any)?.close();
	(idb as any).league = undefined;
	await new Promise<void>((resolve, reject) => {
		const request = indexedDB.deleteDatabase(`league${SERVER_LID}`);
		request.onsuccess = () => resolve();
		request.onerror = () => reject(request.error);
	});
};

// A full copy: a line on how it's laid out, then one a store ("name", keys in
// the rows or beside them) and one a record, gzipped - what a browser can read
// as well.
export const packCopy = async (version: number) => {
	await idb.cache.flush();
	const db: any = rowsAsKept(idb.league);
	const lines = [JSON.stringify(layoutOf(db))];
	for (const store of stores()) {
		const tx = db.transaction(store);
		const inline = tx.store.keyPath !== null;
		const rows = await tx.store.getAll();
		if (rows.length === 0) {
			continue;
		}
		const keys = inline ? undefined : await tx.store.getAllKeys();
		lines.push(JSON.stringify({ store, rows: rows.length, inline }));
		for (const [i, row] of rows.entries()) {
			lines.push(
				serializeChangeset(
					keys ? [keys[i], row] : isStoredPacked(row) ? storedToText(row) : row,
				),
			);
		}
	}
	lines.push(JSON.stringify({ version }));
	return promisify(gzip)(lines.join("\n"), { level: 3 });
};

export const openCopy = async (packed: Uint8Array): Promise<number> => {
	await emptyDatabase();
	const lines = (await promisify(gunzip)(packed)).toString("utf8").split("\n");
	const laidOut: Layout = JSON.parse(lines[0]!);
	if (laidOut.db > LEAGUE_DATABASE_VERSION) {
		throw new Error("The league's copy is from a newer version of the game");
	}
	const old: any = await layOut(SERVER_LID, laidOut);
	let version = 0;
	for (let at = 1; at < lines.length;) {
		const head = JSON.parse(lines[at]!);
		at += 1;
		if (head.version !== undefined) {
			version = head.version;
			break;
		}
		const tx = old.transaction(head.store, "readwrite");
		for (const end = at + head.rows; at < end; at += 1) {
			const row = deserializeChangeset(lines[at]!);
			void (head.inline
				? tx.store.put(storedFromText(row))
				: tx.store.put(row[1], row[0]));
			lines[at] = "";
		}
		await tx.done;
	}
	old.close();
	await openUp(version);
	return version;
};

// The copy the devices take the league from (leagueCopy.ts), in place of the one
// that is open, with what that has of its own - or, given whose team it is to
// go by, as a league new here.
export const openDevicesCopy = async ({
	version,
	pieces,
	room,
	userTid = g.get("userTid"),
	own,
}: {
	version: number;
	pieces: AsyncIterator<Uint8Array>;
	room: string;
	userTid?: number;
	own?: Record<string, unknown[]>;
}) => {
	await emptyDatabase();
	await layLeague({ lid: SERVER_LID, pieces, version, room, userTid, own });
	await openUp(version);
};

export type DevicesCopy = {
	version: number;
	pieces: Uint8Array[];
	format: number;
	database: number;
};

// The league as the devices take it: the kind this version of the game makes.
export const DEVICES_COPY = `${COPY_FORMAT}.${LEAGUE_DATABASE_VERSION}`;

export const packDevicesCopy = async (
	version: number,
): Promise<DevicesCopy> => {
	await idb.cache.flush();
	return {
		version,
		pieces: await packLeague(idb.league),
		format: COPY_FORMAT,
		database: LEAGUE_DATABASE_VERSION,
	};
};

// The database is there: the league in it, at this version.
const openUp = async (version: number) => {
	const db: any = await connectLeague(SERVER_LID);
	connectionOf(db).packs = false;
	const tx = db.transaction("gameAttributes", "readwrite");
	void tx.store.put({ key: APPLIED_VERSION_KEY, value: version });
	await tx.done;

	idb.league = db;
	// (Another league's may be what's there.)
	helpers.resetG();
	g.setWithoutSavingToDB("lid", SERVER_LID);
	idb.cache = new Cache();
	await idb.cache.fill();
	await league.loadGameAttributes();
	idb.cache.stopAutoFlush();
	changeTracker.enable();
	changeTracker.reset();
	newUndoLog();
	captured = [];
	simmed = [];
};

export const applyVersion = async (
	version: number,
	action: string,
	serialized: string,
) => {
	const changeset = deserializeChangeset(
		await decompressSerialized(serialized),
	);
	const outcome = await applyVersionedChangeset({
		version,
		action,
		changeset,
	} as any);
	if (outcome !== "apply") {
		throw new Error(`Version ${version} did not apply: ${outcome}`);
	}
	// (What the game goes by comes from the league as it is now, as on any
	// device: refreshAfterApply.)
	const { touchedGameAttributes, touchedSeason } =
		summarizeChangesetForRefresh(changeset);
	if (touchedSeason) {
		const season = await idb.cache.gameAttributes.get("season");
		await idb.cache.flush();
		await idb.cache.fill(season!.value as number);
		idb.cache.stopAutoFlush();
		local.playerOvrMeanStdStale = true;
	}
	if (touchedGameAttributes) {
		await league.loadGameAttributes();
	}
	local.seasonLeaders = undefined;
	local.minFractionDiffs = undefined;
	changeTracker.reset();
};

// What the room has been told about auto play, for the parts of the game that
// go by it (whether a day waits for the clock's midnight).
export const setAutoPlay = (autoPlay: SyncedAutoPlay | undefined) => {
	setRoomAutoPlay(autoPlay);
};

// The rest of a sim of many days, after the first of them: each is saved
// before the next is played, with whatever GMs did in between.
export type Rest =
	| {
			days: number;
			// Up to the end of the playoff round.
			round?: true;
			// The part of the season it is a sim of.
			phase: Phase;
	  }
	// Auto play through whole seasons, up to this.
	| { until: { season: number; phase: Phase } };

export type Played = {
	// The payloads of the versions to save, in order.
	payloads: string[];
	records: number;
	// Play-by-play of the games simmed at their tips, packed, by gid, with
	// when each is over.
	games: { gid: number; packed: string; until: number }[];
	rest?: Rest;
	// Which of the day's games have been simmed by now, if any just were.
	simDay?: SimDayClaimDoc;
	news: Notice[];
	reveal?: LotteryToShow;
	// It couldn't go on: a GM's device is playing one of the day's games.
	beingPlayed?: boolean;
};

const payloadsOf = async (changes: SyncChange[]) => {
	const payloads: string[] = [];
	for (const piece of changes.length > 0 ? queuePieces(changes) : []) {
		let rest = piece.changes;
		while (rest.length > 0) {
			const part = await firstPart(rest);
			payloads.push(part.serialized);
			rest = part.rest;
		}
	}
	return payloads;
};

export const play = async (
	action: () => Promise<void>,
	// By the room.
	before?: SimDayClaimDoc,
): Promise<Played> => {
	captured = [];
	simmed = [];
	simDay = before;
	beingPlayed = false;
	news = [];
	told = new Set();
	reveal = undefined;
	let daysLeft: number | undefined;
	const phase = g.get("phase");
	sim.playOneDayAtATime((days) => {
		daysLeft = days;
	});
	let rest: Rest | undefined;
	try {
		await changeTracker.runCaptured(async () => {
			await action();
			await allStar.pickWhenNext();
		});
		if (local.autoPlayUntil) {
			const { season, phase } = local.autoPlayUntil;
			rest = { until: { season, phase: phase as Phase } };
		} else if (daysLeft !== undefined) {
			rest = { days: daysLeft, phase };
			if (local.playingUntilEndOfRound) {
				rest.round = true;
			}
		}
	} finally {
		sim.playOneDayAtATime(undefined);
		cleanupAutoPlay();
		local.playingUntilEndOfRound = false;
		// (A game somebody watches is theirs to watch from here.)
		local.liveSimGid = undefined;
		local.liveSimRatingsStatsPopoverPlayers = undefined;
		endLiveSimNotificationHold();
	}
	await gather("playMenu.day");
	await idb.cache.flush();

	const changes = onePerRecord(captured);
	const payloads = await payloadsOf(changes);
	const records = changes.length;

	const live = new Map(liveClockGames().map((game) => [game.gid, game]));
	const games: Played["games"] = [];
	for (const { gid, ...plays } of simmed) {
		const until = live.get(gid)?.endsAt;
		if (until !== undefined) {
			games.push({
				gid,
				packed: await compressSerialized(serializeChangeset(plays)),
				until,
			});
		}
	}
	captured = [];
	simmed = [];
	return {
		payloads,
		records,
		games,
		news,
		...(reveal ? { reveal } : {}),
		...(rest ? { rest } : {}),
		...(simDay !== before ? { simDay } : {}),
		beingPlayed,
	};
};

// Who something is done for: their team, and what their device keeps of the
// school they coach.
export type User = { tid?: number; own?: OwnAttributes };

const rowOf = (key: (typeof OWN_ATTRIBUTES)[number]) =>
	idb.cache.gameAttributes.get(key);

// Runs something as whoever it is for: some of the game goes by whose device
// it is on. What it changed of what they keep there comes back with what it
// gave, and nothing of theirs stays here.
export const asUser = async <T>(
	{ tid, own }: User,
	run: () => Promise<T>,
): Promise<{ value: T; own?: OwnAttributes }> => {
	const before = {
		userTid: g.getRaw("userTid"),
		own: OWN_ATTRIBUTES.map((key) => [key, g.getRaw(key)] as const),
		rows: await Promise.all(OWN_ATTRIBUTES.map(rowOf)),
	};
	if (tid !== undefined) {
		g.setWithoutSavingToDB("userTid", tid);
	}
	for (const key of OWN_ATTRIBUTES) {
		g.setWithoutSavingToDB(key, own?.[key] as any);
	}
	const now = () =>
		Object.fromEntries(
			OWN_ATTRIBUTES.map((key) => [key, g.getRaw(key)]),
		) as OwnAttributes;
	const had = JSON.stringify(now());
	try {
		const value = await run();
		const has = now();
		return {
			value,
			...(JSON.stringify(has) === had ? {} : { own: has }),
		};
	} finally {
		g.setWithoutSavingToDB("userTid", before.userTid);
		for (const [key, value] of before.own) {
			g.setWithoutSavingToDB(key, value as any);
		}
		for (const [i, key] of OWN_ATTRIBUTES.entries()) {
			const row = before.rows[i];
			if ((await rowOf(key)) !== row) {
				await (row
					? idb.cache.gameAttributes.put(row)
					: idb.cache.gameAttributes.delete(key));
			}
		}
	}
};

const isRegularSeason = (phase: Phase) =>
	phase === PHASE.REGULAR_SEASON || phase === PHASE.AFTER_TRADE_DEADLINE;

// The next day of it (or, of seasons, whatever comes next), to be played.
// Undefined: the league has moved on from what it was a sim of.
export const nextOf = (rest: Rest, conditions: Conditions) => {
	const phase = g.get("phase");
	if ("until" in rest) {
		const { until } = rest;
		if (autoPlayStopsAt(until as any, g.get("season"), phase)) {
			return undefined;
		}
		return async () => {
			local.autoPlayUntil = {
				...until,
				start: Date.now(),
				byStep: true,
				resolve: () => {},
				reject: () => {},
			};
			await league.autoPlay(conditions);
		};
	}
	if (
		phase !== rest.phase &&
		!(isRegularSeason(phase) && isRegularSeason(rest.phase))
	) {
		return undefined;
	}
	return async () => {
		if (phase === PHASE.FREE_AGENCY) {
			await freeAgents.play(rest.days, conditions);
		} else {
			local.playingUntilEndOfRound = rest.round === true;
			await game.play(rest.days, conditions);
		}
	};
};

// What the play menu says while it goes on.
export const restStatus = (rest: Rest) =>
	"until" in rest
		? `Auto play until ${rest.until.season} ${PHASE_TEXT[rest.until.phase]}`
		: g.get("phase") === PHASE.FREE_AGENCY
			? helpers.daysLeft(true)
			: `Playing (${helpers.daysLeft(false, rest.days)})`;

// The changes just played are in the room, as versions up to this one.
export const noteSaved = async (version: number) => {
	await (idb.league as any).put("gameAttributes", {
		key: APPLIED_VERSION_KEY,
		value: version,
	});
};

// A record written out so that two that are the same come out the same.
const inOrder = (_key: string, value: unknown) => {
	if (typeof value === "number" && !Number.isFinite(value)) {
		return `__${value}__`;
	}
	return value && typeof value === "object" && !Array.isArray(value)
		? Object.fromEntries(
				Object.entries(value).sort(([a], [b]) => (a < b ? -1 : 1)),
			)
		: value;
};

type SharedRow = { store: string; id: number | string; row: any; text: string };

async function* eachShared(): AsyncGenerator<SharedRow> {
	await idb.cache.flush();
	for (const store of stores()) {
		const tx = (idb.league as any).transaction(store);
		const [ids, rows] = await Promise.all([
			tx.store.getAllKeys(),
			tx.store.getAll(),
		]);
		for (const [i, row] of rows.entries()) {
			if (!isDeviceLocal(store as any, ids[i])) {
				yield { store, id: ids[i], row, text: JSON.stringify(row, inOrder) };
			}
		}
	}
}

const nameOf = ({ store, id }: Pick<SharedRow, "store" | "id">) =>
	`${store} ${JSON.stringify(id)}`;

// Every record league mates share, for telling two copies apart.
export const sharedRows = async (): Promise<Map<string, string>> => {
	const out = new Map<string, string>();
	for await (const row of eachShared()) {
		out.set(nameOf(row), row.text);
	}
	return out;
};

// The league as it was in a full copy, in place of the one that is open, and
// what that changes, as the versions to save. Whose team is whose, and which
// school, is the people's and not the league's: it stays as it is, but for the
// teams and schools there weren't any of then.
export const goBackTo = async (
	packed: Uint8Array,
): Promise<{ payloads: string[]; records: number }> => {
	const now = new Map<
		string,
		Pick<SharedRow, "store" | "id"> & { as: string }
	>();
	const hash = (text: string) =>
		createHash("sha256").update(text).digest("base64");
	for await (const { store, id, text } of eachShared()) {
		now.set(nameOf({ store, id }), { store, id, as: hash(text) });
	}
	const userTids = g.get("userTids");
	const collegeUserSids = g.get("collegeUserSids");

	await openCopy(packed);
	const teams = new Set(
		(await idb.cache.teams.getAll())
			.filter(({ disabled }) => !disabled)
			.map(({ tid }) => tid),
	);
	const schools = new Set(
		(await idb.cache.schools.getAll()).map(({ sid }) => sid),
	);
	await league.setGameAttributes({
		userTids: userTids.filter((tid) => teams.has(tid)),
		...(collegeUserSids
			? { collegeUserSids: collegeUserSids.filter((sid) => schools.has(sid)) }
			: {}),
	});
	// A setting there was no row of then has one with nothing in it, by which a
	// device goes back to what the game does without (loadGameAttributes).
	for (const { store, id } of now.values()) {
		if (
			store === "gameAttributes" &&
			(await idb.cache.gameAttributes.get(id as any)) === undefined
		) {
			await idb.cache.gameAttributes.put({ key: id, value: undefined } as any);
		}
	}

	const puts: SyncChange[] = [];
	for await (const { store, id, row, text } of eachShared()) {
		const name = nameOf({ store, id });
		if (now.get(name)?.as !== hash(text)) {
			puts.push({ store: store as any, id, type: "put", value: row });
		}
		now.delete(name);
	}
	const deletes: SyncChange[] = [];
	for (const { store, id } of now.values()) {
		deletes.push({ store: store as any, id, type: "delete" });
	}
	changeTracker.reset();
	return {
		// (What goes, in versions before the rest: a game that is to be played
		// again is only taken onto the schedule once it isn't there as played.)
		payloads: [...(await payloadsOf(deletes)), ...(await payloadsOf(puts))],
		records: puts.length + deletes.length,
	};
};
