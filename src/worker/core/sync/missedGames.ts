import { isCollegeGid } from "../../../common/college.ts";
import { PHASE } from "../../../common/constants.ts";
import { changeTracker } from "../../db/changeTracker.ts";
import { idb } from "../../db/index.ts";
import { g, lock } from "../../util/index.ts";
import {
	collegeClock,
	collegeDayMap,
	proDayOfCollegeDay,
} from "../collegeLevel/proDays.ts";
import { checkApplyGuard } from "./applyGuard.ts";
import {
	type Changeset,
	dropStrandedScheduleRows,
	findStrandedScheduleRows,
	isInLivePlayback,
	refreshAfterApply,
	summarizeChangesetForRefresh,
	type SyncChange,
} from "./changeset.ts";
import { syncDebugLog } from "./debugLog.ts";
import { landBetweenEdits } from "./editTurns.ts";
import { decompressSerialized, deserializeChangeset } from "./serialize.ts";
import type { SyncTransport } from "./types.ts";
import {
	commitAside,
	openAside,
	readAppliedVersion,
	stageVersion,
} from "./v2/applyVersion.ts";
import { recordKey } from "./v2/moves.ts";

// A GAME THE LEAGUE HAS PLAYED, STILL TO BE PLAYED HERE.
//
// The marker says which of the room's versions this device has, and one it says
// is here is never read again. So when it was wrong once (an app closed in the
// middle of saving a game it had just sent: db/Cache.ts flush), the game stayed
// on this device's schedule for good, with its result on everybody else's:
// college Feb 11 with 5 games and 4 finals, two weeks later (Alex, 2026-12-28).
// And the device in charge of simming would have played it a second time.
//
// The league plays its days in order, so a game of a day that is over is one of
// those. Its version is looked up in the room, and what it did is laid here
// again together with whatever was done since to the same records, which end as
// everybody else has them. Only this device's own copy is written, nothing goes
// up: any number of devices can do it at once.

type MissedGame = {
	gid: number;
	// The pro day it was played on, or with.
	day: number;
};

export const findMissedGames = async (): Promise<MissedGame[]> => {
	const season = g.get("season");
	const phase = g.get("phase");
	const missed: MissedGame[] = [];

	const { gids } = await findStrandedScheduleRows();
	for (const gid of gids) {
		const row = await idb.cache.schedule.get(gid);
		if (row) {
			missed.push({ gid, day: row.day });
		}
	}

	if (
		g.get("collegeLevel") &&
		phase >= PHASE.REGULAR_SEASON &&
		collegeDayMap(season)
	) {
		// The nights over: the ones that go with the pro days before today's, all
		// of them once the pros' regular season is.
		const through =
			phase > PHASE.AFTER_TRADE_DEADLINE
				? Infinity
				: ((await collegeClock())?.playedThrough ?? 0);
		for (const row of await idb.cache.collegeSchedule()) {
			const day = proDayOfCollegeDay(season, row.day);
			if (row.day <= through && day !== undefined) {
				missed.push({ gid: row.gid, day });
			}
		}
	}

	return missed.sort((a, b) => a.day - b.day);
};

type Version = { authorId: string; action: string; at: number } & Changeset;

export type MissedGamesEngine = {
	transport: Pick<
		SyncTransport,
		"fetchV2Delta" | "fetchV2DeltaDirect" | "isV2DeltaGone"
	>;
	isCaughtUp: () => boolean;
	getPersistedSeq: () => number;
	pendingUploadCount: () => Promise<number>;
};

const READ_MS = 8000;
// Read ahead while going through them in order.
const AHEAD = 3;

const sleep = (ms: number) =>
	new Promise<undefined>((resolve) => {
		setTimeout(resolve, ms);
	});

// The room's versions, one at a time. Undefined: it doesn't have it any more.
// Throws when it can't be told.
const versionReader = ({ transport }: MissedGamesEngine) => {
	const fetchOne = async (version: number): Promise<Version | undefined> => {
		let delta;
		try {
			delta = await Promise.race([
				transport.fetchV2Delta!(version).then((found) => found ?? "none"),
				sleep(READ_MS),
			]);
		} catch {
			// Asked for the other way.
		}
		delta ??= await Promise.race([
			transport.fetchV2DeltaDirect?.(version),
			sleep(READ_MS),
		]);
		if (delta === "none") {
			if ((await transport.isV2DeltaGone?.(version)) === false) {
				throw new Error(`Version ${version} couldn't be read`);
			}
			return undefined;
		}
		if (delta === undefined) {
			throw new Error(`Version ${version} didn't come`);
		}
		const { changes } = deserializeChangeset(
			await decompressSerialized(delta.serialized),
		) as Changeset;
		const { authorId, action, at } = delta;
		return { authorId, action, at, changes };
	};

	const ahead = new Map<number, Promise<Version | undefined>>();
	return async (version: number, through = version) => {
		for (const other of ahead.keys()) {
			if (other < version || other > version + AHEAD) {
				ahead.delete(other);
			}
		}
		for (let v = version; v <= Math.min(through, version + AHEAD); v++) {
			if (!ahead.has(v)) {
				const reading = fetchOne(v);
				// (One that is never waited for can fail.)
				reading.catch(() => {});
				ahead.set(v, reading);
			}
		}
		const found = ahead.get(version)!;
		ahead.delete(version);
		return found;
	};
};
type ReadVersion = ReturnType<typeof versionReader>;

// A game played, not one something was noted on later.
const isResult = (change: SyncChange) =>
	change.store === "games" &&
	change.type === "put" &&
	change.paths === undefined &&
	change.patch === undefined;

const takesOff = ({ changes }: Version, gids: ReadonlySet<number>) =>
	changes
		.filter(
			(change) =>
				isResult(change) ||
				(change.store === "schedule" && change.type === "delete"),
		)
		.map(({ id }) => Number(id))
		.filter((gid) => gids.has(gid));

// The pro day a version's games were played on, if it has any.
const dayOf = ({ changes }: Version, season: number) => {
	let last: number | undefined;
	for (const change of changes) {
		if (!isResult(change)) {
			continue;
		}
		const { gid, day, season: played } = change.value;
		const college = isCollegeGid(gid);
		if (played !== season) {
			// (Not a season of College History, played whenever.)
			if (!college) {
				last ??= -Infinity;
			}
			continue;
		}
		const proDay = college ? proDayOfCollegeDay(season, day) : day;
		if (proDay !== undefined) {
			last = Math.max(last ?? -Infinity, proDay);
		}
	}
	return last;
};

// The version that has a game, among the ones through `through`. Days are
// played in order, so an earlier day is looked for first, in longer and longer
// steps back, and the versions after it are gone through. "gone": the room
// keeps versions for so long, and that day's are over.
export const findVersionOf = async (
	{ gid, day }: MissedGame,
	through: number,
	read: ReadVersion,
): Promise<number | "gone" | undefined> => {
	const season = g.get("season");
	const gids = new Set([gid]);
	let sawGone = false;
	const dayAt = new Map<number, number | undefined>();
	// Whether the first games from version `from` on are of an earlier day.
	const isEarlier = async (from: number, to: number) => {
		for (let version = from; version < to; version++) {
			if (!dayAt.has(version)) {
				const found = await read(version);
				sawGone ||= found === undefined;
				dayAt.set(version, found ? dayOf(found, season) : -Infinity);
			}
			const played = dayAt.get(version);
			if (played !== undefined) {
				return played < day;
			}
		}
		return false;
	};

	let from = 0;
	let to = through + 1;
	for (let step = 16; to > 1; step *= 2) {
		const at = Math.max(1, to - step);
		if (await isEarlier(at, to)) {
			from = at;
			break;
		}
		to = at;
	}
	while (to - from > 32) {
		const at = Math.floor((from + to) / 2);
		if (await isEarlier(at, to)) {
			from = at;
		} else {
			to = at;
		}
	}

	let sawEarlier = false;
	for (let version = Math.max(1, from); version <= through; version++) {
		const found = await read(version, through);
		if (!found) {
			continue;
		}
		if (takesOff(found, gids).length > 0) {
			return version;
		}
		const played = dayOf(found, season);
		if (played !== undefined && played > day) {
			break;
		}
		sawEarlier ||= played !== undefined && played < day;
	}
	return sawGone && !sawEarlier ? "gone" : undefined;
};

// A change too big for one version goes up as a few in a row (payloadParts.ts),
// and what is missing here is all of it.
const MAX_PARTS = 4;
const partsAround = async (
	version: number,
	through: number,
	read: ReadVersion,
) => {
	const one = (await read(version))!;
	const same = async (other: number) => {
		const found =
			other >= 1 && other <= through ? await read(other) : undefined;
		return found?.authorId === one.authorId && found.action === one.action;
	};
	let first = version;
	while (version - first < MAX_PARTS && (await same(first - 1))) {
		first -= 1;
	}
	let last = version;
	while (last - version < MAX_PARTS && (await same(last + 1))) {
		last += 1;
	}
	return { first, last };
};

// Lay what the version with the first of the missed games did, and all that was
// done to the same records since. False: something else was going on here.
const layAgain = async (
	engine: MissedGamesEngine,
	missed: MissedGame[],
	version: number,
	read: ReadVersion,
	current: () => boolean,
) => {
	const startedAt = Date.now();
	const gids = new Set(missed.map(({ gid }) => gid));
	const { first, last } = await partsAround(
		version,
		await readAppliedVersion(),
		read,
	);
	const run = openAside(first);
	const records = new Set<string>();
	while (current()) {
		const through = await readAppliedVersion();
		for (let at = run.next; at <= through; at++) {
			const found = await read(at, through);
			if (!found) {
				throw new Error(`The room doesn't have version ${at}`);
			}
			if (at <= last || takesOff(found, gids).length > 0) {
				for (const { store, id } of found.changes) {
					records.add(recordKey(store, id));
				}
			}
			const { authorId, action, at: madeAt } = found;
			const changes = found.changes.filter(({ store, id }) =>
				records.has(recordKey(store, id)),
			);
			await stageVersion(run, {
				version: at,
				authorId,
				action,
				at: madeAt,
				changeset: { changes },
			});
			if (!current()) {
				return false;
			}
		}

		let written: SyncChange[] | undefined;
		await landBetweenEdits(async () => {
			if (
				current() &&
				checkApplyGuard() &&
				!changeTracker.midway() &&
				changeTracker.size() === 0 &&
				!changeTracker.unqueued() &&
				(await engine.pendingUploadCount()) === 0 &&
				(await readAppliedVersion()) === through
			) {
				written = await commitAside(run);
			}
		});
		if (written) {
			syncDebugLog("v2:missed-games-laid", {
				gids: [...gids],
				first,
				through,
				records: records.size,
				written: written.length,
				ms: Date.now() - startedAt,
			});
			await refreshAfterApply({
				...summarizeChangesetForRefresh({ changes: written }),
				refreshUI: true,
				sweepGames: false,
				redirect: false,
			});
			return true;
		}
		// (One landed meanwhile: on it goes. Anything else: another time.)
		if ((await readAppliedVersion()) === through) {
			return false;
		}
	}
	return false;
};

// How long a game has to look missed before the room is asked: a day can come in
// a few versions.
const SURE_MS = 10_000;
const AGAIN_MS = 60_000;

export const createMissedGames = (
	engine: MissedGamesEngine,
	// Whether this is still the league's connection.
	isCurrent: () => boolean,
) => {
	// Games the room has no result of: the league hasn't played them either.
	const unplayed = new Set<number>();
	const since = new Map<number, number>();
	let checkedAt: number | undefined;
	let notBefore = 0;
	let looking: Promise<void> | undefined;

	const find = async () =>
		(await findMissedGames()).filter(({ gid }) => !unplayed.has(gid));

	const canLook = () =>
		isCurrent() &&
		engine.isCaughtUp() &&
		engine.transport.fetchV2Delta !== undefined &&
		checkApplyGuard() &&
		!changeTracker.midway() &&
		!lock.get("newPhase");

	const look = async (sure: boolean) => {
		const version = engine.getPersistedSeq();
		const missed = await find();
		if (missed.length === 0) {
			checkedAt = version;
			since.clear();
			return;
		}
		const now = Date.now();
		for (const { gid } of missed) {
			if (!since.has(gid)) {
				since.set(gid, now);
			}
		}
		if (!sure && now - since.get(missed[0]!.gid)! < SURE_MS) {
			return;
		}

		const read = versionReader(engine);
		const [game] = missed;
		const found = await findVersionOf(game!, await readAppliedVersion(), read);
		if (!isCurrent()) {
			return;
		}
		syncDebugLog("v2:missed-game", { ...game, found, missed: missed.length });
		if (found === undefined) {
			unplayed.add(game!.gid);
		} else if (found === "gone") {
			// The league went past it days ago and its result can't be had. Not
			// played again from here, at least.
			changeTracker.beginApply();
			try {
				await dropStrandedScheduleRows([game!.gid]);
			} finally {
				changeTracker.endApply();
			}
		} else if (!(await layAgain(engine, missed, found, read, isCurrent))) {
			notBefore = Date.now() + SURE_MS;
		}
	};

	const start = (sure: boolean) => {
		looking ??= look(sure)
			.catch((error) => {
				notBefore = Date.now() + AGAIN_MS;
				syncDebugLog("v2:missed-games-failed", { error: String(error) });
			})
			.finally(() => {
				looking = undefined;
			});
		return looking;
	};

	return {
		// Every few seconds. (Under a game being watched it can wait.)
		tick() {
			if (
				!looking &&
				checkedAt !== engine.getPersistedSeq() &&
				Date.now() >= notBefore &&
				!isInLivePlayback() &&
				canLook()
			) {
				void start(false);
			}
		},

		// Before a sim here, which would play them again. False: not all there
		// yet.
		async settle(ms: number) {
			const deadline = Date.now() + ms;
			while (canLook() && (await find()).length > 0) {
				const left = deadline - Date.now();
				if (left <= 0) {
					return false;
				}
				await Promise.race([start(true), sleep(left)]);
				if (notBefore > Date.now()) {
					return (await find()).length === 0;
				}
			}
			return true;
		},
	};
};

// The connected league's.
let current: ReturnType<typeof createMissedGames> | undefined;
export const setMissedGames = (missedGames: typeof current) => {
	current = missedGames;
};
export const missedGamesTick = () => {
	current?.tick();
};
const SETTLE_MS = 20_000;
export const missedGamesSettled = async () =>
	(await current?.settle(SETTLE_MS)) ?? true;
