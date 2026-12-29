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
import { LOOKED_KEY } from "./v2/protocol.ts";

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
//
// Nothing is simmed here till it's done, so it has to get done: hundreds of
// versions can have come since, on a phone, on a bad line. What was read is
// kept, whatever comes in between, and only what can't be had ends it.
// (Ben, 2026-12-28: "still getting a result it missed", at every try.)
//
// A game can also be on the schedule because the league never played it. That
// takes as much looking to find out, and it was found out again at every start
// of the app, with the first sim waiting for it (Alex, 2026-12-29: 94 seconds,
// over one college game of two months before). So it is kept with the league how
// far the room has been gone through for a game: from there on next time.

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
	// Whether a change of this device's own to one of these records is still to
	// go up.
	isWaitingOn: (records: ReadonlySet<string>) => Promise<boolean>;
};

// How long a version has to come, and when it is asked for the other way as
// well (which is then the first to be asked, if that is the one that answers).
const READ_MS = 20_000;
const OTHER_WAY_MS = 1500;
// Read ahead while going through them in order.
const AHEAD = 6;

const sleep = (ms: number) =>
	new Promise<undefined>((resolve) => {
		setTimeout(resolve, ms);
	});

// A version that is there and can't be used, not one that didn't come.
class Unusable extends Error {}

// The room's versions, one at a time. Undefined: it doesn't have it any more.
// Throws when it can't be told.
const versionReader = (
	{ transport }: MissedGamesEngine,
	onRead: () => void,
) => {
	// It lets go of the oldest first.
	let goneThrough = 0;
	let directFirst = false;

	// The first way that has it, or undefined once neither did.
	const fetchEitherWay = async (version: number) => {
		type Delta = Awaited<
			ReturnType<NonNullable<SyncTransport["fetchV2Delta"]>>
		>;
		const abort = new AbortController();
		const usual = () => transport.fetchV2Delta!(version);
		const direct = transport.fetchV2DeltaDirect
			? () => transport.fetchV2DeltaDirect!(version, abort.signal)
			: undefined;
		const wasDirectFirst = directFirst;
		const ways = direct
			? wasDirectFirst
				? [direct, usual]
				: [usual, direct]
			: [usual];
		const timers: ReturnType<typeof setTimeout>[] = [];
		try {
			return await new Promise<Delta>((resolve, reject) => {
				let left = ways.length;
				let problem: unknown;
				const asked = new Set<number>();
				const ask = (i: number) => {
					const way = ways[i];
					if (way === undefined || asked.has(i)) {
						return;
					}
					asked.add(i);
					const without = () => {
						left -= 1;
						if (left > 0) {
							ask(i + 1);
						} else if (problem === undefined) {
							resolve(undefined);
						} else {
							reject(problem);
						}
					};
					way().then(
						(found) => {
							if (!found) {
								without();
								return;
							}
							if (i > 0 && !abort.signal.aborted) {
								directFirst = !wasDirectFirst;
							}
							resolve(found);
						},
						(error) => {
							problem = error ?? new Error("No answer");
							without();
						},
					);
				};
				ask(0);
				timers.push(
					setTimeout(() => {
						ask(1);
					}, OTHER_WAY_MS),
					setTimeout(() => {
						reject(new Error(`Version ${version} didn't come`));
					}, READ_MS),
				);
			});
		} finally {
			for (const timer of timers) {
				clearTimeout(timer);
			}
			abort.abort();
		}
	};

	const fetchOne = async (version: number): Promise<Version | undefined> => {
		if (version <= goneThrough) {
			return undefined;
		}
		const delta = await fetchEitherWay(version);
		if (delta === undefined) {
			if ((await transport.isV2DeltaGone?.(version)) === false) {
				throw new Unusable(`Version ${version} couldn't be read`);
			}
			goneThrough = Math.max(goneThrough, version);
			onRead();
			return undefined;
		}
		const { authorId, action, at } = delta;
		let changes;
		try {
			({ changes } = deserializeChangeset(
				await decompressSerialized(delta.serialized),
			) as Changeset);
		} catch (error) {
			throw new Unusable(`Version ${version}: ${String(error)}`);
		}
		onRead();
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

// A game played, not one something was changed in later.
const isResult = (change: SyncChange) =>
	change.store === "games" &&
	change.type === "put" &&
	change.paths === undefined &&
	change.patch === undefined;

// The games a version takes off the schedule.
const takesOff = ({ changes }: Version) =>
	changes
		.filter(
			(change) =>
				isResult(change) ||
				(change.store === "schedule" && change.type === "delete"),
		)
		.map(({ id }) => Number(id));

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

// What looking for a game takes of a version: noted, so that none is read twice
// for it, however often the looking is broken off. Undefined: gone.
type Note =
	| {
			day: number | undefined;
			gids: number[];
			authorId: string;
			action: string;
	  }
	| undefined;
type NoteOf = (version: number, through?: number) => Promise<Note>;
const noteTaker = (read: ReadVersion): NoteOf => {
	const notes = new Map<number, Note>();
	let season: number | undefined;
	return async (version, through) => {
		if (season !== g.get("season")) {
			season = g.get("season");
			notes.clear();
		}
		if (!notes.has(version)) {
			const found = await read(version, through);
			notes.set(
				version,
				found && {
					day: dayOf(found, season),
					gids: takesOff(found),
					authorId: found.authorId,
					action: found.action,
				},
			);
		}
		return notes.get(version);
	};
};

// The first version that has one of the games missed of a day, among the ones
// through `through`. Days are played in order, so an earlier day is looked for
// first, in longer and longer steps back, and the versions after it are gone
// through. "gone": the room keeps versions for so long, and that day's are over.
const findVersionOf = async (
	{ gids, day }: { gids: ReadonlySet<number>; day: number },
	through: number,
	noteOf: NoteOf,
	// The room was gone through for them up to here before.
	after = 0,
): Promise<number | "gone" | undefined> => {
	if (after >= through) {
		return undefined;
	}
	let sawGone = false;
	// Whether the first games from version `from` on are of an earlier day.
	const isEarlier = async (from: number, to: number) => {
		for (let version = from; version < to; version++) {
			const note = await noteOf(version);
			if (!note) {
				sawGone = true;
				return true;
			}
			if (note.day !== undefined) {
				return note.day < day;
			}
		}
		return false;
	};

	const oldest = after + 1;
	let from = after;
	let to = through + 1;
	for (let step = 16; to > oldest; step *= 2) {
		const at = Math.max(oldest, to - step);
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
	for (let version = Math.max(oldest, from); version <= through; version++) {
		const note = await noteOf(version, through);
		if (!note) {
			continue;
		}
		if (note.gids.some((gid) => gids.has(gid))) {
			return version;
		}
		if (note.day !== undefined && note.day > day) {
			break;
		}
		sawEarlier ||= note.day !== undefined && note.day < day;
	}
	return sawGone && !sawEarlier ? "gone" : undefined;
};

// A change too big for one version goes up as a few in a row (payloadParts.ts),
// and what is missing here is all of it.
const MAX_PARTS = 4;
const partsAround = async (
	version: number,
	through: number,
	noteOf: NoteOf,
) => {
	const one = (await noteOf(version))!;
	const same = async (other: number) => {
		const note =
			other >= 1 && other <= through ? await noteOf(other) : undefined;
		return note?.authorId === one.authorId && note.action === one.action;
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

// What the version with the first of the missed games did, and all that was
// done to the same records since: read from the room bit by bit, and kept till
// it can be laid. (What a version says never changes, so it is as good later,
// whatever happened here meanwhile.)
type Walk = {
	gids: ReadonlySet<number>;
	first: number;
	last: number;
	records: Set<string>;
	// Every version's part in those records, for the ones that have any.
	versions: ({ version: number } & Version)[];
	next: number;
	// The games found played.
	found: Set<number>;
};

// Read on, to the version this device is on. False: the room doesn't have all
// of it any more.
const readOn = async (walk: Walk, through: number, read: ReadVersion) => {
	while (walk.next <= through) {
		const found = await read(walk.next, through);
		if (!found) {
			return false;
		}
		const played = takesOff(found).filter((gid) => walk.gids.has(gid));
		if (walk.next <= walk.last || played.length > 0) {
			for (const { store, id } of found.changes) {
				walk.records.add(recordKey(store, id));
			}
		}
		for (const gid of played) {
			walk.found.add(gid);
		}
		const changes = found.changes.filter(({ store, id }) =>
			walk.records.has(recordKey(store, id)),
		);
		if (changes.length > 0) {
			walk.versions.push({ ...found, version: walk.next, changes });
		}
		walk.next += 1;
	}
	return true;
};

// "on": one landed meanwhile, so there is more to read. "busy": something else
// was going on here.
const layAgain = async (
	engine: MissedGamesEngine,
	walk: Walk,
	current: () => boolean,
): Promise<"laid" | "on" | "busy"> => {
	const startedAt = Date.now();
	const through = walk.next - 1;
	const run = openAside(walk.first);
	for (const { version, authorId, action, at, changes } of walk.versions) {
		run.next = version;
		await stageVersion(run, {
			version,
			authorId,
			action,
			at,
			// (Laying a change fills it in.)
			changeset: { changes: structuredClone(changes) },
		});
		if (!current()) {
			return "busy";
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
			!(await engine.isWaitingOn(walk.records)) &&
			(await readAppliedVersion()) === through
		) {
			written = await commitAside(run);
		}
	});
	if (!written) {
		return (await readAppliedVersion()) > through ? "on" : "busy";
	}
	syncDebugLog("v2:missed-games-laid", {
		gids: [...walk.found],
		first: walk.first,
		through,
		records: walk.records.size,
		written: written.length,
		ms: Date.now() - startedAt,
	});
	await refreshAfterApply({
		...summarizeChangesetForRefresh({ changes: written }),
		refreshUI: true,
		sweepGames: false,
		redirect: false,
	});
	return "laid";
};

// How long a game has to look missed before the room is asked: a day can come in
// a few versions.
const SURE_MS = 10_000;
// After a version that didn't come.
const AGAIN_MS = 15_000;
// How often a version that is there and can't be used is tried.
const UNUSABLE_TIMES = 4;
// The longest a sim waits here while versions do come.
const MAX_SETTLE_MS = 60_000;
const LOOK_AGAIN_MS = 500;

// How far the room was gone through for a game it had no result of, by gid: this
// league's own copy, and never sent (DEVICE_LOCAL_GAME_ATTRIBUTES).
type Looked = Record<number, number>;
const readLooked = async (): Promise<Looked> => {
	const row = await (idb.league as any).get("gameAttributes", LOOKED_KEY);
	return row?.value ?? {};
};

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

	// When the room last gave something.
	let gotAt = 0;
	const read = versionReader(engine, () => {
		gotAt = Date.now();
	});
	let walk: Walk | undefined;
	const noteOf = noteTaker(read);
	let unusable = 0;

	// These are the league's to play, as far as the room goes: not looked for
	// again while the app is open, and from `through` on when it next is.
	const notPlayed = async (
		gids: Iterable<number>,
		through: number,
		missed: MissedGame[],
	) => {
		const known = await readLooked();
		const looked: Looked = {};
		for (const { gid } of missed) {
			if (known[gid] !== undefined) {
				looked[gid] = known[gid];
			}
		}
		for (const gid of gids) {
			unplayed.add(gid);
			looked[gid] = through;
		}
		if (canWrite()) {
			await (idb.league as any).put("gameAttributes", {
				key: LOOKED_KEY,
				value: looked,
			});
		}
	};

	const find = async () =>
		(await findMissedGames()).filter(({ gid }) => !unplayed.has(gid));

	const canWrite = () =>
		isCurrent() &&
		engine.transport.fetchV2Delta !== undefined &&
		checkApplyGuard() &&
		!changeTracker.midway() &&
		!lock.get("newPhase");
	const canLook = () => canWrite() && engine.isCaughtUp();

	// The league went past them days ago and their results can't be had. Not
	// played again from here, at least.
	const giveUp = async (gids: Iterable<number>) => {
		walk = undefined;
		unusable = 0;
		changeTracker.beginApply();
		try {
			await dropStrandedScheduleRows([...gids]);
		} finally {
			changeTracker.endApply();
		}
	};

	// The games to be got first: the ones of the earliest day.
	const firstDayOf = (missed: MissedGame[]) => {
		const { day } = missed[0]!;
		return {
			day,
			gids: new Set(
				missed.filter((game) => game.day === day).map(({ gid }) => gid),
			),
		};
	};

	const look = async (sure: boolean) => {
		const version = engine.getPersistedSeq();
		const missed = await find();
		if (missed.length === 0) {
			checkedAt = version;
			since.clear();
			walk = undefined;
			unusable = 0;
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

		if (!walk || !missed.some(({ gid }) => walk!.gids.has(gid))) {
			walk = undefined;
			const applied = await readAppliedVersion();
			const looked = await readLooked();
			// (A marker moved back since says nothing.)
			const lookedTo = (gid: number) =>
				looked[gid] !== undefined && looked[gid] <= applied ? looked[gid] : 0;
			const first = firstDayOf(missed);
			const after = Math.min(...[...first.gids].map(lookedTo));
			const wanted = {
				day: first.day,
				gids: new Set([...first.gids].filter((gid) => lookedTo(gid) === after)),
			};
			const found = await findVersionOf(wanted, applied, noteOf, after);
			if (!isCurrent()) {
				return;
			}
			syncDebugLog("v2:missed-game", {
				gids: [...wanted.gids],
				day: wanted.day,
				found,
				after,
				through: applied,
				missed: missed.length,
			});
			if (found === undefined) {
				await notPlayed(wanted.gids, applied, await findMissedGames());
				return;
			}
			if (found === "gone") {
				await giveUp(wanted.gids);
				return;
			}
			const parts = await partsAround(found, applied, noteOf);
			walk = {
				gids: new Set(missed.map(({ gid }) => gid)),
				...parts,
				records: new Set(),
				versions: [],
				next: parts.first,
				found: new Set(),
			};
		}

		while (isCurrent()) {
			if (!(await readOn(walk, await readAppliedVersion(), read))) {
				syncDebugLog("v2:missed-game-gone", { version: walk.next });
				await giveUp(firstDayOf(missed).gids);
				return;
			}
			const result = await layAgain(engine, walk, isCurrent);
			if (result === "on") {
				continue;
			}
			if (result === "busy") {
				notBefore = Date.now() + SURE_MS;
				return;
			}
			// Played, says the room, and on its schedule all the same: so they are
			// on everybody's.
			const { found, next } = walk;
			walk = undefined;
			unusable = 0;
			const left = (await find())
				.map(({ gid }) => gid)
				.filter((gid) => found.has(gid));
			if (left.length > 0) {
				syncDebugLog("v2:missed-games-stay", { gids: left });
				await notPlayed(left, next - 1, await findMissedGames());
			}
			return;
		}
	};

	const failed = async (error: unknown) => {
		notBefore = Date.now() + AGAIN_MS;
		syncDebugLog("v2:missed-games-failed", {
			error: String(error),
			next: walk?.next,
		});
		if (error instanceof Unusable) {
			unusable += 1;
			if (unusable >= UNUSABLE_TIMES && canWrite()) {
				const missed = await find();
				if (missed.length > 0) {
					await giveUp(firstDayOf(missed).gids);
				}
			}
		}
	};

	const start = (sure: boolean) => {
		looking ??= look(sure)
			.catch(failed)
			.catch(() => {})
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

		// Before a sim here, which would play them again. False: nothing came for
		// `ms`, or there is more than anybody waits for (it goes on being read).
		async settle(ms: number) {
			const startedAt = Date.now();
			while (canWrite() && (await find()).length > 0) {
				const now = Date.now();
				const left = Math.min(
					Math.max(startedAt, gotAt) + ms - now,
					startedAt + MAX_SETTLE_MS - now,
				);
				if (left <= 0) {
					return false;
				}
				const wait = Math.min(left, LOOK_AGAIN_MS);
				// (Behind again: a version is on its way in.)
				if (looking || (canLook() && now >= notBefore)) {
					await Promise.race([start(true), sleep(wait)]);
				} else {
					if (looking === undefined && canLook()) {
						notBefore = Math.min(notBefore, now + LOOK_AGAIN_MS);
					}
					await sleep(wait);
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
