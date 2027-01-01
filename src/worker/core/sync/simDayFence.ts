// The play.ts-facing side of the schedule-day sim fence (see
// simDayClaimPolicy.ts for the rule and FirebaseTransport.claimSimDay for the
// transaction). Outside a sync room - or on a transport without the fence -
// every claim is granted locally, so single-player behavior is untouched.
//
// THE LIFE OF A CLAIM. A sim claims its games (claimSimDayFence); says so when
// it begins to write what they came to (sliceBeingWritten) and when they are in
// the league (slicePlayed); and once the room has them the games are marked
// done for good (completeClaimedSimDayFence). A sim that ends any other way -
// an error, a stop, a roster that isn't legal - hands back what it claimed and
// wrote nothing of (releaseUnplayedSlices). A device that dies holding a claim
// is no longer heard of (runBeat.ts), and about a minute later its games are
// anybody's; the app opened again on that same device takes them back at once.

import { g } from "../../util/index.ts";
import { getSyncEngine } from "./engineHolder.ts";
import { syncDebugLog } from "./debugLog.ts";
import { isSingleGameSimLabel } from "./actionLabels.ts";
import type { SimDayAnswer, SimDayRequest } from "./simDayClaimPolicy.ts";
import { advanceLeaseMs } from "./advanceLease.ts";
import { syncRunId } from "./instanceOwner.ts";
import { runIsGone } from "./runAlive.ts";
import { keepRunBeat, startRunBeat, stopRunBeat } from "./runBeat.ts";
import { HOLDER_QUIET_MS } from "./advanceClaimPolicy.ts";
import type { ChangesetEntry, SyncTransport } from "./types.ts";
import { isCollegeGid } from "../../../common/college.ts";

// Generous relative to a day sim (seconds), but short enough that a crashed
// simmer doesn't wedge the room for long. Matches the draft-advance lease.
// Longer with the smart CPU, whose front offices can hold the worker for
// minutes within one day (advanceLease.ts).
const SIM_DAY_LEASE_MS = 90_000;
const simDayLeaseMs = () => advanceLeaseMs(SIM_DAY_LEASE_MS);

// Games of the day on their own - a league mate's own, the ones that have
// tipped - with no day's end in them: seconds, on any phone. It is renewed for
// as long as it is needed (renewSimDaySlices), and asked about again before a
// result that took longer goes up (revalidateQueuedSingleGame), so it need not
// be long to be safe.
const GAMES_LEASE_MS = 2 * 60_000;

// A claim is renewed once this much of its lease is gone, or of the time this
// device may go unheard of (each renewal is heard, as the page's beats are).
const renewAfter = (leaseMs: number) => Math.min(leaseMs, HOLDER_QUIET_MS) / 3;
// And a first upload this far into it is asked about before it goes.
const freshFor = (leaseMs: number) => Math.min(leaseMs, HOLDER_QUIET_MS) / 2;

// How long a claim just granted waits for its page to be told to beat (now and
// then that takes a new sign-in token).
const BEAT_START_MS = 2000;

// See claimSimDayFence: a hung claim must fail, not freeze the sim.
const CLAIM_TIMEOUT_MS = 10_000;
const withClaimTimeout = <T>(promise: Promise<T>): Promise<T> =>
	new Promise((resolve, reject) => {
		const id = setTimeout(
			() => reject(new Error(`Timed out after ${CLAIM_TIMEOUT_MS}ms`)),
			CLAIM_TIMEOUT_MS,
		);
		promise.then(
			(value) => {
				clearTimeout(id);
				resolve(value);
			},
			(error) => {
				clearTimeout(id);
				reject(error);
			},
		);
	});

let currentTransport: SyncTransport | undefined;

// What this session holds of the day. Single games can overlap: the gameSim
// lock is released before a game's upload finishes, so a quick second "Sim
// game" claims while the first is still publishing. Each sim (`owner`) closes
// exactly what it claimed itself, and only what it played.
type OwnSlice = {
	id: string;
	day: number;
	gids: number[];
	leaseMs: number;
	// By this device's clock.
	claimedAt: number;
	owner: object | undefined;
	// Games on their own, not a day.
	single: boolean;
	// claimed: nothing written yet. writing: some of it may be. played: all of
	// it is in the league here. queued: and it is waiting to go up, whatever
	// became of the sim (completeDeferredSimDayFence).
	state: "claimed" | "writing" | "played" | "queued";
	renewing?: Promise<unknown>;
};
let own: OwnSlice[] = [];

// A whole day played here is waiting to go up: nothing here holds it any more
// (completeClaimedSimDayFence), but the page beats for it to the end of its
// lease, or until it is up.
let dayWaiting = false;

// Nothing is held here any more: the page need not say this run is here.
const stopBeatIfDone = () => {
	if (own.length === 0 && !dayWaiting) {
		stopRunBeat();
	}
};

// Gids whose slices THIS session closed. Their results are this device's own:
// the room cannot hold a different copy, because nobody can claim a gid after
// it is completed.
const ownCompleted = new Map<number, number>();

// Why the most recent claim was refused, for the message the sim shows: what
// the policy said, or that the room didn't answer, or that the game's result
// is on this device already, still on its way up.
export type SimDayRejection = {
	reason:
		| Extract<SimDayAnswer, { granted: false }>["reason"]
		| "no-answer"
		| "waiting-here";
	until?: number;
};
let lastRejection: SimDayRejection | undefined;
export const lastSimDayRejection = () => lastRejection;

const resetState = () => {
	own = [];
	dayWaiting = false;
	ownCompleted.clear();
	lastRejection = undefined;
};

export const setupSimDayFence = (transport: SyncTransport) => {
	currentTransport = transport;
	resetState();
};

export const teardownSimDayFence = () => {
	currentTransport = undefined;
	// (A sim under way goes on while the connection is made again: its page
	// goes on saying so, to the end of its lease.)
	if (own.every(({ state }) => state === "queued")) {
		stopRunBeat();
	}
	resetState();
};

// Is everything this device has queued confirmed in the room? A single game's
// own drain can find nothing to send because an overlapping call's drain
// already swept its records into an entry that is still on its way up - so
// "my drain succeeded" is not "my result is in the room".
export const outboxIsEmpty = async (): Promise<boolean> => {
	const engine = getSyncEngine();
	if (!engine) {
		return true;
	}
	try {
		return (await engine.pendingUploadCount()) === 0;
	} catch {
		return false;
	}
};

const stageKey = () => `sim:${g.get("season")}`;

// On a league's server, which claims as it saves (claimForServer).
export type ServerFence = (ask: {
	stageKey: string;
	day: number;
	gids: number[];
	leaseMs: number;
}) => boolean;
let serverFence: ServerFence | undefined;
export const setServerFence = (fence: ServerFence | undefined) => {
	serverFence = fence;
};

// Whose claims, for the log: the device as the log's other lines name it.
const said = (holders: { holderId: string }[] | undefined) =>
	holders?.map(({ holderId }) => holderId.slice(0, 6));

const newClaimId = () =>
	`${syncRunId()}-${Math.random().toString(36).slice(2, 10)}`;

const request = (
	slice: Pick<OwnSlice, "id" | "day" | "gids" | "leaseMs">,
	more?: Pick<SimDayRequest, "goneRuns" | "hasResult" | "renewal">,
): SimDayRequest => ({
	id: slice.id,
	stageKey: stageKey(),
	day: slice.day,
	gids: slice.gids,
	leaseMs: slice.leaseMs,
	oldLeaseMs: simDayLeaseMs(),
	run: syncRunId(),
	...more,
});

const release = ({ id, day }: Pick<OwnSlice, "id" | "day">) => {
	syncDebugLog("simDayFence:released", { day, id });
	void currentTransport
		?.releaseSimDay?.({ stageKey: stageKey(), day, id, run: syncRunId() })
		.catch(() => undefined);
};

// The room's copy of a claim made anew, its lease with it.
const renew = (slice: OwnSlice, transport: SyncTransport): Promise<unknown> => {
	const now = Date.now();
	slice.renewing ??= transport.claimSimDay!(
		request(slice, {
			hasResult: slice.state === "queued" || undefined,
			renewal: true,
		}),
	)
		.then(
			(answer) => {
				if (answer.granted) {
					slice.claimedAt = now;
				}
			},
			() => undefined,
		)
		.finally(() => {
			slice.renewing = undefined;
		});
	return slice.renewing;
};

// Games somebody holds, refused to this device: if every one of them is held by
// an earlier run of the app on this very device that is gone, and left no
// result of them waiting to go up, they are this run's to take (runAlive.ts).
const goneOwnRuns = async (
	answer: Extract<SimDayAnswer, { granted: false }>,
	clientId: string,
): Promise<string[] | undefined> => {
	const runs = new Set<string>();
	for (const { holderId, holderRun } of answer.heldBy ?? []) {
		if (
			holderId !== clientId ||
			holderRun === undefined ||
			!(await runIsGone(holderRun))
		) {
			return undefined;
		}
		runs.add(holderRun);
	}
	return runs.size > 0 ? [...runs] : undefined;
};

// Claim the right to sim these games. Returns true when the sim may proceed:
// always outside a sync room, and for exactly one device per (season, day,
// games) inside one. A false return means another device already simmed (or is
// simming) some of these games - the caller must skip the day and catch up
// instead of simming, or its results would double-apply on the whole room.
//
// owner: the sim it is for. endsDay: a single game whose sim runs the day's end
// as well, front offices and all.
export const claimSimDayFence = async (
	day: number,
	gids: number[],
	{
		singleGame = false,
		endsDay = !singleGame,
		owner,
	}: { singleGame?: boolean; endsDay?: boolean; owner?: object } = {},
): Promise<boolean> => {
	if (serverFence) {
		return serverFence({
			stageKey: stageKey(),
			day,
			gids,
			leaseMs: simDayLeaseMs(),
		});
	}
	const engine = getSyncEngine();
	const transport = currentTransport;
	if (!engine || !transport?.claimSimDay) {
		return true;
	}

	lastRejection = undefined;
	const slice: OwnSlice = {
		id: newClaimId(),
		day,
		gids,
		leaseMs: endsDay ? simDayLeaseMs() : GAMES_LEASE_MS,
		claimedAt: Date.now(),
		owner,
		single: singleGame,
		state: "claimed",
	};
	// TIMED: the claim is a cloud transaction, and an unbounded hang here is a
	// sim that freezes silently mid-click. A timeout counts as "not granted" -
	// the safe direction. One that turns out to have landed is handed back: it
	// used to hold the game for its whole lease, for a sim that never ran.
	const ask = async (more?: Pick<SimDayRequest, "goneRuns">) => {
		slice.claimedAt = Date.now();
		const claim = transport.claimSimDay!(request(slice, more));
		try {
			return await withClaimTimeout(claim);
		} catch (error) {
			syncDebugLog("simDayFence:claim-failed", { day, error: String(error) });
			void claim.then(
				async (answer) => {
					if (!answer.granted || currentTransport !== transport) {
						return;
					}
					// (Asked for again since, it took the game from this run's newer
					// claim, which has it back first. One on a later day, too.)
					await Promise.all(
						own
							.filter(
								(other) =>
									other.day > day ||
									other.gids.some((gid) => gids.includes(gid)),
							)
							.map((other) => renew(other, transport)),
					);
					release(slice);
				},
				() => undefined,
			);
			return undefined;
		}
	};

	let answer = await ask();
	if (answer && !answer.granted && answer.reason === "lease-held") {
		const goneRuns = await goneOwnRuns(answer, transport.clientId);
		if (goneRuns) {
			if (await engine.hasGameWaiting(gids)) {
				syncDebugLog("simDayFence:waiting-here", { day, gids });
				lastRejection = { reason: "waiting-here" };
				void engine.drainOutbox().catch(() => undefined);
				return false;
			}
			syncDebugLog("simDayFence:gone-run-claim", { day, gids, goneRuns });
			answer = await ask({ goneRuns });
		}
	}

	if (!answer) {
		lastRejection = { reason: "no-answer" };
		return false;
	}
	if (!answer.granted) {
		const { reason, until, heldBy } = answer;
		lastRejection = { reason, until };
		syncDebugLog("simDayFence:rejected", {
			day,
			gids,
			reason,
			until,
			heldBy: said(heldBy),
		});
		// The natural cause of a rejection is that this device is behind the
		// room's real history; pull it in rather than leaving stale state up.
		void engine.catchUp().catch(() => undefined);
		return false;
	}

	own = own.flatMap((other) => {
		// The day before of a multi-day sim is superseded by this one: it needs
		// no completing, the last day's makes it history.
		if (!singleGame && !other.single && other.day !== day) {
			return [];
		}
		const left = other.gids.filter((gid) => !gids.includes(gid));
		return left.length > 0 ? [{ ...other, gids: left }] : [];
	});
	own.push(slice);
	for (const gid of gids) {
		ownCompleted.delete(gid);
	}
	if (answer.quiet) {
		syncDebugLog("simDayFence:took-over", {
			day,
			gids,
			from: said(answer.quiet),
		});
	}
	// (The sim may hold the worker from its first step to its last.)
	await Promise.race([
		startRunBeat(transport, slice.leaseMs),
		new Promise((resolve) => {
			setTimeout(resolve, BEAT_START_MS);
		}),
	]);
	return true;
};

const slicesFor = (owner: object | undefined) =>
	own.filter((slice) => slice.owner === owner && slice.state !== "queued");

// What this sim claimed is being written into the league: from here on it can't
// be handed back, only finished, or left to its lease.
export const sliceBeingWritten = (owner?: object) => {
	for (const slice of slicesFor(owner)) {
		if (slice.state === "claimed") {
			slice.state = "writing";
		}
	}
};

// ...and is in it, all of it.
export const slicePlayed = (owner?: object) => {
	for (const slice of slicesFor(owner)) {
		slice.state = "played";
	}
};

// This sim is over. Whatever it claimed and hasn't written anything of is
// anybody's again at once; whatever it left half done is left to its lease.
export const releaseUnplayedSlices = (owner: object) => {
	const over = slicesFor(owner);
	own = own.filter((slice) => !over.includes(slice));
	for (const slice of over) {
		if (slice.state === "claimed") {
			// (After a renewal still on its way, which would put it back.)
			void Promise.resolve(slice.renewing).then(() => release(slice));
		}
	}
	stopBeatIfDone();
};

// While a claim is still needed - its sim running, or its result waiting to go
// up - it doesn't run out, and this device is heard of. Called every half minute
// (connect.ts).
export const renewSimDaySlices = () => {
	const transport = currentTransport;
	if (!transport?.claimSimDay) {
		return;
	}
	const now = Date.now();
	for (const slice of own) {
		if (now - slice.claimedAt >= renewAfter(slice.leaseMs)) {
			void renew(slice, transport);
		}
	}
	if (own.length > 0) {
		keepRunBeat(transport, Math.max(...own.map(({ leaseMs }) => leaseMs)));
	}
};

const complete = (slices: OwnSlice[], how: string) => {
	own = own.filter((slice) => !slices.includes(slice));
	const byDay = new Map<number, number[]>();
	for (const { day, gids } of slices) {
		byDay.set(day, [...(byDay.get(day) ?? []), ...gids]);
		for (const gid of gids) {
			ownCompleted.set(gid, day);
		}
	}
	for (const [day, gids] of byDay) {
		syncDebugLog("simDayFence:completed", { day, gids, how });
		void currentTransport
			?.completeSimDay?.({
				stageKey: stageKey(),
				day,
				gids,
				oldLeaseMs: simDayLeaseMs(),
				run: syncRunId(),
			})
			.catch(() => undefined);
	}
	stopBeatIfDone();
};

// Close what this sim claimed and played: nobody may ever sim those games
// again. Never what it claimed and didn't play, nor what it was refused.
//
// `synced` means the results are confirmed in the room: complete now. Not
// synced means they are durably queued but not yet confirmed. A whole day in
// that state is left to its lease on purpose - completing it could wedge the
// room on a crash (day fenced forever, results never published), and a day
// advance can still be discarded by the engine if it lost a race.
//
// A single game is different: its result cannot be discarded by the sync engine
// (it rebases like an edit - see isTimelineAdvanceLabel), so a queued one WILL
// publish, the only question being when: a phone that was put away a beat after
// "Sim my game" holds it until the app comes back. Left to its lease, the
// room's next scheduled sim treated the game as a crashed slice and played it
// again, and the phone's result then landed on top of that. So its completion
// is held here and fired by the drain that finally confirms the upload
// (completeDeferredSimDayFence, from onUploadComplete). Best-effort
// throughout: a failure just leaves the lease to expire.
export const completeClaimedSimDayFence = ({
	synced,
	owner,
}: {
	synced: boolean;
	owner?: object;
}) => {
	const played = slicesFor(owner).filter(({ state }) => state === "played");
	if (played.length === 0) {
		return;
	}
	if (synced) {
		complete(played, "synced");
		return;
	}
	for (const slice of played) {
		if (slice.single) {
			slice.state = "queued";
			syncDebugLog("simDayFence:completion-deferred", {
				day: slice.day,
				gids: slice.gids,
			});
		} else {
			dayWaiting = true;
		}
	}
	own = own.filter((slice) => slice.single || !played.includes(slice));
};

// A full drain just confirmed everything that was queued - the deferred single
// games included. Idempotent; a completion for a day the fence has moved past
// is a no-op server-side.
export const completeDeferredSimDayFence = () => {
	dayWaiting = false;
	const queued = own.filter(({ state }) => state === "queued");
	if (queued.length > 0) {
		complete(queued, "deferred-upload-landed");
	} else {
		stopBeatIfDone();
	}
};

// The games a queued single-game entry carries, read off the changeset itself
// so it needs no bookkeeping that a restart would lose: the game row a sim
// writes carries its gid and day.
export const fencedGamesIn = (
	entry: Pick<ChangesetEntry, "action" | "changeset">,
): { day: number; gids: number[] } | undefined => {
	if (!isSingleGameSimLabel(entry.action)) {
		return undefined;
	}
	const gids: number[] = [];
	let day: number | undefined;
	for (const change of entry.changeset.changes) {
		if (change.store !== "games" || change.type !== "put") {
			continue;
		}
		const value = change.value as {
			gid?: unknown;
			day?: unknown;
			fenceDay?: unknown;
		};
		if (typeof value?.gid !== "number") {
			continue;
		}
		// (College games are on their own calendar: the pro day their slice
		// was claimed on is kept beside it. One played without a claim of its
		// own isn't a slice.)
		const fenceDay = isCollegeGid(value.gid) ? value.fenceDay : value.day;
		if (typeof fenceDay === "number") {
			gids.push(value.gid);
			day ??= fenceDay;
		}
	}
	if (day === undefined || gids.length === 0) {
		return undefined;
	}
	return { day, gids };
};

// What a sim here played was taken back: the room had the game, or the day, from
// somebody else first (v2/moves.ts). None of it is done, and any of it the room
// doesn't have is anybody's to play.
export const giveBackSimDaySlices = ({
	gids,
	advance,
}: {
	gids: number[];
	advance: boolean;
}) => {
	const over = own.filter(
		(slice) =>
			(advance && !slice.single) ||
			slice.gids.some((gid) => gids.includes(gid)),
	);
	own = own.filter((slice) => !over.includes(slice));
	for (const slice of over) {
		void Promise.resolve(slice.renewing).then(() => release(slice));
	}
	stopBeatIfDone();
};

export type QueuedResultVerdict = "publish" | "wait";

// IS A RESULT WAITING IN THE OUTBOX STILL THE ROOM'S TO RECEIVE?
//
// Asked by the sync engine before it publishes an entry. A device sims its own
// game, is put away before the upload lands, and while it is away the lease on
// its fence slice lapses and the room's scheduled sim plays the game as crash
// recovery. When the device comes back, its result is a second sim of a game
// the room already has, or is about to have. So the fence is asked again, for a
// claim that holds while the upload goes up:
//
//   - granted:              our slice is still ours (or recoverable) - publish.
//   - lease held elsewhere: someone is mid-sim on these games - wait.
//   - completed elsewhere, or the day is history - the version that has the
//                           game takes ours back as it lands (v2/moves.ts), and
//                           no version is published over one that hasn't. If
//                           there is no such version, nobody ever played it, and
//                           ours is the result the league has been without.
//
// Not asked of a claim made moments ago, which is nearly every one: that can't
// have been taken over. But a phone put away between its claim and its result,
// for longer than the lease, had its game played by somebody else meanwhile,
// and its own went up on top of that unasked.
//
// EVERYTHING ELSE IS ASKED - including an entry this session never claimed.
// That used to be waved through, on the word of module state that an app
// restart erased, and the queued result published blind on the next launch.
// That is exactly the phone put away mid-season and opened again in the
// playoffs: its stale regular-season game landed on top of a room that had long
// since played that day.
export const revalidateQueuedSingleGame = async (
	entry: Pick<ChangesetEntry, "action" | "changeset">,
): Promise<QueuedResultVerdict> => {
	const transport = currentTransport;
	if (!transport?.claimSimDay) {
		return "publish";
	}
	const games = fencedGamesIn(entry);
	if (!games) {
		return "publish";
	}
	const { day, gids } = games;
	const now = Date.now();
	const mine = own.filter(
		(slice) =>
			slice.day === day && slice.gids.some((gid) => gids.includes(gid)),
	);
	if (
		gids.every(
			(gid) =>
				ownCompleted.get(gid) === day ||
				mine.some(
					(slice) =>
						slice.gids.includes(gid) &&
						now - slice.claimedAt < freshFor(slice.leaseMs),
				),
		)
	) {
		return "publish";
	}

	const slice: OwnSlice = {
		id: newClaimId(),
		day,
		gids,
		leaseMs: Math.max(GAMES_LEASE_MS, ...mine.map(({ leaseMs }) => leaseMs)),
		claimedAt: now,
		owner: undefined,
		single: true,
		state: "queued",
	};
	let answer: SimDayAnswer;
	try {
		answer = await withClaimTimeout(
			transport.claimSimDay(request(slice, { hasResult: true })),
		);
	} catch (error) {
		syncDebugLog("simDayFence:revalidate-failed", { error: String(error) });
		// Cannot tell; the entry stays queued for the next kick.
		return "wait";
	}
	syncDebugLog("simDayFence:revalidate", { day, gids, ...answer });
	if (answer.granted) {
		// (A sim of this session's still holding it goes on holding it.)
		for (const other of mine) {
			other.claimedAt = now;
		}
		const left = gids.filter(
			(gid) => !mine.some((other) => other.gids.includes(gid)),
		);
		if (left.length > 0) {
			own.push({ ...slice, gids: left });
			keepRunBeat(transport, slice.leaseMs);
		}
		return "publish";
	}
	if (answer.reason === "lease-held") {
		return "wait";
	}
	// day-already-run or games-already-simmed.
	own = own.filter((other) => !mine.includes(other));
	stopBeatIfDone();
	return "publish";
};
