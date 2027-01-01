import {
	getFirestore,
	collection,
	doc,
	setDoc,
	getDoc,
	disableNetwork,
	enableNetwork,
	deleteDoc,
	deleteField,
	limit,
	onSnapshot,
	query,
	orderBy,
	startAfter,
	terminate,
	where,
	Timestamp,
	serverTimestamp,
	type CollectionReference,
	type DocumentReference,
	type DocumentSnapshot,
	type Firestore,
	type QueryDocumentSnapshot,
} from "firebase/firestore";
import {
	getDocFromServer,
	getCountFromServer,
	getDocsFromServer,
	runTransaction,
	clientReplaced,
} from "./untilReplaced.ts";
import { getFirebaseApp } from "./firebaseApp.ts";
import { ttlAtMsFor } from "../../../common/syncRetention.ts";
import { range } from "../../../common/utils.ts";
import { getAuth } from "firebase/auth";
import {
	fetchDeltaOverRest,
	fetchDocOverRest,
	readDocOverRest,
} from "./v2/restDelta.ts";
import { v2DeltaDocId } from "./v2/protocol.ts";
import {
	claimAdvance,
	settleAdvanceClaim,
	type AdvanceClaimDoc,
} from "./advanceClaimPolicy.ts";
import { roomNow } from "../../../common/roomClock.ts";
import { LIVE_HOLD_LEASE_MS, LIVE_HOLD_MOST_MS } from "./liveHoldLease.ts";
import { claimBeatWatch } from "./claimBeat.ts";
import type { ClaimBeatTarget } from "../../../common/stepBeat.ts";
import type { RunBeatTarget } from "../../../common/runBeat.ts";
import {
	claimSimDaySlice,
	completeSimDayGames,
	releaseSimDaySlice,
	runsHeardOf,
	type SimDayAnswer,
	type SimDayClaimDoc,
	type SimDayRequest,
} from "./simDayClaimPolicy.ts";
import { askCloud } from "./askCloud.ts";
import { dropDoc, makeDoc, putDoc, sayAgain } from "./roomWrites.ts";
import { withRescue } from "./connectRescue.ts";
import { syncDebugLog } from "./debugLog.ts";

// Page size / cap for the whole-log read. 200 keeps each request small enough
// to finish on a phone even when the page is full of bulk-sim chunks; the cap
// is a runaway guard, not a real limit (200k entries is far past any league).
const FULL_LOG_PAGE_SIZE = 200;

// Where a league glance doc stands: its format (1 before formats were
// stamped) and its place in the league.
const glanceStanding = (snap: DocumentSnapshot) => {
	if (!snap.exists()) {
		return undefined;
	}
	const { v, pos } = snap.data();
	return {
		v: typeof v === "number" ? v : 1,
		pos: typeof pos === "number" ? pos : 0,
	};
};
import { deserializeChangeset, serializeChangeset } from "./serialize.ts";
import type {
	LiveScore,
	LiveSync3D,
	SyncedAutoPlay,
} from "../../../common/types.ts";
import type { LateNotice } from "./lateNotices.ts";
import type { SyncNotification } from "./notifications.ts";
import type { LiveGameChatMessage } from "../../../common/liveGameChat.ts";
import {
	serverIn,
	type OrderAnswer,
	type SentOrder,
	type ServerOrder,
} from "../../../common/leagueServer.ts";
import { callServer, onAnswer, putOrder, readAnswer } from "./orderDocs.ts";
import { parseLeaguePosition, type LeaguePosition } from "./leaguePosition.ts";
import type {
	Authority,
	BusyStep,
	ChangesetEntry,
	V2StateDoc,
	DraftReadyEntry,
	FaBoardEntry,
	LiveWatchEntry,
	OwnBoards,
	TriviaScoreEntry,
	LiveBroadcastMeta,
	LiveBroadcastUpdate,
	LotteryRevealMeta,
	LotteryRevealUpdate,
	SyncMember,
	SyncSubscriber,
	SyncTransport,
} from "./types.ts";
import { validLiveGameRef } from "./liveGameRef.ts";

// A room has exactly one "sim authority" doc recording who may advance the league.
const AUTHORITY_DOC_ID = "authority";

// The live-sim broadcast cursor/meta doc, and the prefix for its payload chunks
// (control/liveBroadcastData0, ...1, ...). All under control/, so the generic
// control-doc security rule (write requires holderId == auth.uid) already covers
// them - no rules change needed.
const LIVE_BROADCAST_DOC_ID = "liveBroadcast";
const LIVE_BROADCAST_DATA_PREFIX = "liveBroadcastData";

// Several live games at once: each its own meta doc, found by its `kind`, with
// its own payload chunks - so nobody playing their game live waits on a slot.
const LIVE_GAME_KIND = "liveGame";
const liveGameDocId = (gid: number) => `liveGame_${gid}`;
const liveGameDataDocId = (gid: number, i: number) =>
	`liveGameData_${gid}_${i}`;

// The games live by the league's clock: each one's payload chunks, and one
// small doc with which there are, how many chunks each and till when.
const CLOCK_GAMES_DOC_ID = "clockGames";
const clockGameDataDocId = (gid: number, i: number) =>
	`clockGameData_${gid}_${i}`;

// Phone messages waiting for a game to be over, by id (see lateNotices.ts).
const LATE_NOTICES_DOC_ID = "lateNotices";

const parseClockGames = (data: Record<string, unknown> | undefined) => {
	const out: { gid: number; chunkCount: number; until: number }[] = [];
	const games = data?.games;
	if (games && typeof games === "object") {
		for (const [key, value] of Object.entries(games)) {
			const gid = Number(key);
			const { n, until } = (value ?? {}) as Record<string, unknown>;
			if (
				typeof n === "number" &&
				typeof until === "number" &&
				validLiveGameRef(gid, n)
			) {
				out.push({ gid, chunkCount: n, until });
			}
		}
	}
	return out;
};

// Draft ready-up docs, also under control/ so the same holderId rule covers
// them. draftReady holds everyone's ready entries (each device merges only its
// own, keyed by uid - Firestore merge writes are per-field, so concurrent
// merges by different devices never clobber each other); draftAdvance is the
// atomic claim for who sims the next pick.
const DRAFT_READY_DOC_ID = "draftReady";
const FA_BOARD_DOC_ID = "faBoard";
// Live game chat, one doc per room, message-keyed (see publishLiveChatMessage).
const LIVE_CHAT_DOC_ID = "liveChat";
// Who is watching which live game, keyed by device (see liveWatchers.ts).
const LIVE_WATCHERS_DOC_ID = "liveWatchers";
const TRIVIA_SCORES_DOC_ID = "triviaScores";
const DRAFT_ADVANCE_DOC_ID = "draftAdvance";

const parseBusyStep = (value: unknown): BusyStep | undefined => {
	const v = value as Partial<BusyStep> | null | undefined;
	return v &&
		typeof v.draftKey === "string" &&
		typeof v.pick === "number" &&
		typeof v.run === "string"
		? { draftKey: v.draftKey, pick: v.pick, run: v.run }
		: undefined;
};

// The per-season fence over schedule-day sims: which day (and which of its
// games) has been claimed, ever. See simDayClaimPolicy.ts for why day sims
// need a server-side fence in addition to the advisory authority doc.
const SIM_DAY_DOC_ID = "simDay";
// When each run of the app that holds some of the day was last heard of
// (common/runBeat.ts): { beats: { [run]: { at } } }.
const RUN_BEATS_DOC_ID = "runBeats";

// The live lottery-reveal cursor doc: whoever runs the lottery heartbeats how
// many picks they've revealed, and every other device replays the reveal in
// lockstep. The RESULT travels through the normal change log; this doc only
// carries the reveal position.
const LOTTERY_REVEAL_DOC_ID = "lotteryReveal";

// Keep each payload chunk well under Firestore's 1 MB/doc limit.
const LIVE_BROADCAST_CHUNK_BYTES = 700_000;

// Everyone's ready entries off the draft ready doc, if it has any.
const parseFaBoards = (
	data: Record<string, unknown> | undefined,
): Record<string, FaBoardEntry | null> | undefined =>
	data && typeof data.boards === "object" && data.boards !== null
		? (data.boards as Record<string, FaBoardEntry | null>)
		: undefined;

const parseDraftReady = (
	data: Record<string, unknown> | undefined,
): Record<string, DraftReadyEntry | null> | undefined =>
	data && typeof data.ready === "object" && data.ready !== null
		? (data.ready as Record<string, DraftReadyEntry | null>)
		: undefined;

// The live score on a broadcast doc (see LiveScore), whole or not at all.
const parseLiveScore = (value: unknown): LiveScore | undefined => {
	if (!value || typeof value !== "object") {
		return undefined;
	}
	const v = value as Record<string, unknown>;
	const pts = v.pts;
	if (
		!Array.isArray(pts) ||
		pts.length !== 2 ||
		!pts.every((x) => typeof x === "number" && Number.isFinite(x)) ||
		typeof v.q !== "string" ||
		typeof v.clock !== "string"
	) {
		return undefined;
	}
	return {
		pts: [pts[0], pts[1]],
		q: v.q.slice(0, 8),
		clock: v.clock.slice(0, 8),
	};
};

const parseTids = (value: unknown): [number, number] | undefined =>
	Array.isArray(value) &&
	value.length === 2 &&
	value.every((x) => typeof x === "number")
		? [value[0]!, value[1]!]
		: undefined;

// One broadcast doc, read: undefined unless it is a live game going on.
// (Never a doc holding only heartbeat fields - a heartbeat that landed on a
// game's doc after it was cleared: no start, no payload, nobody's game.)
const parseLiveBroadcastMeta = (
	data: Record<string, any> | undefined,
	legacy: boolean,
): LiveBroadcastMeta | undefined => {
	if (
		!data ||
		!data.active ||
		typeof data.holderId !== "string" ||
		typeof data.gid !== "number" ||
		!(typeof data.startedAt === "number" && data.startedAt > 0) ||
		!validLiveGameRef(data.gid, data.chunkCount)
	) {
		return undefined;
	}
	return {
		holderId: data.holderId,
		active: true,
		gid: data.gid,
		byName: typeof data.byName === "string" ? data.byName : "Someone",
		label: typeof data.label === "string" ? data.label : undefined,
		cursor: typeof data.cursor === "number" ? data.cursor : 0,
		paused: !!data.paused,
		speed: typeof data.speed === "number" ? data.speed : 7,
		gameOver: !!data.gameOver,
		startedAt: data.startedAt,
		chunkCount: data.chunkCount,
		expiresAt: typeof data.expiresAt === "number" ? data.expiresAt : 0,
		view: typeof data.view === "string" ? data.view : undefined,
		sync: parseLiveSync3D(data.sync),
		score: parseLiveScore(data.score),
		tids: parseTids(data.tids),
		day: typeof data.day === "number" ? data.day : undefined,
		playoffs: typeof data.playoffs === "boolean" ? data.playoffs : undefined,
		...(legacy ? { legacy: true } : {}),
		recvAt: Date.now(),
	};
};

// Where the simmer's 3D court is (see LiveSync3D), if the doc says - whole,
// or not at all.
const parseLiveSync3D = (value: unknown): LiveSync3D | undefined => {
	if (!value || typeof value !== "object") {
		return undefined;
	}
	const v = value as Record<string, unknown>;
	const num = (key: string) =>
		typeof v[key] === "number" && Number.isFinite(v[key])
			? (v[key] as number)
			: undefined;
	const of = num("of");
	const t = num("t");
	const w = num("w");
	const rp = num("rp");
	const at = num("at");
	const rate = num("rate");
	const mine = num("mine");
	if (
		of === undefined ||
		t === undefined ||
		w === undefined ||
		rp === undefined ||
		at === undefined ||
		rate === undefined ||
		mine === undefined ||
		typeof v.keys !== "string"
	) {
		return undefined;
	}
	return {
		of,
		t,
		w,
		rp,
		at,
		rate,
		keys: v.keys,
		mine,
		...(typeof v.fp === "string" ? { fp: v.fp } : {}),
	};
};
const ROOM_SNAPSHOT_DOC_ID = "roomSnapshot";

// ---- Sync v2 (version chain) doc ids ----------------------------------------
// All under the existing `control` collection so the current security rules
// (holderId must be the writer's own uid) cover them without any rules change.
const V2_STATE_DOC_ID = "v2state";
// Generation-unique when a generation is given (every new publish), so two
// publishes can never interleave chunk writes into the same documents - the
// corruption that once made a room's checkpoint unreadable for every joiner.
// The un-suffixed form remains readable for checkpoints from older builds.
const v2CheckpointDocId = (
	version: number,
	index: number,
	generation?: string,
) =>
	generation
		? `v2checkpoint_${version}_${generation}_${index}`
		: `v2checkpoint_${version}_${index}`;

// If we've had confirmed contact with Firestore within this window, treat the
// connection as live without a round-trip; otherwise verifyConnection() probes.
// Sized to comfortably cover the head probe, which asks the cloud every 30s in
// a quiet room (v2/engine.ts HEAD_ASK_MS), so a healthy connection answers
// non-forced checks instantly - otherwise every interactive worker call in an
// idle room would pay a blocking probe.
const CONNECTION_FRESH_MS = 40_000;
// A publish attempt that the server hasn't acked within this long counts as
// failed. Critical: while offline, Firestore's setDoc does NOT reject - it
// buffers the write and resolves only on server ack - so an untimed publish
// hangs forever and its retry loop never even gets to retry. If the buffered
// write does land later, the retry overwrites the same doc id, so no duplicate.
const PUBLISH_ACK_TIMEOUT_MS = 12_000;
// A liveness probe that doesn't answer within this long counts as "not connected"
// (a silently-dropped listener won't error, it just never responds).
const CONNECTION_PROBE_TIMEOUT_MS = 6000;
// A live game's plays, waited for on screen (see readForWatching).
const WATCH_READ_TIMEOUT_MS = 2500;
// A free agency day waits on it (faBoard.ts).
const FA_BOARD_ANSWER_TIMEOUT_MS = 10_000;
// disableNetwork is queued behind whatever is wedging the client, so it gets a
// deadline of its own rather than being allowed to hold up re-enabling.
const NETWORK_DISABLE_TIMEOUT_MS = 3000;
// And enableNetwork waits in the very same line (see cycleNetwork), so it gets
// one too.
const NETWORK_ENABLE_TIMEOUT_MS = 3000;
// How long to stay offline mid-cycle before switching back on.
const NETWORK_CYCLE_GAP_MS = 750;

const withTimeout = <T>(promise: Promise<T>, ms: number): Promise<T> =>
	new Promise((resolve, reject) => {
		const id = setTimeout(() => reject(new Error("timeout")), ms);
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

// Firestore-backed transport. Each shared league is a room keyed by its code;
// changes live in `leagues/{code}/changes`, ordered by server timestamp. The
// changeset is stored as a serialized string (see serialize.ts) to preserve
// Infinity/NaN and avoid Firestore's nested-array restrictions.
export class FirebaseTransport implements SyncTransport {
	readonly clientId: string;

	private db: Firestore;

	private code: string;

	private changesRef: CollectionReference;

	// Server-timestamp watermark: we only fetch changes newer than this, so a
	// reconnecting device catches up on exactly what it missed.
	private sinceTs: number;

	// When we last confirmed a live round-trip to Firestore (any successful read,
	// write, or real-time delivery). Powers verifyConnection().
	private lastContactAt = Date.now();

	// Every live listener, recorded as the FUNCTION that creates it rather than
	// the listener itself, so hardRestart() can put them all back on a brand-new
	// client. Without this a restart would silently kill auto-play, chat,
	// presence, draft-ready and the rest - everything that subscribes once at
	// connect time and never looks again.
	private liveSubs = new Set<{ start: () => () => void; unsub: () => void }>();

	constructor(
		code: string,
		clientId: string,
		options: { sinceTs?: number } = {},
	) {
		this.clientId = clientId;
		this.sinceTs = options.sinceTs ?? 0;
		this.code = code;
		this.db = getFirestore(getFirebaseApp());
		this.changesRef = collection(this.db, "leagues", code, "changes");
	}

	private markContact() {
		this.lastContactAt = Date.now();
	}

	// When we last confirmed live contact (ms epoch). Powers the header status dot.
	getLastContactAt(): number {
		return this.lastContactAt;
	}

	// How long since then (the engine's contactAge, and the "Copy sync logs"
	// snapshot's contactAgeMs, which read "—" while this was missing).
	contactAge(): number {
		return Date.now() - this.lastContactAt;
	}

	// Is the cloud connection ACTUALLY live right now? Cheap when we've had recent
	// confirmed contact; otherwise does a real, timed round-trip. This is what lets
	// the sim/advance guard refuse to advance when the app only *looks* connected
	// (a silently-dropped listener, an expired token, a resumed-from-suspend tab) -
	// which would otherwise advance locally and never reach the shared log.
	//
	// `force` skips the recent-contact shortcut and ALWAYS does the real round-trip.
	// The sim/advance guard passes force, because "we heard from the server 5s ago"
	// is not proof the connection is live NOW - a socket can die silently between a
	// snapshot and the sim, and a sim that then fails to upload strands every other
	// device. For a high-stakes, room-forking advance, the round-trip is worth it.
	async verifyConnection(force = false): Promise<boolean> {
		if (!force && Date.now() - this.lastContactAt < CONNECTION_FRESH_MS) {
			return true;
		}
		try {
			// A plain getDoc can be answered from Firestore's offline cache and
			// falsely report "connected". We want a real server round-trip.
			await withTimeout(
				askCloud(this.db, doc(this.db, "leagues", this.code)),
				CONNECTION_PROBE_TIMEOUT_MS,
			);
			this.markContact();
			return true;
		} catch {
			return false;
		}
	}

	// Publish the simmer's auto-play schedule so every device can show the same
	// schedule + countdown. We ride it on the authority ("who's simming") doc,
	// which every device already reads reliably - only the simmer can auto-play,
	// and it already holds this doc, so the merge write passes the same rule that
	// governs sim authority (holderId stays == our uid). This avoids depending on a
	// separate read rule for the registry doc.
	async publishAutoPlay(state: SyncedAutoPlay) {
		// Firestore rejects ANY write containing `undefined`, and the "off"/paused
		// snapshots carry nextRunAt: undefined - so they silently failed and
		// followers kept a stale countdown forever. Store null instead.
		//
		// The same trap, one level deeper, for the structured rules: ScheduleRule
		// has optional keys (`label`, `season`), and one carried as
		// undefined would take the whole write down with it - silently, leaving
		// every follower on a stale schedule. Drop such keys rather than send them.
		await putDoc(
			doc(this.db, "leagues", this.code, "control", AUTHORITY_DOC_ID),
			{
				autoPlay: {
					enabled: state.enabled,
					nextRunAt: state.nextRunAt ?? null,
					rules: state.rules,
					scheduleRules: (state.scheduleRules ?? []).map(
						(rule) =>
							Object.fromEntries(
								Object.entries(rule).filter(([, v]) => v !== undefined),
							) as typeof rule,
					),
					// (null, not left out: a merge write would keep the last one.)
					stopAfter: state.stopAfter
						? { season: state.stopAfter.season, day: state.stopAfter.day }
						: null,
					stopAfterSims: state.stopAfterSims ?? null,
					stopAt: state.stopAt ?? null,
					clock: state.clock
						? {
								opensAt: state.clock.opensAt,
								closesAt: state.clock.closesAt,
								fromEt: state.clock.fromEt,
								toEt: state.clock.toEt ?? null,
							}
						: null,
					waitsFor: state.waitsFor ?? null,
				},
			},
			{ merge: true },
		);
	}

	// Watch the room's auto-play schedule (carried on the authority doc). Fires
	// with the current value, then on every change. Undefined when nobody is
	// auto-playing. An error handler surfaces permission problems instead of
	// silently delivering nothing.
	subscribeAutoPlay(onChange: (state: SyncedAutoPlay | undefined) => void) {
		return this.tracked(() =>
			onSnapshot(
				doc(this.db, "leagues", this.code, "control", AUTHORITY_DOC_ID),
				(snapshot) => {
					const data = snapshot.data();
					const raw = data?.autoPlay as any;
					// nextRunAt is stored as null when paused/off (Firestore can't store
					// undefined); normalize back for the UI.
					onChange(
						raw
							? {
									enabled: !!raw.enabled,
									nextRunAt: raw.nextRunAt ?? undefined,
									rules: Array.isArray(raw.rules) ? raw.rules : [],
									// Absent when the simmer is on an older build, so a
									// reader must fall back to the summary lines above.
									scheduleRules: Array.isArray(raw.scheduleRules)
										? raw.scheduleRules
										: undefined,
									...(typeof raw.stopAfter?.season === "number" &&
									typeof raw.stopAfter?.day === "number"
										? {
												stopAfter: {
													season: raw.stopAfter.season,
													day: raw.stopAfter.day,
												},
											}
										: {}),
									...(typeof raw.stopAfterSims === "number"
										? { stopAfterSims: raw.stopAfterSims }
										: {}),
									...(typeof raw.stopAt === "number"
										? { stopAt: raw.stopAt }
										: {}),
									...(typeof raw.clock?.opensAt === "number" &&
									typeof raw.clock?.closesAt === "number" &&
									typeof raw.clock?.fromEt === "number"
										? {
												clock: {
													opensAt: raw.clock.opensAt,
													closesAt: raw.clock.closesAt,
													fromEt: raw.clock.fromEt,
													...(typeof raw.clock.toEt === "number"
														? { toEt: raw.clock.toEt }
														: {}),
												},
											}
										: {}),
									...(Array.isArray(raw.waitsFor)
										? { waitsFor: raw.waitsFor }
										: {}),
									...(raw.limits ? { limits: raw.limits } : {}),
									...(typeof raw.step?.till === "number"
										? { step: raw.step }
										: {}),
									...(typeof raw.paused === "string"
										? { paused: raw.paused }
										: {}),
								}
							: undefined,
					);
				},
				(error) => {
					console.error("Auto-play schedule subscription failed", error);
				},
			),
		);
	}

	// Read the room's registry doc, if any. `leagueId` is the fingerprint of the
	// league file this room belongs to (see connect.ts). Undefined if the room
	// has no registry doc yet.
	async getRoomInfo(): Promise<{ leagueId?: string } | undefined> {
		const snap = await getDoc(doc(this.db, "leagues", this.code));
		if (!snap.exists()) {
			return undefined;
		}
		const data = snap.data();
		return {
			leagueId: typeof data.leagueId === "string" ? data.leagueId : undefined,
		};
	}

	// The league at a glance (glance.ts): one doc outside the room, at an id the
	// room code can't be read back out of, for readers that can't sign in.
	// Never put back behind one from later on.
	async publishGlance(
		id: string,
		glance: { v: number; pos: number; json: string },
		onlyIfBehind = false,
	) {
		const ref = doc(this.db, "glance", id);
		const written = await runTransaction(this.db, async (transaction) => {
			const there = glanceStanding(await transaction.get(ref));
			// (A place in the league is one format's: a newer format's glance
			// is written over an older one wherever it stands.)
			if (
				there !== undefined &&
				(there.v > glance.v ||
					(there.v === glance.v &&
						(there.pos > glance.pos ||
							(onlyIfBehind && there.pos === glance.pos))))
			) {
				return false;
			}
			transaction.set(ref, {
				holderId: this.clientId,
				v: glance.v,
				pos: glance.pos,
				json: glance.json,
				updatedAt: serverTimestamp(),
			});
			return true;
		});
		this.markContact();
		return written;
	}

	async glanceThere(id: string) {
		const there = glanceStanding(
			await getDocFromServer(doc(this.db, "glance", id)),
		);
		this.markContact();
		return there;
	}

	// The glance's pictures (glance.ts): PNGs named by what they show, in the
	// project's storage beside the glance (storage.rules: anyone may read one,
	// a signed-in device write one). Storage is loaded only once a glance has
	// a picture to put there.
	private async glancePictureRef(id: string, name: string) {
		const { getStorage, ref } = await import("firebase/storage");
		return ref(getStorage(getFirebaseApp()), `glance/${id}/${name}`);
	}

	glancePictureURL(id: string, name: string) {
		const bucket = getFirebaseApp().options.storageBucket;
		if (!bucket) {
			return undefined;
		}
		return `https://firebasestorage.googleapis.com/v0/b/${bucket}/o/${encodeURIComponent(`glance/${id}/${name}`)}?alt=media`;
	}

	async hasGlancePicture(id: string, name: string) {
		const { getMetadata } = await import("firebase/storage");
		try {
			await getMetadata(await this.glancePictureRef(id, name));
			return true;
		} catch (error) {
			if ((error as { code?: string }).code === "storage/object-not-found") {
				return false;
			}
			throw error;
		}
	}

	async publishGlancePicture(id: string, name: string, png: ArrayBuffer) {
		const { uploadBytes } = await import("firebase/storage");
		await uploadBytes(
			await this.glancePictureRef(id, name),
			new Uint8Array(png),
			{
				contentType: "image/png",
				// (Its name changes with what it shows.)
				cacheControl: "public, max-age=31536000, immutable",
			},
		);
	}

	// Upsert the room's registry doc (leagues/{code}) so the admin page can list
	// every code that's been used, and stamp the league fingerprint so a device
	// can refuse to connect a different league to this room. Rooms are otherwise
	// created implicitly by writing to subcollections, leaving no listable parent.
	async touchRoom(leagueId?: string) {
		await putDoc(
			doc(this.db, "leagues", this.code),
			{
				code: this.code,
				updatedAt: serverTimestamp(),
				...(leagueId ? { leagueId } : {}),
			},
			{ merge: true },
		);
	}

	// Record (or refresh) this device's push registration in the room, so the
	// Cloud Function knows where to send notifications. Keyed by uid, so each
	// device has exactly one entry that updates in place; a partial member
	// merges onto the stored one (e.g. refreshing just the tid).
	async registerMember(uid: string, member: Partial<SyncMember>) {
		await putDoc(
			doc(this.db, "leagues", this.code, "members", uid),
			{ ...member, updatedAt: serverTimestamp() },
			{ merge: true },
		);
	}

	async readMembers() {
		const snapshot = await getDocsFromServer(
			collection(this.db, "leagues", this.code, "members"),
		);
		return snapshot.docs.map((d) => {
			const data = d.data();
			return {
				uid: d.id,
				tid: data.tid,
				sid: data.sid,
				phone: typeof data.fcmToken === "string",
				holdingTid: data.gameHoldTid,
				holdingGid:
					data.gameHoldSince instanceof Timestamp &&
					roomNow() - data.gameHoldSince.toMillis() < LIVE_HOLD_MOST_MS
						? data.gameHoldGid
						: undefined,
				// In the middle of a live game: its pushes wait for the end of it
				// (setLiveHold).
				holding:
					data.gameHold === true &&
					data.gameHoldAt instanceof Timestamp &&
					roomNow() - data.gameHoldAt.toMillis() < LIVE_HOLD_LEASE_MS,
			};
		});
	}

	// The push hold (see liveHoldLease.ts and functions/hold.js). Stamped by
	// the server's clock, which is the one the function reads it by; and not
	// touching updatedAt, which says when the push registration was made.
	// (And the team it's on: a device that takes no notifications says so
	// nowhere else.)
	// (The game too: what the league's Discord gets of it waits.)
	async setLiveHold(held: boolean, fresh = false, tid?: number, gid?: number) {
		await putDoc(
			doc(this.db, "leagues", this.code, "members", this.clientId),
			{
				gameHold: held,
				gameHoldAt: serverTimestamp(),
				...(held && fresh ? { gameHoldSince: serverTimestamp() } : {}),
				...(held && tid !== undefined ? { gameHoldTid: tid } : {}),
				...(held ? { gameHoldGid: gid ?? null } : {}),
			},
			{ merge: true },
		);
	}

	private pings = 0;

	async ping() {
		this.pings += 1;
		await setDoc(
			doc(this.db, "leagues", this.code, "members", this.clientId),
			{ lastPingAt: serverTimestamp() },
			{ merge: true },
		);
	}

	// The time by the server: a ping, stamped by it as it's written, and read
	// back - so the stamp is from between sending it and its being taken.
	async serverTime() {
		const ref = doc(this.db, "leagues", this.code, "members", this.clientId);
		const sentAt = Date.now();
		const ping = this.ping();
		const { pings } = this;
		await withTimeout(ping, CONNECTION_PROBE_TIMEOUT_MS);
		const heardAt = Date.now();
		const snap = await withTimeout(
			getDocFromServer(ref),
			CONNECTION_PROBE_TIMEOUT_MS,
		);
		this.markContact();
		const at: unknown = snap.data()?.lastPingAt;
		return at instanceof Timestamp
			? {
					sentAt,
					// (Another ping of this device's may have gone in since.)
					heardAt: this.pings === pings ? heardAt : Date.now(),
					serverAt: at.toMillis(),
				}
			: undefined;
	}

	// Enqueue a push. The Cloud Function triggers on this doc, looks up member
	// tokens, and delivers to everyone else's phones - so it works even when
	// their app is fully closed.
	//
	// With an onceId, under that id: the rules allow a notification to be
	// created but never updated, so a second device's write of the same news
	// is refused as an update, and the function (which sends on create) sends
	// the first one only. That refusal is the answer false, not an error.
	async publishNotification(
		notification: SyncNotification & { authorId: string; authorName: string },
	): Promise<boolean> {
		const data = {
			title: notification.title,
			body: notification.body,
			authorId: notification.authorId,
			authorName: notification.authorName,
			// Firestore rejects `undefined`; null means "everyone in the room".
			targetTids: notification.targetTids ?? null,
			// League-relative deep-link path ("" = app root), resolved to the
			// recipient's own lid on their device.
			path: notification.path ?? "",
			ts: serverTimestamp(),
		};
		const notifications = collection(
			this.db,
			"leagues",
			this.code,
			"notifications",
		);
		return makeDoc(
			notification.onceId === undefined
				? doc(notifications)
				: doc(notifications, notification.onceId),
			data,
		);
	}

	async parkNotice(notice: LateNotice) {
		await this.writeNotices({ [notice.id]: JSON.stringify(notice) });
	}

	async fetchNotices() {
		const snap = await withTimeout(
			getDocFromServer(
				doc(this.db, "leagues", this.code, "control", LATE_NOTICES_DOC_ID),
			),
			CONNECTION_PROBE_TIMEOUT_MS,
		);
		this.markContact();
		return Object.values((snap.data()?.notices ?? {}) as object).flatMap(
			(json: unknown): LateNotice[] => {
				try {
					return [JSON.parse(json as string)];
				} catch {
					return [];
				}
			},
		);
	}

	async dropNotices(ids: string[]) {
		await this.writeNotices(
			Object.fromEntries(ids.map((id) => [id, deleteField()])),
		);
	}

	private async writeNotices(notices: Record<string, unknown>) {
		await putDoc(
			doc(this.db, "leagues", this.code, "control", LATE_NOTICES_DOC_ID),
			{ holderId: this.clientId, updatedAt: serverTimestamp(), notices },
			{ merge: true },
		);
		this.markContact();
	}

	// Claim sim authority: become the sole device allowed to advance the league. The
	// security rules only permit writing holderId === your own uid, so you can
	// only ever sim here for yourself, never assign it to someone else.
	async claimAuthority(holderId: string, holderName: string) {
		await putDoc(
			doc(this.db, "leagues", this.code, "control", AUTHORITY_DOC_ID),
			{ holderId, holderName, updatedAt: serverTimestamp() },
		);
	}

	// Stamp (or clear, with 0) the "actively advancing" lease. Merges onto the
	// authority doc the holder already owns, so it passes the same rule as the
	// sim authority itself. Followers read this to know a sim is in flight (see
	// Authority.busyUntil).
	async publishBusy(
		busyUntil: number,
		position?: LeaguePosition,
		busyFor?: BusyStep,
		busyRun?: string,
	) {
		const beat =
			busyUntil > 0 && busyRun !== undefined
				? putDoc(
						doc(this.db, "leagues", this.code, "control", RUN_BEATS_DOC_ID),
						{
							holderId: this.clientId,
							beats: { [busyRun]: { at: serverTimestamp() } },
						},
						{ merge: true },
					).catch(() => {
						// (The page's next one says it, or the mark lasts its time.)
					})
				: undefined;
		await putDoc(
			doc(this.db, "leagues", this.code, "control", AUTHORITY_DOC_ID),
			// The position rides along on the lease write rather than costing its
			// own doc write: the holder already stamps this doc at the start and end
			// of every advance, which is exactly when the league has moved.
			// (busyFor always written: a merge keeps a field the write leaves out,
			// and a mark for a step must not outlive it into the next advance.)
			{
				busyUntil,
				busyFor: busyFor ?? null,
				busyRun: busyRun ?? null,
				...(position ? { position } : {}),
			},
			{ merge: true },
		);
		await beat;
	}

	// Merge THIS device's draft ready entry onto the shared ready doc (null
	// clears it). Firestore merges are per-field, so devices writing their own
	// uid-keyed entries never clobber each other; holderId is stamped to our own
	// uid on every write so the control-doc rule passes.
	async publishDraftReady(entry: DraftReadyEntry | null, clearUids?: string[]) {
		// Readiness is per TEAM, so a device may also clear the entries of its
		// OWN team's other devices (clearUids) - otherwise "Not ready" on one
		// device couldn't revoke a ready published from another. The control-doc
		// rule only requires holderId to be our own uid.
		const ready: Record<string, DraftReadyEntry | null> = {
			[this.clientId]: entry,
		};
		for (const uid of clearUids ?? []) {
			ready[uid] = null;
		}
		await putDoc(
			doc(this.db, "leagues", this.code, "control", DRAFT_READY_DOC_ID),
			{
				holderId: this.clientId,
				ready,
				updatedAt: serverTimestamp(),
			},
			{ merge: true },
		);
		this.markContact();
	}

	// ---- Live game chat ------------------------------------------------------
	// Keyed by MESSAGE id rather than by device, so two people typing at the
	// same instant merge instead of overwriting each other. holderId is stamped
	// to our own uid like every other control-doc write, so the deployed rule
	// passes and no rules republish is needed for this feature.
	async publishLiveChatMessage(message: LiveGameChatMessage): Promise<void> {
		await putDoc(
			doc(this.db, "leagues", this.code, "control", LIVE_CHAT_DOC_ID),
			{
				holderId: this.clientId,
				messages: { [message.id]: message },
				updatedAt: serverTimestamp(),
			},
			{ merge: true },
		);
		this.markContact();
	}

	subscribeLiveChat(
		onChange: (messages: LiveGameChatMessage[]) => void,
	): () => void {
		return this.tracked(() =>
			onSnapshot(
				doc(this.db, "leagues", this.code, "control", LIVE_CHAT_DOC_ID),
				(snap) => {
					const raw = snap.data()?.messages;
					if (!raw || typeof raw !== "object") {
						onChange([]);
						return;
					}
					this.markContact();
					onChange(
						Object.values(raw).filter(
							(m: any) =>
								m &&
								typeof m.id === "string" &&
								typeof m.cursor === "number" &&
								typeof m.text === "string",
						) as LiveGameChatMessage[],
					);
				},
				() => {
					// Chat dropping out must never be treated as a sync failure.
				},
			),
		);
	}

	// A whole-document overwrite (no merge) so the previous game's messages are
	// actually gone rather than merged into the new broadcast.
	async clearLiveChat(): Promise<void> {
		await putDoc(
			doc(this.db, "leagues", this.code, "control", LIVE_CHAT_DOC_ID),
			{
				holderId: this.clientId,
				messages: {},
				updatedAt: serverTimestamp(),
			},
		);
		this.markContact();
	}

	// ---- Who is watching a live game ----------------------------------------
	// Same per-uid merge as the FA board: each device writes only its own key.
	async publishLiveWatch(entry: LiveWatchEntry | null): Promise<void> {
		await putDoc(
			doc(this.db, "leagues", this.code, "control", LIVE_WATCHERS_DOC_ID),
			{
				holderId: this.clientId,
				watchers: { [this.clientId]: entry },
				updatedAt: serverTimestamp(),
			},
			{ merge: true },
		);
		this.markContact();
	}

	subscribeLiveWatchers(
		onChange: (entries: Record<string, LiveWatchEntry | null>) => void,
	): () => void {
		return this.tracked(() =>
			onSnapshot(
				doc(this.db, "leagues", this.code, "control", LIVE_WATCHERS_DOC_ID),
				(snap) => {
					this.markContact();
					const raw = snap.data()?.watchers;
					onChange(
						raw && typeof raw === "object"
							? (raw as Record<string, LiveWatchEntry | null>)
							: {},
					);
				},
				() => {
					// Only decoration: never treated as a sync failure.
				},
			),
		);
	}

	// Merge THIS device's free-agency board entry onto the shared board doc
	// (null clears it). Same per-uid merge semantics as publishDraftReady.
	async publishFaBoard(entry: FaBoardEntry | null) {
		await putDoc(
			doc(this.db, "leagues", this.code, "control", FA_BOARD_DOC_ID),
			{
				holderId: this.clientId,
				boards: { [this.clientId]: entry },
				updatedAt: serverTimestamp(),
			},
			{ merge: true },
		);
		this.markContact();
	}

	async publishTriviaScores(entries: TriviaScoreEntry[]) {
		await putDoc(
			doc(this.db, "leagues", this.code, "control", TRIVIA_SCORES_DOC_ID),
			{
				holderId: this.clientId,
				scores: { [this.clientId]: entries },
				updatedAt: serverTimestamp(),
			},
			{ merge: true },
		);
		this.markContact();
	}

	// Watch the room's trivia results. Fires with the current map, then on every
	// change.
	subscribeTriviaScores(
		onChange: (
			scores: Record<string, TriviaScoreEntry[] | null> | undefined,
		) => void,
	) {
		return this.tracked(() =>
			onSnapshot(
				doc(this.db, "leagues", this.code, "control", TRIVIA_SCORES_DOC_ID),
				(snapshot) => {
					this.markContact();
					const data = snapshot.data();
					onChange(
						data && typeof data.scores === "object" && data.scores !== null
							? (data.scores as Record<string, TriviaScoreEntry[] | null>)
							: undefined,
					);
				},
				(error) => {
					console.error("Trivia scores subscription failed", error);
				},
			),
		);
	}

	// Watch everyone's free-agency board entries. Fires with the current map,
	// then on every change.
	subscribeFaBoard(
		onChange: (boards: Record<string, FaBoardEntry | null> | undefined) => void,
	) {
		return this.tracked(() =>
			onSnapshot(
				doc(this.db, "leagues", this.code, "control", FA_BOARD_DOC_ID),
				// (Else the server saying there are none, after no answer, goes unheard.)
				{ includeMetadataChanges: true },
				(snapshot) => {
					// No answer from the server isn't no boards.
					if (snapshot.metadata.fromCache && !snapshot.exists()) {
						return;
					}
					this.markContact();
					onChange(parseFaBoards(snapshot.data()));
				},
				(error) => {
					console.error("FA board subscription failed", error);
				},
			),
		);
	}

	async fetchFaBoards() {
		const snapshot = await withTimeout(
			askCloud(
				this.db,
				doc(this.db, "leagues", this.code, "control", FA_BOARD_DOC_ID),
			),
			FA_BOARD_ANSWER_TIMEOUT_MS,
		);
		this.markContact();
		return parseFaBoards(snapshot.data()) ?? {};
	}

	subscribeOwnBoards(
		tid: number,
		onChange: (boards: OwnBoards) => void,
		onError: () => void,
	) {
		return this.tracked(() =>
			onSnapshot(
				doc(this.db, "leagues", this.code, "boards", String(tid)),
				(snapshot) => {
					this.markContact();
					onChange(snapshot.data() ?? {});
				},
				onError,
			),
		);
	}

	// Watch everyone's draft ready entries. Fires with the current map, then on
	// every change. onError: the listener is dead (see draftReady.ts, which
	// builds a new one).
	subscribeDraftReady(
		onChange: (
			ready: Record<string, DraftReadyEntry | null> | undefined,
		) => void,
		onError?: (error: unknown) => void,
	) {
		return this.tracked(() =>
			onSnapshot(
				doc(this.db, "leagues", this.code, "control", DRAFT_READY_DOC_ID),
				(snapshot) => {
					this.markContact();
					onChange(parseDraftReady(snapshot.data()));
				},
				(error) => {
					console.error("Draft ready subscription failed", error);
					onError?.(error);
				},
			),
		);
	}

	// Everyone's draft ready entries as the SERVER has them - never the cache,
	// which is the listener's own view and so can't catch it out.
	//
	// Over plain HTTPS, not the SDK's channel. This read is what puts the
	// ready-up on screen when the listener hasn't spoken - just connected, or
	// back from the background - and on a phone those are the moments the
	// channel sits quiet (restDelta.ts): a server read on it waits behind the
	// same stuck stream the listener does, and the ready-up stayed off the
	// screen with the rest of the league caught up around it (Dom's phone,
	// 12-21). The SDK read is left only for when there is no signed-in user to
	// read as.
	async fetchDraftReady(): Promise<
		Record<string, DraftReadyEntry | null> | undefined
	> {
		const path = ["leagues", this.code, "control", DRAFT_READY_DOC_ID];
		const app = getFirebaseApp();
		const projectId = app.options.projectId;
		const user = getAuth(app).currentUser;
		if (projectId && user) {
			const token = await user.getIdToken();
			const fields = await readDocOverRest({ projectId, path, token });
			this.markContact();
			return parseDraftReady(fields ?? undefined);
		}
		const snap = await getDocFromServer(
			doc(this.db, "leagues", this.code, "control", DRAFT_READY_DOC_ID),
		);
		this.markContact();
		return parseDraftReady(snap.data());
	}

	// Merge the lottery-reveal cursor doc (see LOTTERY_REVEAL_DOC_ID). holderId
	// is stamped so the control-doc rule passes.
	async publishLotteryReveal(update: LotteryRevealUpdate) {
		const clean: Record<string, unknown> = {};
		for (const [key, value] of Object.entries(update)) {
			if (value !== undefined) {
				clean[key] = value;
			}
		}
		await putDoc(
			doc(this.db, "leagues", this.code, "control", LOTTERY_REVEAL_DOC_ID),
			{ ...clean, holderId: this.clientId, updatedAt: serverTimestamp() },
			{ merge: true },
		);
		this.markContact();
	}

	// Watch the lottery-reveal cursor. Fires with the current value, then on
	// every heartbeat. Undefined when no reveal is being broadcast.
	subscribeLotteryReveal(
		onChange: (meta: LotteryRevealMeta | undefined) => void,
	) {
		return this.tracked(() =>
			onSnapshot(
				doc(this.db, "leagues", this.code, "control", LOTTERY_REVEAL_DOC_ID),
				(snapshot) => {
					this.markContact();
					const data = snapshot.data();
					if (
						data &&
						data.active &&
						typeof data.holderId === "string" &&
						typeof data.season === "number"
					) {
						onChange({
							holderId: data.holderId,
							active: true,
							season: data.season,
							revealed: typeof data.revealed === "number" ? data.revealed : -1,
							byName: typeof data.byName === "string" ? data.byName : "Someone",
							startedAt:
								typeof data.startedAt === "number" ? data.startedAt : 0,
							expiresAt:
								typeof data.expiresAt === "number" ? data.expiresAt : 0,
							...(typeof data.every === "number" && data.every > 0
								? { every: data.every }
								: {}),
						});
					} else {
						onChange(undefined);
					}
				},
				(error) => {
					console.error("Lottery reveal subscription failed", error);
				},
			),
		);
	}

	// Atomically claim the right to sim one specific step. The transaction
	// applies decideAdvanceClaim (via claimAdvance): exactly one device per
	// (draftKey, step) wins within the lease window, AND a step at or below the
	// stage's high-water mark can never be claimed again (except crash recovery
	// of the newest, uncompleted step) - so a stale rejoining device can't
	// re-sim finished steps and publish regressed state as new history.
	//
	// Why the last claimDraftAdvance returned false: a policy reason
	// ("lease-held", "step-already-run", "step-completed") or the error.
	lastAdvanceClaimRejection: string | undefined;

	async claimDraftAdvance(
		draftKey: string,
		pick: number,
		leaseMs: number,
		run?: string,
		goneRun?: string,
	): Promise<boolean> {
		const ref = doc(
			this.db,
			"leagues",
			this.code,
			"control",
			DRAFT_ADVANCE_DOC_ID,
		);
		let rejection: string | undefined;
		try {
			await runTransaction(this.db, async (tx) => {
				const snap = await tx.get(ref);
				const data = snap.data() as AdvanceClaimDoc | undefined;
				const now = Date.now();
				// The server's answer: what the quiet watch may go by.
				claimBeatWatch.see(data, now, true);
				const result = claimAdvance(data, {
					draftKey,
					pick,
					now: roomNow(),
					leaseMs,
					holderId: this.clientId,
					holderRun: run,
					goneRun,
					quiet: claimBeatWatch.quietProof(data, now),
				});
				if ("refused" in result) {
					rejection = result.refused;
					throw new Error(`Advance claim rejected: ${result.refused}`);
				}
				tx.set(ref, result.doc);
			});
			this.markContact();
			this.lastAdvanceClaimRejection = undefined;
			return true;
		} catch (error) {
			this.lastAdvanceClaimRejection = rejection ?? `error: ${String(error)}`;
			return false;
		}
	}

	// The claim document as the server has it, over plain HTTPS (the SDK's
	// channel is the one that sits quiet on phones - see fetchDraftReady).
	async fetchDraftAdvance(): Promise<AdvanceClaimDoc | undefined> {
		const target = await this.claimBeatTarget();
		if (!target) {
			const snap = await getDocFromServer(
				doc(this.db, "leagues", this.code, "control", DRAFT_ADVANCE_DOC_ID),
			);
			this.markContact();
			return snap.data() as AdvanceClaimDoc | undefined;
		}
		const fields = await readDocOverRest(target);
		this.markContact();
		return (fields ?? undefined) as AdvanceClaimDoc | undefined;
	}

	// Where this device's page beats its claim (common/stepBeat.ts), with a
	// token good for at least `lastsMs` more (the page can't ask for another
	// while the step holds the worker).
	async claimBeatTarget(lastsMs = 0): Promise<ClaimBeatTarget | undefined> {
		return this.beatTarget(DRAFT_ADVANCE_DOC_ID, lastsMs);
	}

	// And where it says this run is still here (common/runBeat.ts).
	async runBeatTarget(lastsMs = 0): Promise<RunBeatTarget | undefined> {
		return this.beatTarget(RUN_BEATS_DOC_ID, lastsMs);
	}

	async readRunBeat(run: string): Promise<number | undefined> {
		const snap = await askCloud(
			this.db,
			doc(this.db, "leagues", this.code, "control", RUN_BEATS_DOC_ID),
		);
		this.markContact();
		const at = snap.data()?.beats?.[run]?.at;
		return at instanceof Timestamp ? at.toMillis() : undefined;
	}

	private async beatTarget(
		docId: string,
		lastsMs: number,
	): Promise<RunBeatTarget | undefined> {
		const app = getFirebaseApp();
		const projectId = app.options.projectId;
		const user = getAuth(app).currentUser;
		if (!projectId || !user) {
			return undefined;
		}
		let token = await user.getIdToken();
		if (lastsMs > 0) {
			const { expirationTime } = await user.getIdTokenResult();
			if (Date.parse(expirationTime) - Date.now() < lastsMs + 60_000) {
				token = await user.getIdToken(true);
			}
		}
		return {
			projectId,
			path: ["leagues", this.code, "control", docId],
			token,
			uid: user.uid,
		};
	}

	// Who is running which step, live (stepClaim.ts).
	subscribeDraftAdvance(
		onChange: (claim: AdvanceClaimDoc | undefined) => void,
		onError?: (error: unknown) => void,
	) {
		return this.tracked(() =>
			onSnapshot(
				doc(this.db, "leagues", this.code, "control", DRAFT_ADVANCE_DOC_ID),
				(snapshot) => {
					this.markContact();
					onChange(snapshot.data() as AdvanceClaimDoc | undefined);
				},
				(error) => {
					console.error("Step claim subscription failed", error);
					onError?.(error);
				},
			),
		);
	}

	// Mark this device's claimed step as finished, closing its crash-recovery
	// re-claim window. Best-effort: a failure just leaves the lease to expire.
	async completeDraftAdvance(
		draftKey: string,
		pick: number,
		run?: string,
	): Promise<void> {
		// (Only called once draftReady has seen the step take effect.)
		await this.settleDraftAdvance(draftKey, pick, run, {
			completed: true,
			verified: true,
		});
	}

	// Hand a claimed step back: it ran here and the world didn't move past it
	// (draftReady's advanceTookEffect), so any device may take it at once.
	// Best-effort: a failure leaves the step to its lease.
	async releaseDraftAdvance(
		draftKey: string,
		pick: number,
		run?: string,
	): Promise<void> {
		await this.settleDraftAdvance(draftKey, pick, run, { released: true });
	}

	// Only the claim this device's run holds, still open (settleAdvanceClaim).
	private async settleDraftAdvance(
		draftKey: string,
		pick: number,
		run: string | undefined,
		mark: { completed: true; verified: true } | { released: true },
	): Promise<void> {
		const ref = doc(
			this.db,
			"leagues",
			this.code,
			"control",
			DRAFT_ADVANCE_DOC_ID,
		);
		try {
			await runTransaction(this.db, async (tx) => {
				const snap = await tx.get(ref);
				const data = snap.data() as AdvanceClaimDoc | undefined;
				const next = settleAdvanceClaim(
					data,
					{ draftKey, pick, holderId: this.clientId, holderRun: run },
					mark,
				);
				if (next) {
					tx.set(ref, next);
				}
			});
			this.markContact();
		} catch {
			// Lease expiry covers it.
		}
	}

	// Atomically claim the right to sim one slice of a schedule day (the whole
	// day, or a single live-simmed game). The transaction applies
	// decideSimDayClaim: a day below the season's high-water mark can never be
	// claimed again, and within the newest day an already-claimed game can never
	// be claimed again (except crash recovery of an uncompleted claim). This is
	// what makes a concurrent double-sim of the same day - which doubles every
	// read-modify-write aggregate while the game records collide by gid -
	// impossible, no matter what the advisory authority doc says.
	// (Throws if there was no answer, as distinct from no.)
	//
	// Whether whoever holds them is still there is read with it, and the claim
	// is its own run's first word that it is (common/runBeat.ts).
	async claimSimDay({ run, ...ask }: SimDayRequest): Promise<SimDayAnswer> {
		const ref = doc(this.db, "leagues", this.code, "control", SIM_DAY_DOC_ID);
		const beatsRef = doc(
			this.db,
			"leagues",
			this.code,
			"control",
			RUN_BEATS_DOC_ID,
		);
		const answer = await runTransaction(
			this.db,
			async (tx): Promise<SimDayAnswer> => {
				const [snap, beats] = await Promise.all([
					tx.get(ref),
					tx.get(beatsRef),
				]);
				const now = roomNow();
				const { heard, kept } = runsHeardOf<unknown>(
					beats.data()?.beats,
					now,
					(at) => (at instanceof Timestamp ? at.toMillis() : undefined),
				);
				const result = claimSimDaySlice(
					snap.data() as SimDayClaimDoc | undefined,
					{
						...ask,
						now,
						holderId: this.clientId,
						holderRun: run,
						heard,
					},
				);
				if ("refused" in result) {
					const { grant: _, ...why } = result.refused;
					return { granted: false, ...why };
				}
				tx.set(ref, result.doc);
				if (run !== undefined) {
					tx.set(beatsRef, {
						holderId: this.clientId,
						beats: { ...kept, [run]: { at: serverTimestamp() } },
					});
				}
				return {
					granted: true,
					...(result.quiet ? { quiet: result.quiet } : {}),
				};
			},
		);
		this.markContact();
		return answer;
	}

	private async settleSimDay(
		settle: (data: SimDayClaimDoc | undefined) => SimDayClaimDoc | undefined,
	): Promise<void> {
		const ref = doc(this.db, "leagues", this.code, "control", SIM_DAY_DOC_ID);
		try {
			await runTransaction(this.db, async (tx) => {
				const snap = await tx.get(ref);
				const next = settle(snap.data() as SimDayClaimDoc | undefined);
				if (next) {
					tx.set(ref, next);
				}
			});
			this.markContact();
		} catch {
			// Lease expiry covers it.
		}
	}

	// These games are done: this device simmed them and the room has their
	// result (completeSimDayGames). Best-effort.
	async completeSimDay({
		run,
		...who
	}: Parameters<NonNullable<SyncTransport["completeSimDay"]>>[0]) {
		await this.settleSimDay((data) =>
			completeSimDayGames(data, {
				...who,
				holderId: this.clientId,
				holderRun: run,
			}),
		);
	}

	// A claim of this device's handed back, its games not simmed
	// (releaseSimDaySlice). Best-effort.
	async releaseSimDay({
		run,
		...who
	}: Parameters<NonNullable<SyncTransport["releaseSimDay"]>>[0]) {
		await this.settleSimDay((data) =>
			releaseSimDaySlice(data, {
				...who,
				holderId: this.clientId,
				holderRun: run,
			}),
		);
	}

	// Watch who currently is in charge of simming. Fires immediately with the current
	// holder (or undefined if nobody has claimed it yet), then on every change.
	subscribeAuthority(
		onChange: (authority: Authority | undefined) => void,
		onError?: (error: unknown) => void,
		onLost?: () => void,
	) {
		let said: string | undefined;
		return this.tracked(() =>
			onSnapshot(
				doc(this.db, "leagues", this.code, "control", AUTHORITY_DOC_ID),
				// (So it says when the connection is gone, and when the server has
				// confirmed it again.)
				{ includeMetadataChanges: true },
				(snapshot) => {
					// Only what the server says counts: no answer isn't nobody in
					// charge, and what was heard before may be over by now.
					if (snapshot.metadata.fromCache) {
						said = undefined;
						onLost?.();
						return;
					}
					const data = snapshot.data();
					// (Told of it once, and whenever it changes.)
					const json = JSON.stringify(data ?? null);
					if (json === said) {
						return;
					}
					said = json;
					this.markContact();
					if (data && typeof data.holderId === "string") {
						onChange({
							holderId: data.holderId,
							holderName:
								typeof data.holderName === "string"
									? data.holderName
									: "Someone",
							busyUntil:
								typeof data.busyUntil === "number" ? data.busyUntil : undefined,
							position: parseLeaguePosition(data.position),
							busyFor: parseBusyStep(data.busyFor),
							busyRun:
								typeof data.busyRun === "string" ? data.busyRun : undefined,
							server: serverIn(data.holderId, data.server),
						});
					} else {
						onChange(undefined);
					}
				},
				onError,
			),
		);
	}

	async sendOrder(id: string, order: ServerOrder) {
		const sent = await putOrder(this.db, this.code, id, order);
		this.markContact();
		return sent;
	}

	subscribeOrderAnswer(
		sent: SentOrder,
		answered: (answer: OrderAnswer) => void,
	) {
		return this.tracked(() =>
			onAnswer(this.db, this.code, sent, answered, () => {
				this.markContact();
			}),
		);
	}

	async fetchOrderAnswer(sent: SentOrder) {
		const answer = await readAnswer(this.db, this.code, sent);
		this.markContact();
		return answer;
	}

	wakeServer(url: string) {
		return callServer(getFirebaseApp(), this.code, url);
	}

	// Merge the live-sim broadcast cursor/meta doc. Always stamps holderId (== our
	// uid) so the control-doc rule passes, and strips undefined (Firestore rejects
	// it). Called once to open the broadcast and then rapidly to heartbeat the
	// cursor, so the payload is kept in SEPARATE docs (below) - this doc stays tiny.
	async publishLiveBroadcast(update: LiveBroadcastUpdate) {
		const clean: Record<string, unknown> = {};
		for (const [key, value] of Object.entries(update)) {
			if (value !== undefined) {
				clean[key] = value;
			}
		}
		await putDoc(
			doc(this.db, "leagues", this.code, "control", LIVE_BROADCAST_DOC_ID),
			{ ...clean, holderId: this.clientId, updatedAt: serverTimestamp() },
			{ merge: true },
		);
		this.markContact();
	}

	// Write the immutable play-by-play payload (a serialized string) as one or
	// more docs, each under Firestore's size limit. Written BEFORE the meta doc
	// flips active, so a follower reacting to active:true can always read a
	// complete payload. Returns the number of chunks (recorded in the meta doc).
	async publishLiveBroadcastData(gid: number, serialized: string) {
		const chunks: string[] = [];
		for (let i = 0; i < serialized.length; i += LIVE_BROADCAST_CHUNK_BYTES) {
			chunks.push(serialized.slice(i, i + LIVE_BROADCAST_CHUNK_BYTES));
		}
		if (chunks.length === 0) {
			chunks.push("");
		}
		for (let i = 0; i < chunks.length; i++) {
			await putDoc(
				doc(
					this.db,
					"leagues",
					this.code,
					"control",
					`${LIVE_BROADCAST_DATA_PREFIX}${i}`,
				),
				{
					holderId: this.clientId,
					gid,
					data: chunks[i],
					updatedAt: serverTimestamp(),
				},
			);
		}
		this.markContact();
		return chunks.length;
	}

	// Watch the live-sim broadcast cursor/meta doc. Fires with the current value,
	// then on every heartbeat. Undefined when no broadcast is active.
	subscribeLiveBroadcast(
		onChange: (meta: LiveBroadcastMeta | undefined) => void,
	) {
		return this.tracked(() =>
			onSnapshot(
				doc(this.db, "leagues", this.code, "control", LIVE_BROADCAST_DOC_ID),
				(snapshot) => {
					this.markContact();
					onChange(parseLiveBroadcastMeta(snapshot.data(), false));
				},
				(error) => {
					console.error("Live broadcast subscription failed", error);
				},
			),
		);
	}

	// Reassemble the play-by-play payload from its chunk docs, in order. Returns
	// undefined if any chunk is missing (a broadcast that was cleared, or a
	// partial write) so the caller can bail instead of playing a corrupt payload.
	async fetchLiveBroadcastData(chunkCount: number) {
		let out = "";
		for (let i = 0; i < chunkCount; i++) {
			const snap = await getDoc(
				doc(
					this.db,
					"leagues",
					this.code,
					"control",
					`${LIVE_BROADCAST_DATA_PREFIX}${i}`,
				),
			);
			if (!snap.exists()) {
				return undefined;
			}
			out += (snap.data().data as string | undefined) ?? "";
		}
		this.markContact();
		return out;
	}

	// End the broadcast: flip the meta doc inactive (so followers unlock now) and
	// delete the payload chunks. Best-effort on the deletes - the lease would
	// expire them anyway if a delete fails.
	async clearLiveBroadcast(chunkCount: number) {
		await putDoc(
			doc(this.db, "leagues", this.code, "control", LIVE_BROADCAST_DOC_ID),
			{ holderId: this.clientId, active: false, updatedAt: serverTimestamp() },
			{ merge: true },
		);
		for (let i = 0; i < chunkCount; i++) {
			try {
				await dropDoc(
					doc(
						this.db,
						"leagues",
						this.code,
						"control",
						`${LIVE_BROADCAST_DATA_PREFIX}${i}`,
					),
				);
			} catch {
				// Best-effort; the lease handles a leftover payload.
			}
		}
		this.markContact();
	}

	// ---- Several live games at once ----------------------------------------
	// Same shape as the one shared broadcast above, a doc per game: merged
	// meta (holderId stamped, so the control-doc rule passes), payload chunks
	// written before the meta says active, and a clear that deletes the lot.

	async publishLiveGame(gid: number, update: LiveBroadcastUpdate) {
		const clean: Record<string, unknown> = {};
		for (const [key, value] of Object.entries(update)) {
			if (value !== undefined) {
				clean[key] = value;
			}
		}
		await putDoc(
			doc(this.db, "leagues", this.code, "control", liveGameDocId(gid)),
			{
				...clean,
				kind: LIVE_GAME_KIND,
				gid,
				holderId: this.clientId,
				updatedAt: serverTimestamp(),
			},
			{ merge: true },
		);
		this.markContact();
	}

	async publishLiveGameData(gid: number, serialized: string) {
		const chunks: string[] = [];
		for (let i = 0; i < serialized.length; i += LIVE_BROADCAST_CHUNK_BYTES) {
			chunks.push(serialized.slice(i, i + LIVE_BROADCAST_CHUNK_BYTES));
		}
		if (chunks.length === 0) {
			chunks.push("");
		}
		for (let i = 0; i < chunks.length; i++) {
			await putDoc(
				doc(
					this.db,
					"leagues",
					this.code,
					"control",
					liveGameDataDocId(gid, i),
				),
				{
					holderId: this.clientId,
					gid,
					data: chunks[i],
					updatedAt: serverTimestamp(),
				},
			);
		}
		this.markContact();
		return chunks.length;
	}

	// Every live game in the room, each time any of them changes: the
	// per-game docs, plus the old shared doc while a device on an older build
	// may still be broadcasting there.
	//
	// A game whose doc did not change keeps the very same object from one
	// delivery to the next (and so its recvAt): every heartbeat of one game
	// re-delivers all of them, and a watcher's 3D court times its play-along
	// from when ITS game's doc was heard.
	subscribeLiveGames(onChange: (metas: LiveBroadcastMeta[]) => void) {
		const perGame = new Map<string, LiveBroadcastMeta>();
		let legacy: LiveBroadcastMeta | undefined;
		const emit = () => {
			const metas = [...perGame.values()];
			onChange(
				legacy && !metas.some((m) => m.gid === legacy!.gid)
					? [...metas, legacy]
					: metas,
			);
		};
		const unsubGames = this.tracked(() =>
			onSnapshot(
				query(
					collection(this.db, "leagues", this.code, "control"),
					where("kind", "==", LIVE_GAME_KIND),
				),
				(snapshot) => {
					this.markContact();
					const changed = new Set(
						snapshot.docChanges().map((change) => change.doc.id),
					);
					const before = new Map(perGame);
					perGame.clear();
					for (const docSnap of snapshot.docs) {
						const kept = changed.has(docSnap.id)
							? undefined
							: before.get(docSnap.id);
						const meta = kept ?? parseLiveBroadcastMeta(docSnap.data(), false);
						if (meta) {
							perGame.set(docSnap.id, meta);
						}
					}
					emit();
				},
				(error) => {
					console.error("Live games subscription failed", error);
				},
			),
		);
		const unsubLegacy = this.subscribeLiveBroadcast((meta) => {
			legacy = meta ? { ...meta, legacy: true } : undefined;
			emit();
		});
		return () => {
			unsubGames();
			unsubLegacy();
		};
	}

	async fetchLiveGameData(gid: number, chunkCount: number) {
		if (!validLiveGameRef(gid, chunkCount)) {
			return undefined;
		}
		let out = "";
		for (let i = 0; i < chunkCount; i++) {
			const snap = await getDoc(
				doc(
					this.db,
					"leagues",
					this.code,
					"control",
					liveGameDataDocId(gid, i),
				),
			);
			if (!snap.exists()) {
				return undefined;
			}
			out += (snap.data().data as string | undefined) ?? "";
		}
		this.markContact();
		return out;
	}

	// One live game's doc as the SERVER has it, never the listener's copy,
	// which after a sleep can be minutes behind (see sweepLiveGames in
	// connect.ts). meta: undefined if no live game is there. updatedAt: when
	// the server took its last write (the server's clock, ms).
	async fetchLiveGameFromServer(gid: number): Promise<{
		meta: LiveBroadcastMeta | undefined;
		updatedAt: number | undefined;
	}> {
		const snap = await withTimeout(
			getDocFromServer(
				doc(this.db, "leagues", this.code, "control", liveGameDocId(gid)),
			),
			CONNECTION_PROBE_TIMEOUT_MS,
		);
		this.markContact();
		const data = snap.data();
		return {
			meta: parseLiveBroadcastMeta(data, false),
			updatedAt:
				data?.updatedAt instanceof Timestamp
					? data.updatedAt.toMillis()
					: undefined,
		};
	}

	// The game is over here: its doc and payload go. (A doc left by a device
	// that never got to this is cleared by whoever finds it left behind - see
	// sweepLiveGames in connect.ts.)
	async clearLiveGame(gid: number, chunkCount: number) {
		if (!validLiveGameRef(gid, chunkCount)) {
			throw new Error(`Not a live game to clear: ${gid} (${chunkCount})`);
		}
		await dropDoc(
			doc(this.db, "leagues", this.code, "control", liveGameDocId(gid)),
		);
		for (let i = 0; i < chunkCount; i++) {
			try {
				await dropDoc(
					doc(
						this.db,
						"leagues",
						this.code,
						"control",
						liveGameDataDocId(gid, i),
					),
				);
			} catch {
				// Best-effort, like the shared broadcast's.
			}
		}
		this.markContact();
	}

	// ---- Games live by the league's clock (clockLive.ts) --------------------

	async publishClockGame(gid: number, serialized: string, until: number) {
		const control = collection(this.db, "leagues", this.code, "control");
		const stamp = { holderId: this.clientId, updatedAt: serverTimestamp() };
		const chunkCount = Math.max(
			1,
			Math.ceil(serialized.length / LIVE_BROADCAST_CHUNK_BYTES),
		);
		for (let i = 0; i < chunkCount; i++) {
			await putDoc(doc(control, clockGameDataDocId(gid, i)), {
				...stamp,
				gid,
				data: serialized.slice(
					i * LIVE_BROADCAST_CHUNK_BYTES,
					(i + 1) * LIVE_BROADCAST_CHUNK_BYTES,
				),
			});
		}
		// (Last, so a game listed is there whole.)
		await putDoc(
			doc(control, CLOCK_GAMES_DOC_ID),
			{ ...stamp, games: { [gid]: { n: chunkCount, until } } },
			{ merge: true },
		);
		this.markContact();
	}

	async fetchClockGame(gid: number) {
		const control = collection(this.db, "leagues", this.code, "control");
		const list = await this.readForWatching(doc(control, CLOCK_GAMES_DOC_ID));
		const game = parseClockGames(list.data()).find((x) => x.gid === gid);
		if (!game) {
			return undefined;
		}
		const chunks = await Promise.all(
			range(game.chunkCount).map(async (i) => {
				const snap = await this.readForWatching(
					doc(control, clockGameDataDocId(gid, i)),
				);
				return snap.data()?.data as unknown;
			}),
		);
		if (!chunks.every((data) => typeof data === "string")) {
			return undefined;
		}
		this.markContact();
		return chunks.join("");
	}

	// Somebody is looking at "Loading..." meanwhile. A read waits in line on the
	// connection the listeners share, for as long as that one has gone quiet: so
	// not for long, and then it's asked beside it (askCloud.ts).
	private async readForWatching(ref: DocumentReference) {
		try {
			return await withTimeout(getDocFromServer(ref), WATCH_READ_TIMEOUT_MS);
		} catch {
			return withTimeout(askCloud(this.db, ref), CONNECTION_PROBE_TIMEOUT_MS);
		}
	}

	async clearOldClockGames(now: number) {
		const control = collection(this.db, "leagues", this.code, "control");
		const list = await withTimeout(
			getDocFromServer(doc(control, CLOCK_GAMES_DOC_ID)),
			CONNECTION_PROBE_TIMEOUT_MS,
		);
		const old = parseClockGames(list.data()).filter(({ until }) => until < now);
		if (old.length === 0) {
			return;
		}
		for (const { gid, chunkCount } of old) {
			for (let i = 0; i < chunkCount; i++) {
				await dropDoc(doc(control, clockGameDataDocId(gid, i)));
			}
		}
		// (After: one this device didn't get to is still listed.)
		await putDoc(
			doc(control, CLOCK_GAMES_DOC_ID),
			{
				holderId: this.clientId,
				updatedAt: serverTimestamp(),
				games: Object.fromEntries(old.map(({ gid }) => [gid, deleteField()])),
			},
			{ merge: true },
		);
	}

	async publish(entry: Omit<ChangesetEntry, "seq">) {
		const payload = {
			id: entry.id,
			authorId: entry.authorId,
			action: entry.action,
			changeset: serializeChangeset(entry.changeset),
			// Chunk metadata (present only for bulk changes). Firestore rejects
			// undefined, so only include when set.
			...(entry.batchId !== undefined
				? {
						batchId: entry.batchId,
						chunkIndex: entry.chunkIndex,
						chunkCount: entry.chunkCount,
					}
				: {}),
			// String-part payload + display metadata (new-format bulk chunks).
			...(entry.payloadPart !== undefined
				? { payloadPart: entry.payloadPart }
				: {}),
			...(entry.records !== undefined ? { records: entry.records } : {}),
			...(entry.attrs !== undefined ? { attrs: entry.attrs } : {}),
			ts: serverTimestamp(),
			// When this entry becomes eligible for deletion. Inert until the
			// Firestore TTL policy on this field is enabled (see RETENTION.md), and
			// ignored entirely by readers - a device that is too far behind is
			// detected from the real contents of the log, not from this stamp.
			ttlAt: Timestamp.fromMillis(ttlAtMsFor(roomNow())),
		};

		// Retry transient failures (a network blip, a brief Firestore hiccup). A
		// dropped publish is unrecoverable - the change tracker was already drained,
		// so catch-up/resync can't replay a change that never reached the log.
		// A permanent failure exhausts the retries and throws, which leaves the
		// entry queued in the outbox for a later drain.
		const ref = doc(this.changesRef, entry.id);

		// Did a PREVIOUS attempt's buffered write actually land? The change log is
		// append-only (rules: update = false), so once the doc exists, every
		// re-send is rejected with permission-denied forever - even though OUR
		// content is already there. Without this check, one ack timeout whose
		// write later landed permanently wedged the FIFO upload queue behind an
		// "unpublishable" entry. Entry ids are uuids only we generated, so an
		// existing doc with our authorId IS this publish, delivered.
		const alreadyDelivered = async (): Promise<boolean> => {
			try {
				const snap = await withTimeout(
					getDocFromServer(ref),
					PUBLISH_ACK_TIMEOUT_MS,
				);
				return snap.exists() && snap.data()?.authorId === this.clientId;
			} catch {
				return false;
			}
		};

		let lastError: unknown;
		for (let attempt = 0; attempt < 3; attempt++) {
			try {
				await withTimeout(setDoc(ref, payload), PUBLISH_ACK_TIMEOUT_MS);
				this.markContact();
				return;
			} catch (error) {
				lastError = error;
				if (await alreadyDelivered()) {
					this.markContact();
					return;
				}
				await new Promise((resolve) => setTimeout(resolve, 300 * 2 ** attempt));
			}
		}
		throw lastError;
	}

	// Parse a stored change doc into a ChangesetEntry, or undefined if it has no
	// server timestamp yet (a pending local write not yet confirmed).
	private parseEntry(
		docSnap: QueryDocumentSnapshot,
	): ChangesetEntry | undefined {
		const data = docSnap.data();
		if (!data.ts) {
			return undefined;
		}
		return {
			id: data.id,
			authorId: data.authorId,
			action: data.action,
			seq: typeof data.ts.toMillis === "function" ? data.ts.toMillis() : 0,
			changeset: deserializeChangeset(data.changeset),
			batchId: data.batchId,
			chunkIndex: data.chunkIndex,
			chunkCount: data.chunkCount,
			payloadPart:
				typeof data.payloadPart === "string" ? data.payloadPart : undefined,
			records: typeof data.records === "number" ? data.records : undefined,
			attrs: Array.isArray(data.attrs) ? data.attrs : undefined,
		};
	}

	// Read the entries after a given server-timestamp, oldest-first. With
	// `pageLimit` this returns just ONE bounded page (the oldest that many),
	// letting the engine drain a huge backlog page by page instead of pulling the
	// whole thing in one query - which on a phone that's been away for weeks would
	// time out / run out of memory and never complete. Without a limit it reads
	// everything after `sinceMs` (used where the set is known to be small).
	async fetchEntriesSince(
		sinceMs: number,
		pageLimit?: number,
	): Promise<ChangesetEntry[]> {
		const constraints = [
			where("ts", ">", Timestamp.fromMillis(sinceMs)),
			orderBy("ts"),
			...(pageLimit !== undefined ? [limit(pageLimit)] : []),
		];
		const snapshot = await getDocsFromServer(
			query(this.changesRef, ...constraints),
		);
		this.markContact();
		const entries: ChangesetEntry[] = [];
		for (const docSnap of snapshot.docs) {
			const entry = this.parseEntry(docSnap);
			if (entry) {
				entries.push(entry);
			}
		}
		return entries;
	}

	// Move the watermark the live subscription starts from. Called after the
	// paginated backlog drain so the real-time listener's INITIAL snapshot is
	// small (just the live tail), instead of re-loading the whole backlog we just
	// drained.
	updateSince(ts: number) {
		this.sinceTs = ts;
	}

	async fetchRoomSnapshotMeta() {
		const snap = await getDoc(
			doc(this.db, "leagues", this.code, "control", ROOM_SNAPSHOT_DOC_ID),
		);
		this.markContact();
		const data = snap.data();
		if (
			!data ||
			typeof data.seq !== "number" ||
			typeof data.chunkCount !== "number"
		) {
			return undefined;
		}
		return {
			seq: data.seq,
			at: typeof data.at === "number" ? data.at : 0,
			byName: typeof data.byName === "string" ? data.byName : "Someone",
			chunkCount: data.chunkCount,
			position: data.position ?? undefined,
			generation:
				typeof data.generation === "string" ? data.generation : undefined,
		};
	}

	// ---- Sync v2 (version chain) -------------------------------------------
	//
	// The pointer doc is the room. It moves ONLY by compare-and-set inside a
	// Firestore transaction, so two writers cannot both advance it - the chain
	// cannot fork at the source. Delta and checkpoint payload docs embed their
	// version in the doc id and are never rewritten: publishing is always
	// content first, pointer last, onto ids nobody else will ever write.

	// The cloud's own answer by default. The pointer is the protocol: the
	// listener's view of it made a device target an already-committed version
	// 0.3s after its OWN commit, producing CAS-loss storms - and with a dead
	// listener that view never advances at all, so it let the head probe
	// "confirm" a stale head and go back to sleep while the room moved on. A
	// probe must fail loudly, not lie comfortably. (And getDocFromServer gives
	// the listener's view: askCloud.ts.)
	//
	// `listened` is for a caller that view will do for: it costs no read, and
	// fails when the client knows it is offline. No contact, though.
	//
	// allowCache exists for exactly one caller: connect-time protocol
	// detection, where a stale answer and no answer are equally harmless.
	async fetchRoomV2State(options?: {
		allowCache?: boolean;
		listened?: boolean;
	}): Promise<V2StateDoc | undefined> {
		const ref = doc(this.db, "leagues", this.code, "control", V2_STATE_DOC_ID);
		if (options?.listened) {
			return this.parseV2State((await getDocFromServer(ref)).data());
		}
		let snap;
		if (options?.allowCache) {
			try {
				snap = await getDocFromServer(ref);
			} catch {
				snap = await getDoc(ref);
			}
		} else {
			return withRescue(
				askCloud(this.db, ref).then((there) => {
					this.markContact();
					return this.parseV2State(there.data());
				}),
				(signal) => this.fetchRoomV2StateDirect(signal),
				"head",
			);
		}
		this.markContact();
		return this.parseV2State(snap.data());
	}

	// ---- Room <-> league binding ---------------------------------------------
	// One tiny doc that says which league lineage this room belongs to. Written
	// once, transactionally, by the first league to connect after this existed;
	// every later connect compares against it and refuses on mismatch. This is
	// the front-door half of the cross-league contamination fix - the payload
	// identity check in roomSnapshot.ts is the back-door half.

	async fetchRoomLeagueId(): Promise<string | undefined> {
		const ref = doc(this.db, "leagues", this.code, "control", "league");
		const snap = await getDocFromServer(ref);
		this.markContact();
		const value = snap.data()?.leagueId;
		return typeof value === "string" && value !== "" ? value : undefined;
	}

	async claimRoomLeagueId(leagueId: string): Promise<string> {
		const ref = doc(this.db, "leagues", this.code, "control", "league");
		let bound = leagueId;
		await runTransaction(this.db, async (tx) => {
			const snap = await tx.get(ref);
			const existing = snap.data()?.leagueId;
			if (typeof existing === "string" && existing !== "") {
				bound = existing;
				return;
			}
			// holderId stamped to our own uid, like every other control-doc
			// write: the deployed security rule (write requires holderId ==
			// auth.uid) covers this doc with no rules republish.
			tx.set(ref, { leagueId, holderId: this.clientId, at: Date.now() });
		});
		this.markContact();
		return bound;
	}

	// Force the SDK to tear down and rebuild its backend channel. The first
	// remedy for a wedged WebChannel (Safari is fond of killing the stream in a
	// way the SDK doesn't notice): listeners go quiet and server reads hang
	// until the connection is cycled.
	//
	// REJECTS when the client would not come back on in time, and the caller
	// must take that as "this client is jammed", not as a cycle that ran.
	// enableNetwork runs on the SDK's async queue - one job at a time, in order
	// - exactly like disableNetwork, and so does every transaction commit. A
	// commit sent just as the phone's connection died (a 5G handoff) sits on a
	// dead socket holding that queue, and everything on the client lines up
	// behind it: reads, listeners, and both halves of this cycle. Field capture
	// (2026-11-27): a sim's upload hung that way, the probe cycled ten seconds
	// later, and enableNetwork - awaited here with no deadline - never came
	// back. The cycle sat "in progress" for good, which kept the head probe
	// switched off, which kept the hard restart that would have cleared it
	// from ever running. The upload went up only when the app was swiped away
	// and reopened, a minute and a half later.
	async cycleNetwork(): Promise<void> {
		try {
			// disableNetwork runs on Firestore's async queue, which is exactly what
			// a wedged channel blocks - so it can hang as long as the read that
			// started this. Don't let it hold up going back online.
			await withTimeout(disableNetwork(this.db), NETWORK_DISABLE_TIMEOUT_MS);
		} catch {
			// Fall through: enabling is the half that matters.
		}
		// A beat with the SDK offline before switching back on. Going straight
		// from disable to enable in the same tick let it re-attach to the same
		// dead stream, which is a fair part of why cycling so often changed
		// nothing where turning the radio off did.
		await new Promise((resolve) => setTimeout(resolve, NETWORK_CYCLE_GAP_MS));
		await withTimeout(enableNetwork(this.db), NETWORK_ENABLE_TIMEOUT_MS);
	}

	// The stronger remedy, for when cycling the network has already failed to
	// clear a wedge: throw the whole Firestore client away and build a new one.
	// This is the in-app version of what actually works for people - swiping the
	// app away and back, or toggling the radio - and it is a genuinely different
	// act from cycleNetwork, which keeps the same client and merely asks it to
	// go offline and back on.
	//
	// terminate() drops the instance from the app's provider SYNCHRONOUSLY and
	// only then returns its promise, so getFirestore() below hands back a fresh
	// client even though that promise will never settle while the queue is
	// stuck. Its documented "promises awaiting a response from the server will
	// not be resolved" is the point: the hung read is abandoned, not inherited.
	//
	// That only holds if terminate() has actually been CALLED before
	// getFirestore() runs. This used to defer the call into a microtask, which
	// meant getFirestore() ran first, found the old instance still registered,
	// and handed it straight back - and then the microtask terminated it. Field
	// capture: "v2:hard-restart" followed 48ms later by every read failing with
	// "The client has already been terminated", for three reads in a row, until
	// a SECOND restart found the provider empty and finally built a new client.
	// So the call is synchronous; only the returned promise is left to float.
	async hardRestart(): Promise<void> {
		const dead = this.db;
		try {
			void terminate(dead).catch(() => {
				// Terminating a wedged client is best-effort; we have already
				// stopped using it either way.
			});
		} catch {
			// Same: a synchronous throw from terminate() changes nothing below.
		}

		this.db = getFirestore(getFirebaseApp());
		this.changesRef = collection(this.db, "leagues", this.code, "changes");
		if (this.db === dead) {
			// Should be impossible with the SDK's provider semantics; if it ever
			// happens, the log line is the difference between a diagnosable field
			// capture and another silent string of "already terminated" reads.
			syncDebugLog("v2:hard-restart-same-client", {});
		}

		// What was asked of the old client, or on its way there, went with it.
		// (First: what the listeners then show has it in it.)
		clientReplaced();
		const again = sayAgain(this.db);
		if (again > 0) {
			syncDebugLog("v2:writes-sent-again", { writes: again });
		}

		// Every listener was bound to the dead client. Their unsubscribes are now
		// no-ops at best and throw at worst, so drop them and re-run the creator
		// against the new one.
		for (const entry of this.liveSubs) {
			try {
				entry.unsub();
			} catch {
				// Already dead with the old client.
			}
			try {
				entry.unsub = entry.start();
			} catch {
				// One listener failing to rebind must not strand the others.
				entry.unsub = () => {};
			}
		}
	}

	// Register a listener so hardRestart() can rebuild it. The creator has to be
	// re-runnable: it must read this.db / this.changesRef when CALLED, not close
	// over the values they had at subscribe time.
	private tracked(start: () => () => void): () => void {
		const entry = { start, unsub: start() };
		this.liveSubs.add(entry);
		return () => {
			this.liveSubs.delete(entry);
			try {
				entry.unsub();
			} catch {
				// Unsubscribing a listener whose client was terminated.
			}
		};
	}

	private parseV2State(data: any): V2StateDoc | undefined {
		if (!data || typeof data.version !== "number") {
			return undefined;
		}
		return {
			version: data.version,
			authorId: typeof data.authorId === "string" ? data.authorId : "",
			byName: typeof data.byName === "string" ? data.byName : "Someone",
			at: typeof data.at === "number" ? data.at : 0,
			action: typeof data.action === "string" ? data.action : undefined,
			inlineDelta: typeof data.delta === "string" ? data.delta : undefined,
			checkpointVersion:
				typeof data.checkpointVersion === "number"
					? data.checkpointVersion
					: undefined,
			checkpointChunkCount:
				typeof data.checkpointChunkCount === "number"
					? data.checkpointChunkCount
					: undefined,
			checkpointGeneration:
				typeof data.checkpointGeneration === "string"
					? data.checkpointGeneration
					: undefined,
		};
	}

	subscribeRoomV2State(
		onChange: (state: V2StateDoc) => void,
		onError?: (error: unknown) => void,
	): () => void {
		return this.tracked(() =>
			onSnapshot(
				doc(this.db, "leagues", this.code, "control", V2_STATE_DOC_ID),
				(snap) => {
					const state = this.parseV2State(snap.data());
					if (state) {
						this.markContact();
						onChange(state);
					}
				},
				// Without this, a terminated listener (permissions blip, stream error)
				// died SILENTLY and the device dropped to timer-paced catch-up - which
				// looked like "picks take 30 seconds to arrive".
				(error) => {
					syncDebugLog("v2:state-listener-error", { error: String(error) });
					onError?.(error);
				},
			),
		);
	}

	// THE compare-and-set. True: the pointer moved expectedVersion -> next.
	// False: someone else moved it first; the caller catches up and never
	// overwrites. Checkpoint fields are preserved untouched.
	//
	// Beyond the pointer CAS, the transaction verifies the payload it is about
	// to commit is OURS: two devices racing for the same slot both write chunks
	// before either commits, and the loser's chunks can land on top of the
	// winner's. Committing then would put one device's action label on another
	// device's records. Reading chunk 0 in the same transaction (matched by
	// authorId + the publish's `at` stamp) means a commit can only succeed over
	// the exact payload this device just wrote.
	async commitV2Version(
		next: {
			version: number;
			authorId: string;
			byName: string;
			at: number;
			action: string;
			inlineDelta?: string;
		},
		expectedVersion: number,
	): Promise<boolean> {
		const ref = doc(this.db, "leagues", this.code, "control", V2_STATE_DOC_ID);
		try {
			await runTransaction(this.db, async (tx) => {
				const snap = await tx.get(ref);
				const current = snap.data();
				const currentVersion =
					current && typeof current.version === "number" ? current.version : 0;
				if (currentVersion !== expectedVersion) {
					throw new Error("cas-conflict");
				}
				// VERSION 0 IS THE ROOM-INITIALIZATION COMMIT AND HAS NO PAYLOAD.
				// It is the write that brings a v2 room into existence, before any
				// delta can exist; every real delta is version 1 or higher. The
				// ownership check below therefore has to skip it - when it did
				// not, it looked for a v2delta_0_0 document that by definition is
				// never written, threw cas-conflict, and room creation silently
				// fell back to v1. "I ticked v2 and got a v1 room" was this.
				if (next.version > 0) {
					const chunk0 = await tx.get(
						doc(
							this.db,
							"leagues",
							this.code,
							"control",
							v2DeltaDocId(next.version, 0),
						),
					);
					const chunkData = chunk0.data();
					if (
						!chunkData ||
						chunkData.authorId !== next.authorId ||
						chunkData.at !== next.at
					) {
						throw new Error("cas-conflict");
					}
				}
				tx.set(ref, {
					holderId: this.clientId,
					version: next.version,
					authorId: next.authorId,
					byName: next.byName,
					at: next.at,
					action: next.action,
					delta: next.inlineDelta ?? null,
					checkpointVersion:
						current && typeof current.checkpointVersion === "number"
							? current.checkpointVersion
							: null,
					checkpointChunkCount:
						current && typeof current.checkpointChunkCount === "number"
							? current.checkpointChunkCount
							: null,
					checkpointGeneration:
						current && typeof current.checkpointGeneration === "string"
							? current.checkpointGeneration
							: null,
					updatedAt: serverTimestamp(),
				});
			});
			this.markContact();
			return true;
		} catch (error) {
			if ((error as Error)?.message === "cas-conflict") {
				return false;
			}
			throw error;
		}
	}

	// Write version N's payload AND move the pointer to it, in ONE transaction.
	// Chunk 0 carries the chunkCount, so the payload is self-describing - a
	// reader needs nothing but the version.
	//
	// All of it is in the room or none is, whatever its size: the pointer never
	// points at a payload that isn't fully there, a slot the room has already
	// filled is never overwritten (the pointer is read in the transaction), and
	// two devices racing for one can't mix their chunks. A payload of several
	// chunks used to go up on its own and the pointer after it, two round trips
	// more for every part of a sim day.
	async publishAndCommitV2Version(
		next: {
			version: number;
			authorId: string;
			byName: string;
			at: number;
			action: string;
			inlineDelta?: string;
		},
		serialized: string,
		expectedVersion: number,
		lostTo?: (head: V2StateDoc | undefined) => void,
	): Promise<boolean> {
		const chunks: string[] = [];
		for (let i = 0; i < serialized.length; i += LIVE_BROADCAST_CHUNK_BYTES) {
			chunks.push(serialized.slice(i, i + LIVE_BROADCAST_CHUNK_BYTES));
		}
		if (chunks.length === 0) {
			chunks.push("");
		}
		const ref = doc(this.db, "leagues", this.code, "control", V2_STATE_DOC_ID);
		try {
			await runTransaction(this.db, async (tx) => {
				const snap = await tx.get(ref);
				const current = snap.data();
				const currentVersion =
					current && typeof current.version === "number" ? current.version : 0;
				if (currentVersion !== expectedVersion) {
					this.markContact();
					lostTo?.(this.parseV2State(current));
					throw new Error("cas-conflict");
				}
				for (const [i, data] of chunks.entries()) {
					tx.set(
						doc(
							this.db,
							"leagues",
							this.code,
							"control",
							v2DeltaDocId(next.version, i),
						),
						{
							holderId: this.clientId,
							version: next.version,
							index: i,
							chunkCount: chunks.length,
							data,
							authorId: next.authorId,
							action: next.action,
							at: next.at,
							updatedAt: serverTimestamp(),
							// Age out like v1's changes do. These used to be pruned when a
							// checkpoint superseded them; nothing builds checkpoints any
							// more, so without a TTL they would accumulate forever. Safe to
							// stamp on delta chunks alone: a Firestore TTL policy only
							// touches documents that HAVE the field, so the state pointer,
							// the live broadcast and the chat sitting in this same
							// collection are untouched.
							ttlAt: Timestamp.fromMillis(ttlAtMsFor(roomNow())),
						},
					);
				}
				tx.set(ref, {
					holderId: this.clientId,
					version: next.version,
					authorId: next.authorId,
					byName: next.byName,
					at: next.at,
					action: next.action,
					delta: next.inlineDelta ?? null,
					checkpointVersion:
						current && typeof current.checkpointVersion === "number"
							? current.checkpointVersion
							: null,
					checkpointChunkCount:
						current && typeof current.checkpointChunkCount === "number"
							? current.checkpointChunkCount
							: null,
					checkpointGeneration:
						current && typeof current.checkpointGeneration === "string"
							? current.checkpointGeneration
							: null,
					updatedAt: serverTimestamp(),
				});
			});
			this.markContact();
			return true;
		} catch (error) {
			if ((error as Error)?.message === "cas-conflict") {
				return false;
			}
			// Somebody else's version got in after this one was made ready: the
			// rules are asked first, and to them a second version of the same
			// number is one nobody may write (versionStepsByOne).
			if ((error as { code?: unknown })?.code === "permission-denied") {
				const head = this.parseV2State((await askCloud(this.db, ref)).data());
				if (head !== undefined && head.version !== expectedVersion) {
					lostTo?.(head);
					return false;
				}
			}
			throw error;
		}
	}

	async fetchV2Delta(version: number): Promise<
		| {
				serialized: string;
				authorId: string;
				action: string;
				at: number;
		  }
		| undefined
	> {
		const first = await getDoc(
			doc(this.db, "leagues", this.code, "control", v2DeltaDocId(version, 0)),
		);
		if (!first.exists()) {
			return undefined;
		}
		const head = first.data();
		if (typeof head.data !== "string" || typeof head.chunkCount !== "number") {
			return undefined;
		}
		// Chunks 1..N in PARALLEL - chunk 0 already said how many there are, and
		// a committed delta's chunks are immutable, so there is nothing an order
		// of reads can get wrong. Serially this was one round trip per chunk, and
		// a simmed day spans several chunks: the single biggest term in how long
		// a catch-up walk took.
		let out = head.data;
		const rest = await Promise.all(
			range(1, head.chunkCount).map((i) =>
				getDoc(
					doc(
						this.db,
						"leagues",
						this.code,
						"control",
						v2DeltaDocId(version, i),
					),
				),
			),
		);
		for (const snap of rest) {
			const data = snap.data();
			// Every chunk must agree with chunk 0 about who wrote it and how many
			// chunks there are. A zombie ex-authority retrying an uncommitted
			// publish can overwrite individual chunk docs while the real winner's
			// commit stands; a mixed read must come back "unreadable" (the caller
			// retries) rather than reassembling two writers' bytes into one
			// payload.
			if (
				!snap.exists() ||
				typeof data?.data !== "string" ||
				data.authorId !== head.authorId ||
				data.chunkCount !== head.chunkCount
			) {
				return undefined;
			}
			out += data.data;
		}
		this.markContact();
		return {
			serialized: out,
			authorId: typeof head.authorId === "string" ? head.authorId : "",
			action: typeof head.action === "string" ? head.action : "",
			at: typeof head.at === "number" ? head.at : 0,
		};
	}

	// (A version is written whole, together with the pointer to it: one that was
	// there has its first part for as long as it is kept.)
	async isV2DeltaGone(version: number): Promise<boolean> {
		const first = await askCloud(
			this.db,
			doc(this.db, "leagues", this.code, "control", v2DeltaDocId(version, 0)),
		);
		return !first.exists();
	}

	// A room document read over plain HTTPS rather than the SDK's channel (see
	// restDelta.ts) - for when a read on the channel has gone quiet. Its
	// fields, or undefined unless it is there to read.
	private async fetchDocDirect(
		path: string[],
		signal?: AbortSignal,
	): Promise<Record<string, unknown> | undefined> {
		const app = getFirebaseApp();
		const projectId = app.options.projectId;
		const user = getAuth(app).currentUser;
		if (!projectId || !user) {
			return undefined;
		}
		const token = await user.getIdToken();
		const fields = await fetchDocOverRest({ projectId, path, token, signal });
		if (fields) {
			this.markContact();
		}
		return fields;
	}

	// The same reads as fetchRoomV2State, getRoomInfo and fetchRoomLeagueId,
	// around the channel. Undefined (no answer) unless the document is there.
	async fetchRoomV2StateDirect(
		signal?: AbortSignal,
	): Promise<V2StateDoc | undefined> {
		const fields = await this.fetchDocDirect(
			["leagues", this.code, "control", V2_STATE_DOC_ID],
			signal,
		);
		return fields ? this.parseV2State(fields) : undefined;
	}

	async getRoomInfoDirect(
		signal?: AbortSignal,
	): Promise<{ leagueId?: string } | undefined> {
		const fields = await this.fetchDocDirect(["leagues", this.code], signal);
		return fields
			? {
					leagueId:
						typeof fields.leagueId === "string" ? fields.leagueId : undefined,
				}
			: undefined;
	}

	async fetchRoomLeagueIdDirect(
		signal?: AbortSignal,
	): Promise<string | undefined> {
		const fields = await this.fetchDocDirect(
			["leagues", this.code, "control", "league"],
			signal,
		);
		const value = fields?.leagueId;
		return typeof value === "string" && value !== "" ? value : undefined;
	}

	async fetchV2DeltaDirect(version: number, signal?: AbortSignal) {
		const app = getFirebaseApp();
		const projectId = app.options.projectId;
		const user = getAuth(app).currentUser;
		if (!projectId || !user) {
			return undefined;
		}
		const token = await user.getIdToken();
		const delta = await fetchDeltaOverRest({
			projectId,
			code: this.code,
			token,
			version,
			docId: v2DeltaDocId,
			signal,
		});
		if (delta) {
			this.markContact();
		}
		return delta;
	}

	async publishV2Checkpoint(
		version: number,
		serialized: string,
		generation?: string,
	): Promise<number> {
		const chunks: string[] = [];
		for (let i = 0; i < serialized.length; i += LIVE_BROADCAST_CHUNK_BYTES) {
			chunks.push(serialized.slice(i, i + LIVE_BROADCAST_CHUNK_BYTES));
		}
		if (chunks.length === 0) {
			chunks.push("");
		}
		for (let i = 0; i < chunks.length; i++) {
			await putDoc(
				doc(
					this.db,
					"leagues",
					this.code,
					"control",
					v2CheckpointDocId(version, i, generation),
				),
				{
					holderId: this.clientId,
					version,
					index: i,
					chunkCount: chunks.length,
					data: chunks[i],
					generation: generation ?? null,
					updatedAt: serverTimestamp(),
				},
			);
		}
		this.markContact();
		return chunks.length;
	}

	// Point the room at a published checkpoint. Transactional so it can never
	// clobber a concurrent version bump - it rewrites ONLY the checkpoint
	// fields around whatever version is current.
	async commitV2Checkpoint(
		version: number,
		chunkCount: number,
		generation?: string,
	): Promise<boolean> {
		const ref = doc(this.db, "leagues", this.code, "control", V2_STATE_DOC_ID);
		try {
			await runTransaction(this.db, async (tx) => {
				const snap = await tx.get(ref);
				if (!snap.exists()) {
					throw new Error("no-state");
				}
				tx.update(ref, {
					holderId: this.clientId,
					checkpointVersion: version,
					checkpointChunkCount: chunkCount,
					checkpointGeneration: generation ?? null,
					updatedAt: serverTimestamp(),
				});
			});
			this.markContact();
			return true;
		} catch {
			return false;
		}
	}

	async fetchV2Checkpoint(
		version: number,
		chunkCount: number,
		generation?: string,
	): Promise<string | undefined> {
		let out = "";
		for (let i = 0; i < chunkCount; i++) {
			const snap = await getDoc(
				doc(
					this.db,
					"leagues",
					this.code,
					"control",
					v2CheckpointDocId(version, i, generation),
				),
			);
			const data = snap.data();
			if (!snap.exists() || typeof data?.data !== "string") {
				return undefined;
			}
			out += data.data;
		}
		this.markContact();
		return out;
	}

	// Prune delta docs for versions below `version` (already covered by a
	// checkpoint). Chunk 0 tells us each version's chunkCount.
	async deleteV2DeltasBefore(version: number): Promise<number> {
		let deleted = 0;
		for (let v = Math.max(1, version - 500); v < version; v++) {
			const first = await getDoc(
				doc(this.db, "leagues", this.code, "control", v2DeltaDocId(v, 0)),
			);
			if (!first.exists()) {
				continue;
			}
			const chunkCount =
				typeof first.data().chunkCount === "number"
					? first.data().chunkCount
					: 1;
			for (let i = 0; i < chunkCount; i++) {
				try {
					await dropDoc(
						doc(this.db, "leagues", this.code, "control", v2DeltaDocId(v, i)),
					);
					deleted += 1;
				} catch {
					// Housekeeping.
				}
			}
		}
		return deleted;
	}

	// Prune log entries older than seqMs, in pages so one call never hangs on a
	// giant backlog. Safe by protocol: only ever called with the PREVIOUS
	// snapshot's seq, so everything deleted is covered by two snapshots.
	async deleteEntriesBefore(seqMs: number): Promise<number> {
		let deleted = 0;
		for (let page = 0; page < 20; page++) {
			const snapshot = await getDocsFromServer(
				query(
					this.changesRef,
					where("ts", "<", Timestamp.fromMillis(seqMs)),
					orderBy("ts"),
					limit(200),
				),
			);
			if (snapshot.empty) {
				break;
			}
			for (const docSnap of snapshot.docs) {
				await deleteDoc(docSnap.ref);
				deleted++;
			}
			if (snapshot.docs.length < 200) {
				break;
			}
		}
		this.markContact();
		return deleted;
	}

	// The seq (server-timestamp millis) of the OLDEST entry still in the log, or
	// undefined if the log is empty. One doc read, used on connect to tell
	// "behind" apart from "so far behind that the entries we need were deleted".
	async fetchOldestEntrySeq(): Promise<number | undefined> {
		const snapshot = await getDocsFromServer(
			query(this.changesRef, orderBy("ts"), limit(1)),
		);
		this.markContact();
		for (const docSnap of snapshot.docs) {
			const entry = this.parseEntry(docSnap);
			if (entry) {
				return entry.seq;
			}
		}
		return undefined;
	}

	// How many entries are still after our watermark, via a cheap server-side
	// aggregate count (no docs read). Powers the "catching up …%" progress total
	// so a returning device can show how far it has to go.
	async countEntriesSince(sinceMs: number): Promise<number> {
		const snap = await getCountFromServer(
			query(this.changesRef, where("ts", ">", Timestamp.fromMillis(sinceMs))),
		);
		this.markContact();
		return snap.data().count;
	}

	// The most recent `n` entries (returned oldest-first, like fetchAllEntries).
	// The sync-activity panel only shows recent activity, so it must never read the
	// whole (possibly enormous) log just to render a list - that's what left it
	// stuck on "Loading…" for a device far behind.
	async fetchRecentEntries(n: number): Promise<ChangesetEntry[]> {
		// Paged, walking backwards from the head, for the same reason the full log
		// is: `n` is now big enough (a bounded resync window) that one query for
		// all of it is the same unbounded request that wedged a phone.
		const collected: ChangesetEntry[] = [];
		let after: QueryDocumentSnapshot | undefined;
		while (collected.length < n) {
			const pageSize = Math.min(FULL_LOG_PAGE_SIZE, n - collected.length);
			const page = await getDocsFromServer(
				query(
					this.changesRef,
					orderBy("ts", "desc"),
					...(after ? [startAfter(after)] : []),
					limit(pageSize),
				),
			);
			this.markContact();
			for (const docSnap of page.docs) {
				const entry = this.parseEntry(docSnap);
				if (entry) {
					collected.push(entry);
				}
			}
			if (page.size < pageSize) {
				break;
			}
			after = page.docs.at(-1);
			if (!after) {
				break;
			}
		}
		// Newest-first above; callers want oldest-first.
		return collected.reverse();
	}

	subscribe(subscriber: SyncSubscriber) {
		// Process snapshots one at a time, in order, since applying is async.
		let chain: Promise<void> = Promise.resolve();

		return this.tracked(() =>
			onSnapshot(
				// Only entries after our watermark - the initial snapshot is the
				// catch-up (everything we missed), and later snapshots are live
				// updates. Pending local writes have a null ts and simply don't
				// match `ts > x` until the server confirms them.
				//
				// Built HERE rather than once above so a hard restart rebuilds the
				// query against the new client, and against the watermark as it
				// stands then - not the one this room started with.
				query(
					this.changesRef,
					where("ts", ">", Timestamp.fromMillis(this.sinceTs)),
					orderBy("ts"),
				),
				(snapshot) => {
					// Any delivery (even an empty one) means the listener is live.
					this.markContact();
					const entries: ChangesetEntry[] = [];
					for (const change of snapshot.docChanges()) {
						if (change.type !== "added") {
							continue;
						}
						const entry = this.parseEntry(change.doc);
						if (entry) {
							entries.push(entry);
						}
					}

					if (entries.length === 0) {
						return;
					}

					syncDebugLog("transport:changes-snapshot", {
						added: entries.length,
						firstSeq: entries[0]!.seq,
						lastSeq: entries.at(-1)!.seq,
					});

					chain = chain.then(async () => {
						for (const entry of entries) {
							await subscriber.onEntry(entry);
						}
						subscriber.onBatchProcessed?.();
					});
				},
				(error) => {
					// A failed listener (e.g. it choked on a huge initial snapshot, or the
					// token expired) must not silently kill sync: the paginated catch-up
					// timer is the backstop that keeps draining regardless.
					console.error("Changes subscription failed", error);
					subscriber.onError?.(error);
				},
			),
		);
	}
}
