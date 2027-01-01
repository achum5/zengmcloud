import { afterAll, assert, beforeAll, describe, test } from "vitest";
// @ts-expect-error
import { request } from "node:http";
import type { FirebaseApp } from "firebase/app";
import type { Firestore } from "firebase/firestore";
import { runBeatRequest } from "../../../common/runBeat.ts";

// THE SECURITY RULES AGAINST WHAT THE GAME REALLY DOES.
//
// public/firestore.rules is the only thing between a league and anyone who can
// sign in, and the rules can't be unit-tested on their own: what they have to
// allow is every write the game makes, shaped exactly as the game makes it. So
// this drives the game's own FirebaseTransport (and deleteRoom, and the glance)
// on two devices in one room, against the Firestore emulator running the rules
// file, and then checks the things the rules exist to refuse.
//
// Runs only with the emulators up (skipped otherwise):
//   firebase emulators:start --only firestore,auth --project demo-zengm
//   FIRESTORE_EMULATOR_HOST=127.0.0.1:8080 FIREBASE_AUTH_EMULATOR_HOST=127.0.0.1:9099 \
//     pnpm exec vitest run --project basketball src/worker/core/sync/firestoreRules.emulator.test.ts
// (the emulator reads public/firestore.rules through firebase.json, and
// reloads it when it changes).

// (The worker's process.env type is a closed set.)
const env: Record<string, string | undefined> =
	(globalThis as any).process?.env ?? {};
const FIRESTORE_HOST = env.FIRESTORE_EMULATOR_HOST;
const AUTH_HOST = env.FIREBASE_AUTH_EMULATOR_HOST;
const PROJECT_ID = env.GCLOUD_PROJECT ?? "demo-zengm";

const config = {
	apiKey: "demo-key",
	authDomain: `${PROJECT_ID}.firebaseapp.com`,
	projectId: PROJECT_ID,
	storageBucket: `${PROJECT_ID}.appspot.com`,
	messagingSenderId: "0",
	appId: "1:0:web:0",
};

// The test setup swaps fetch for a reader of local files, and Firebase Auth
// takes whatever fetch there is when it loads - so the emulators are reached
// through this (plain HTTP, all they speak), set before Firebase loads.
const httpFetch = ((
	input: Parameters<typeof fetch>[0],
	init?: Parameters<typeof fetch>[1],
) =>
	new Promise<Response>((resolve, reject) => {
		const req = request(
			new URL(String(input)),
			{
				method: init?.method ?? "GET",
				headers: Object.fromEntries(new Headers(init?.headers).entries()),
			},
			(res: any) => {
				const chunks: Uint8Array[] = [];
				res.on("data", (chunk: Uint8Array) => chunks.push(chunk));
				res.on("end", () => {
					const status: number = res.statusCode ?? 500;
					resolve(
						new Response(
							status === 204 || status === 304
								? null
								: new Blob(chunks as any[]),
							{ status },
						),
					);
				});
			},
		);
		req.on("error", reject);
		if (init?.body) {
			req.write(init.body);
		}
		req.end();
	})) as typeof fetch;

// The game's modules and the SDK, loaded once fetch is in place.
const load = async () => ({
	app: await import("firebase/app"),
	auth: await import("firebase/auth"),
	fs: await import("firebase/firestore"),
	appState: await import("./firebaseAppState.ts"),
	firebaseApp: await import("./firebaseApp.ts"),
	gameAuth: await import("./auth.ts"),
	transport: await import("./FirebaseTransport.ts"),
	deleteRoom: await import("./deleteRoom.ts"),
	glance: await import("./glance.ts"),
	roomDoor: await import("./roomDoor.ts"),
});
let m: Awaited<ReturnType<typeof load>>;

const connect = (app: FirebaseApp) => {
	const [host, port] = FIRESTORE_HOST!.split(":");
	m.fs.connectFirestoreEmulator(m.fs.getFirestore(app), host!, Number(port));
	m.auth.connectAuthEmulator(m.auth.getAuth(app), `http://${AUTH_HOST}`, {
		disableWarnings: true,
	});
};

// A device of its own: its own app, so its own signed-in uid.
const device = async (name: string) => {
	const app = m.app.initializeApp(config, name);
	connect(app);
	const { user } = await m.auth.signInAnonymously(m.auth.getAuth(app));
	return { app, uid: user.uid, db: m.fs.getFirestore(app) };
};

// The game's transport, on a given device. Device A is the game's own app
// (getFirebaseApp, as the worker builds it); another device gets the same
// transport pointed at its own Firestore client.
const transportOn = (code: string, uid: string, db?: Firestore) => {
	const transport = new m.transport.FirebaseTransport(code, uid);
	if (db) {
		Object.assign(transport as any, {
			db,
			changesRef: m.fs.collection(db, "leagues", code, "changes"),
		});
	}
	return transport;
};

const refused = async (promise: Promise<unknown>) => {
	try {
		await promise;
		return false;
	} catch (error) {
		if ((error as { code?: string }).code === "permission-denied") {
			return true;
		}
		throw error;
	}
};

const roomCode = () => `rulestest${Math.random().toString(36).slice(2, 10)}`;

// Bigger than one chunk (LIVE_BROADCAST_CHUNK_BYTES), so the multi-chunk
// paths run.
const BIG = "x".repeat(1_500_000);

describe.skipIf(!FIRESTORE_HOST || !AUTH_HOST)(
	"Firestore rules vs the game's sync calls",
	() => {
		let a: { app: FirebaseApp; uid: string; db: Firestore };
		let b: Awaited<ReturnType<typeof device>>;
		let stranger: Awaited<ReturnType<typeof device>>;
		let signedOut: Firestore;
		const realFetch = globalThis.fetch;

		beforeAll(async () => {
			globalThis.fetch = httpFetch;
			m = await load();
			m.appState.setActiveFirebaseConfig(config);
			const app = m.firebaseApp.getFirebaseApp();
			connect(app);
			const uid = await m.gameAuth.ensureAnonymousAuth();
			a = { app, uid, db: m.fs.getFirestore(app) };
			b = await device("device-b");
			stranger = await device("stranger");
			const out = m.app.initializeApp(config, "signed-out");
			connect(out);
			signedOut = m.fs.getFirestore(out);
			// The rescue reads go round the SDK over plain HTTPS (restDelta.ts):
			// point them at the emulator too.
			globalThis.fetch = ((
				input: Parameters<typeof fetch>[0],
				init?: Parameters<typeof fetch>[1],
			) =>
				httpFetch(
					String(input).replace(
						"https://firestore.googleapis.com/",
						`http://${FIRESTORE_HOST}/`,
					),
					init,
				)) as typeof fetch;
		});

		afterAll(() => {
			globalThis.fetch = realFetch;
			m.appState.setActiveFirebaseConfig(undefined);
		});

		test("a whole room: connect, chain, checkpoint, control docs, members, notifications, glance, delete", async () => {
			const { collection, doc, getDocFromServer, getDocs, limit, query } = m.fs;
			const code = roomCode();
			const tA = transportOn(code, a.uid);
			const tB = transportOn(code, b.uid, b.db);

			// ---- Connect (connect.ts) ----
			await tA.touchRoom("league-1");
			assert.deepStrictEqual(await tA.getRoomInfo(), { leagueId: "league-1" });
			assert.isTrue(await tA.verifyConnection(true));
			assert.isUndefined(await tA.fetchRoomV2State({ allowCache: true }));
			assert.strictEqual(await tA.countEntriesSince(0), 0);
			assert.isTrue(
				await tA.commitV2Version(
					{
						version: 0,
						authorId: a.uid,
						byName: "Host",
						at: Date.now(),
						action: "init",
					},
					0,
				),
			);
			assert.strictEqual((await tA.fetchRoomV2State())?.version, 0);
			assert.strictEqual(await tA.claimRoomLeagueId("league-1"), "league-1");
			// A mate's connect: reads the room, and its claim hands back the room's.
			await tB.touchRoom("league-1");
			assert.strictEqual(await tB.fetchRoomLeagueId(), "league-1");
			assert.strictEqual(await tB.claimRoomLeagueId("league-2"), "league-1");
			// The same reads over plain HTTPS.
			assert.strictEqual(
				(await tA.fetchRoomV2StateDirect())?.version,
				0,
				"v2state over REST",
			);
			assert.deepStrictEqual(await tA.getRoomInfoDirect(), {
				leagueId: "league-1",
			});
			assert.strictEqual(await tA.fetchRoomLeagueIdDirect(), "league-1");

			// ---- The version chain (v2/engine.ts publish) ----
			const states: number[] = [];
			const stateErrors: unknown[] = [];
			const unsubState = tB.subscribeRoomV2State(
				(state) => states.push(state.version),
				(error) => stateErrors.push(error),
			);
			const at1 = Date.now();
			assert.isTrue(
				await tA.publishAndCommitV2Version(
					{
						version: 1,
						authorId: a.uid,
						byName: "A",
						at: at1,
						action: "edit",
					},
					"payload-1",
					0,
				),
			);
			assert.strictEqual((await tB.fetchV2Delta(1))?.serialized, "payload-1");
			assert.strictEqual(
				(await tA.fetchV2DeltaDirect(1))?.serialized,
				"payload-1",
			);
			// A big one, several chunks and the pointer: all in one go too.
			const at2 = Date.now();
			const meta2 = { version: 2, authorId: b.uid, action: "sim", at: at2 };
			assert.isTrue(
				await tB.publishAndCommitV2Version({ ...meta2, byName: "B" }, BIG, 1),
			);
			assert.strictEqual((await tA.fetchV2Delta(2))?.serialized, BIG);
			// A stale writer loses the CAS and is told so - not a permission error.
			assert.isFalse(
				await tA.publishAndCommitV2Version(
					{
						version: 2,
						authorId: a.uid,
						byName: "A",
						at: Date.now(),
						action: "edit",
					},
					"stale",
					1,
				),
			);
			assert.strictEqual((await tA.fetchV2Delta(2))?.serialized, BIG);

			// ---- Checkpoints ----
			const generation = "g1";
			const chunkCount = await tA.publishV2Checkpoint(2, BIG, generation);
			assert.isTrue(await tA.commitV2Checkpoint(2, chunkCount, generation));
			const withCheckpoint = await tB.fetchRoomV2State();
			assert.strictEqual(withCheckpoint?.version, 2);
			assert.strictEqual(withCheckpoint?.checkpointVersion, 2);
			assert.strictEqual(
				await tB.fetchV2Checkpoint(2, chunkCount, generation),
				BIG,
			);
			// The next version keeps the checkpoint fields.
			assert.isTrue(
				await tB.publishAndCommitV2Version(
					{
						version: 3,
						authorId: b.uid,
						byName: "B",
						at: Date.now(),
						action: "edit",
					},
					"payload-3",
					2,
				),
			);
			assert.strictEqual((await tA.fetchRoomV2State())?.checkpointVersion, 2);
			assert.isAbove(await tA.deleteV2DeltasBefore(2), 0);
			assert.isUndefined(await tB.fetchV2Delta(1));
			unsubState();
			assert.deepStrictEqual(stateErrors, []);
			assert.include(states, 3);

			// ---- Control docs ----
			// Who's in charge of simming, its lease and the auto-play schedule.
			await tB.claimAuthority(b.uid, "B");
			await tB.publishBusy(
				Date.now() + 60_000,
				{ season: 2026, phase: 1 } as any,
				undefined,
				"runB",
			);
			// (Whether the device simming is still there, asked by the other one.)
			assert.isAbove((await tA.readRunBeat("runB"))!, Date.now() - 60_000);
			assert.isUndefined(await tA.readRunBeat("runC"));
			await tB.publishAutoPlay({
				enabled: true,
				nextRunAt: undefined,
				rules: [],
				scheduleRules: [{ kind: "x", label: undefined } as any],
			} as any);
			await tA.claimAuthority(a.uid, "A");
			await tA.publishBusy(0);
			const authority = (
				await getDocFromServer(
					doc(a.db, "leagues", code, "control", "authority"),
				)
			).data();
			assert.strictEqual(authority?.holderId, a.uid);

			// Draft ready-ups, revoking a teammate's device's ready.
			await tA.publishDraftReady({ untilPick: 3, draftKey: "2026-5", tid: 0 });
			await tB.publishDraftReady({ untilPick: 4, draftKey: "2026-5", tid: 0 }, [
				a.uid,
			]);
			const ready = await tA.fetchDraftReady();
			assert.isNull(ready?.[a.uid] ?? null);
			assert.strictEqual(ready?.[b.uid]?.untilPick, 4);

			// Draft step claims.
			assert.isTrue(await tA.claimDraftAdvance("2026-5", 1, 60_000, "runA"));
			assert.isFalse(await tB.claimDraftAdvance("2026-5", 1, 60_000, "runB"));
			assert.notInclude(String(tB.lastAdvanceClaimRejection), "error");
			await tA.completeDraftAdvance("2026-5", 1, "runA");
			assert.isTrue(await tB.claimDraftAdvance("2026-5", 2, 60_000, "runB"));
			await tB.releaseDraftAdvance("2026-5", 2, "runB");

			// The schedule-day fence: two devices sim slices of one day (each
			// live-sims its own game), and each marks its own slice done.
			const slice = (gids: number[], run: string) => ({
				id: `${run}-${gids.join()}`,
				stageKey: "2026-1",
				day: 5,
				gids,
				leaseMs: 90_000,
				run,
			});
			const played = (gids: number[], run: string) => ({
				stageKey: "2026-1",
				day: 5,
				gids,
				oldLeaseMs: 90_000,
				run,
			});
			assert.deepEqual(await tA.claimSimDay(slice([1], "runA")), {
				granted: true,
			});
			assert.deepEqual(await tB.claimSimDay(slice([2, 3], "runB")), {
				granted: true,
			});
			assert.deepInclude(await tB.claimSimDay(slice([1], "runB")), {
				granted: false,
				reason: "lease-held",
			});
			// A sim that failed hands its game back, and it's anybody's.
			await tB.releaseSimDay({
				id: "runB-2,3",
				stageKey: "2026-1",
				day: 5,
				run: "runB",
			});
			assert.deepEqual(await tA.claimSimDay(slice([3], "runA")), {
				granted: true,
			});
			assert.deepEqual(await tB.claimSimDay(slice([2], "runB")), {
				granted: true,
			});
			await tB.completeSimDay(played([2], "runB"));
			await tA.completeSimDay(played([1], "runA"));
			const fence = (
				await getDocFromServer(doc(a.db, "leagues", code, "control", "simDay"))
			).data();
			assert.sameMembers(
				fence?.completedGids ?? [],
				[1, 2],
				"each slice's completion lands, whoever holds the day",
			);
			assert.sameMembers(fence?.verifiedGids ?? [], [1, 2]);
			assert.deepEqual(
				fence?.slices.map(({ gids }: { gids: number[] }) => gids),
				[[3]],
				"and the game still being simmed stays its own",
			);

			// Its holder is there while its page beats (common/runBeat.ts), and once
			// nothing was heard of it for a while the game is anybody's.
			const beats = doc(a.db, "leagues", code, "control", "runBeats");
			const heardAt = async (run: string) =>
				(await getDocFromServer(beats)).data()?.beats[run].at.toMillis();
			const claimedAt = await heardAt("runA");
			const beat = async (of: typeof tA, run: string) => {
				const target = await of.runBeatTarget(60_000);
				const { url, init } = runBeatRequest({
					...target!,
					run,
					until: Infinity,
				});
				return (await fetch(url, init)).status;
			};
			assert.strictEqual(await beat(tA, "runA"), 200);
			assert.isAbove(await heardAt("runA"), claimedAt);
			assert.isNumber(await heardAt("runB"), "the other's line is left alone");
			const heldA = await tB.claimSimDay(slice([3], "runB"));
			assert.deepInclude(heldA, { granted: false, reason: "lease-held" });
			await m.fs.setDoc(
				beats,
				{
					holderId: a.uid,
					beats: { runA: { at: m.fs.Timestamp.fromMillis(claimedAt - 1e5) } },
				},
				{ merge: true },
			);
			// (Never from before its claim, though.)
			assert.deepInclude(await tB.claimSimDay(slice([3], "runB")), {
				granted: false,
				reason: "lease-held",
			});
			const simDay = doc(a.db, "leagues", code, "control", "simDay");
			await m.fs.setDoc(simDay, {
				...fence,
				holderId: a.uid,
				slices: fence!.slices.map((s: { at: number }) => ({
					...s,
					at: s.at - 80_000,
				})),
			});
			assert.deepEqual(await tB.claimSimDay(slice([3], "runB")), {
				granted: true,
				quiet: [{ holderId: a.uid, holderRun: "runA" }],
			});

			// Live chat, watchers, the FA board, trivia, the lottery reveal.
			const chat: number[] = [];
			const unsubChat = tA.subscribeLiveChat((m) => chat.push(m.length));
			const message = (id: string) =>
				({
					id,
					cursor: 1,
					at: Date.now(),
					tid: 0,
					abbrev: "BOS",
					text: id,
				}) as any;
			await tA.publishLiveChatMessage(message("m1"));
			await tB.publishLiveChatMessage(message("m2"));
			await tB.clearLiveChat();
			unsubChat();
			await tA.publishLiveWatch({ gids: [1], tid: 0, at: 1 });
			await tB.publishLiveWatch(null);
			await tA.publishFaBoard({ season: 2026, tid: 0, pids: [1], at: 1 });
			await tB.publishFaBoard(null);
			await tA.publishTriviaScores([]);
			await tB.publishTriviaScores([]);
			await tA.publishLotteryReveal({
				active: true,
				season: 2026,
				revealed: 0,
			});
			await tB.publishLotteryReveal({ active: false });

			// The one shared live broadcast (older builds) ...
			const bChunks = await tA.publishLiveBroadcastData(7, BIG);
			await tA.publishLiveBroadcast({
				active: true,
				gid: 7,
				startedAt: Date.now(),
				chunkCount: bChunks,
				cursor: 0,
			});
			assert.strictEqual(await tB.fetchLiveBroadcastData(bChunks), BIG);
			await tA.clearLiveBroadcast(bChunks);
			assert.isUndefined(await tB.fetchLiveBroadcastData(bChunks));

			// ... and a live game per doc, cleared by a mate who found it left
			// behind (sweepLiveGames).
			const seen: number[][] = [];
			const unsubGames = tB.subscribeLiveGames((metas) =>
				seen.push(metas.map((m) => m.gid)),
			);
			const gChunks = await tA.publishLiveGameData(8, "pbp");
			await tA.publishLiveGame(8, {
				active: true,
				startedAt: Date.now(),
				chunkCount: gChunks,
				cursor: 0,
			});
			assert.strictEqual(await tB.fetchLiveGameData(8, gChunks), "pbp");
			assert.strictEqual((await tB.fetchLiveGameFromServer(8)).meta?.gid, 8);
			await tB.clearLiveGame(8, gChunks);
			assert.isUndefined((await tA.fetchLiveGameFromServer(8)).meta);
			unsubGames();
			assert.isTrue(seen.some((gids) => gids.includes(8)));

			// Games live by the league's clock (clockLive.ts): the server's time,
			// each game's play-by-play for whoever watches, taken down once it's
			// over by whichever device is there.
			for (const t of [tA, tB]) {
				const time = await t.serverTime();
				assert.isDefined(time);
				assert.isAtLeast(time!.heardAt, time!.sentAt);
				assert.isBelow(Math.abs(time!.serverAt - Date.now()), 60_000);
			}
			const soon = Date.now() + 60_000;
			await tA.publishClockGame(21, BIG, soon);
			await tA.publishClockGame(22, "plays-22", soon + 60_000);
			assert.strictEqual(await tB.fetchClockGame(21), BIG);
			assert.strictEqual(await tB.fetchClockGame(22), "plays-22");
			assert.isUndefined(await tB.fetchClockGame(23));
			await tB.clearOldClockGames(soon + 1);
			assert.isUndefined(await tA.fetchClockGame(21));
			assert.strictEqual(await tA.fetchClockGame(22), "plays-22");
			await tA.clearOldClockGames(soon + 60_001);
			assert.isUndefined(await tB.fetchClockGame(22));

			// Phone messages waiting for a game to be over (lateNotices.ts): put
			// up by one device, sent and dropped by another.
			const notice = (id: string) => ({ id, notBefore: soon }) as any;
			await tA.parkNotice(notice("n1"));
			await tB.parkNotice(notice("n2"));
			assert.sameDeepMembers(await tB.fetchNotices(), [
				notice("n1"),
				notice("n2"),
			]);
			await tB.dropNotices(["n1"]);
			assert.deepStrictEqual(await tA.fetchNotices(), [notice("n2")]);

			// ---- Members (push registrations) ----
			await tA.registerMember(a.uid, { fcmToken: "ta", name: "A", tid: 0 });
			await tB.registerMember(b.uid, { fcmToken: "tb", name: "B", tid: 1 });
			await tB.setLiveHold(true, true);
			await tB.ping();
			assert.sameMembers(
				(await tA.readMembers()).map((m) => m.uid),
				[a.uid, b.uid],
			);

			// ---- Notifications ----
			await tB.publishNotification({
				title: "t",
				body: "b",
				targetTids: null,
				authorId: b.uid,
				authorName: "B",
			});

			// ---- The legacy change log, read on connect ----
			assert.isUndefined(await tA.fetchOldestEntrySeq());
			assert.deepStrictEqual(await tA.fetchRecentEntries(5), []);

			// ---- The league at a glance ----
			const glanceId = await m.glance.glanceIdOf(code);
			const glanceRef = doc(a.db, "glance", glanceId);
			// An older build's write (no format, as before formats were stamped)
			// is refused, there or not.
			assert.isTrue(
				await refused(
					m.fs.setDoc(glanceRef, { holderId: a.uid, pos: 10, json: "{}" }),
				),
			);
			assert.isTrue(
				await tA.publishGlance(glanceId, { v: 2, pos: 10, json: "{}" }),
			);
			assert.deepStrictEqual(await tB.glanceThere(glanceId), {
				v: 2,
				pos: 10,
			});
			assert.isFalse(
				await tB.publishGlance(glanceId, { v: 2, pos: 9, json: "{}" }),
			);
			// Kept level: not at the same place in the same format...
			assert.isFalse(
				await tB.publishGlance(glanceId, { v: 2, pos: 10, json: "{}" }, true),
			);
			// ...but the device that changed it writes over its own place.
			assert.isTrue(
				await tB.publishGlance(glanceId, { v: 2, pos: 10, json: "{}" }),
			);
			assert.isTrue(
				await tB.publishGlance(glanceId, { v: 2, pos: 11, json: "{}" }, true),
			);
			// A lower format, later on or not: refused by the transport, and by
			// the rules if written straight.
			assert.isFalse(
				await tA.publishGlance(glanceId, { v: 1, pos: 12, json: "{}" }),
			);
			// A newer format goes over it wherever it stands (a place is one
			// format's), and then the older one can't come back.
			assert.isTrue(
				await tA.publishGlance(glanceId, { v: 3, pos: 5, json: "{}" }, true),
			);
			assert.isFalse(
				await tB.publishGlance(glanceId, { v: 2, pos: 11, json: "{}" }),
			);
			assert.isTrue(
				await tB.publishGlance(glanceId, { v: 3, pos: 6, json: "{}" }, true),
			);
			assert.isTrue(
				await refused(
					m.fs.setDoc(glanceRef, {
						holderId: a.uid,
						v: 1,
						pos: 12,
						json: "{}",
					}),
				),
			);
			assert.isTrue(
				await refused(
					m.fs.setDoc(glanceRef, { holderId: a.uid, pos: 12, json: "{}" }),
				),
			);
			// Read by a widget that never signs in.
			const widget = await httpFetch(
				`http://${FIRESTORE_HOST}/v1/projects/${PROJECT_ID}/databases/(default)/documents/glance/${glanceId}`,
			);
			assert.strictEqual(widget.status, 200);

			// ---- Delete the league's cloud data (deleteRoom.ts) ----
			// Every member's registration goes with the room, not only the
			// deleting device's own.
			await m.deleteRoom.deleteSyncRoom(code);
			for (const sub of ["changes", "control", "members", "notifications"]) {
				const left = await getDocs(
					query(collection(a.db, "leagues", code, sub), limit(1)),
				);
				assert.isTrue(left.empty, `${sub} cleared`);
			}
			assert.isFalse(
				(await getDocFromServer(doc(a.db, "leagues", code))).exists(),
			);
			assert.isFalse(
				(await getDocFromServer(doc(a.db, "glance", glanceId))).exists(),
			);
		}, 120_000);

		test("a GM's alerts are theirs for as long as the team is", async () => {
			const code = roomCode();
			const room = await m.roomDoor.openRoom(code, config);
			const alerts = { picksAway: [5, 1], discordId: "123456789012345678" };
			const gm = async () => (await room.look())?.gms[3];
			await m.fs.setDoc(m.fs.doc(a.db, "leagues", code, "control", "v2state"), {
				holderId: a.uid,
				version: 0,
			});
			// (Before anybody has said whose team it is.)
			await room.putAlerts(3, "Ann", alerts);
			assert.deepEqual(await gm(), { name: "Ann", uid: a.uid, alerts });
			await room.takeTeam(3, "Anna");
			assert.deepEqual(await gm(), { name: "Anna", uid: a.uid, alerts });
			await room.freeTeam(3);
			assert.deepEqual(await gm(), { name: "" });
			await room.takeTeam(3, "Anna");
			assert.deepEqual(await gm(), { name: "Anna", uid: a.uid });
		});

		test("what the rules refuse", async () => {
			const {
				collection,
				deleteDoc,
				doc,
				getDoc,
				getDocs,
				limit,
				query,
				runTransaction,
				setDoc,
			} = m.fs;
			const code = roomCode();
			const tA = transportOn(code, a.uid);
			await tA.touchRoom("league-1");
			assert.isTrue(
				await tA.commitV2Version(
					{
						version: 0,
						authorId: a.uid,
						byName: "Host",
						at: Date.now(),
						action: "init",
					},
					0,
				),
			);
			for (const version of [1, 2]) {
				assert.isTrue(
					await tA.publishAndCommitV2Version(
						{
							version,
							authorId: a.uid,
							byName: "A",
							at: Date.now(),
							action: "edit",
						},
						`payload-${version}`,
						version - 1,
					),
				);
			}
			await tA.registerMember(a.uid, { fcmToken: "ta", name: "A", tid: 0 });
			await tA.claimAuthority(a.uid, "A");
			const s = stranger.db;
			const v2state = doc(s, "leagues", code, "control", "v2state");

			// Nobody can find rooms they weren't given the code to.
			assert.isTrue(
				await refused(getDocs(query(collection(s, "leagues"), limit(10)))),
				"listing rooms",
			);
			// Without signing in, nothing in a room at all.
			assert.isTrue(await refused(getDoc(doc(signedOut, "leagues", code))));
			assert.isTrue(
				await refused(
					getDoc(doc(signedOut, "leagues", code, "control", "v2state")),
				),
			);
			// The glance: read by id, never listed.
			assert.isTrue(
				await refused(getDocs(query(collection(s, "glance"), limit(10)))),
				"listing glances",
			);

			// The chain never goes backwards: not by a set, not by an update.
			assert.isTrue(
				await refused(
					runTransaction(s, async (tx) => {
						await tx.get(v2state);
						tx.set(v2state, {
							holderId: stranger.uid,
							version: 1,
							authorId: stranger.uid,
						});
					}),
				),
				"rewinding the version",
			);
			assert.isTrue(
				await refused(
					setDoc(
						v2state,
						{ holderId: stranger.uid, version: 0 },
						{ merge: true },
					),
				),
			);
			// Nor does it jump ahead, or step on with no change saved behind it:
			// every device would wait for versions that never come.
			const current = (await m.fs.getDocFromServer(v2state)).data()!.version;
			const pointerAt = (version: unknown) => ({
				holderId: stranger.uid,
				version,
				authorId: stranger.uid,
			});
			for (const version of [
				current + 1,
				current + 2,
				999_999_999,
				Number.MAX_SAFE_INTEGER,
				String(current + 1),
			]) {
				assert.isTrue(
					await refused(setDoc(v2state, pointerAt(version))),
					`the pointer put at ${version}`,
				);
			}
			// ... with the change of a version further on, either.
			assert.isTrue(
				await refused(
					runTransaction(s, async (tx) => {
						tx.set(
							doc(s, "leagues", code, "control", `v2delta_${current + 2}_0`),
							{ holderId: stranger.uid, version: current + 2, data: "x" },
						);
						tx.set(v2state, pointerAt(current + 2));
					}),
				),
				"a version skipped",
			);
			// And a room starts at its start.
			const newRoom = doc(s, "leagues", roomCode(), "control", "v2state");
			assert.isTrue(
				await refused(setDoc(newRoom, pointerAt(5))),
				"a room begun further on",
			);
			assert.isTrue(await refused(setDoc(newRoom, pointerAt(1))));
			assert.isFalse(await refused(setDoc(newRoom, pointerAt(0))));

			// A version pointer has to say which version it is.
			assert.isTrue(
				await refused(
					setDoc(v2state, { holderId: stranger.uid, checkpointVersion: 1 }),
				),
				"a pointer without a version",
			);

			// Nothing is written in someone else's name.
			assert.isTrue(
				await refused(
					setDoc(doc(s, "leagues", code, "control", "authority"), {
						holderId: a.uid,
						holderName: "A",
					}),
				),
				"sim authority handed to someone else",
			);
			assert.isTrue(
				await refused(
					setDoc(
						doc(s, "leagues", code, "control", "authority"),
						{ busyUntil: Date.now() + 1e6 },
						{ merge: true },
					),
				),
				"writing into the holder's authority doc",
			);
			assert.isTrue(
				await refused(
					setDoc(doc(s, "leagues", code, "members", a.uid), { fcmToken: "x" }),
				),
				"someone else's push registration",
			);
			assert.isTrue(
				await refused(
					setDoc(doc(s, "leagues", code, "notifications", "n1"), {
						authorId: a.uid,
						title: "x",
					}),
				),
				"a notification in someone else's name",
			);
			assert.isTrue(
				await refused(
					setDoc(doc(s, "leagues", code, "changes", "c1"), {
						authorId: a.uid,
					}),
				),
				"a change in someone else's name",
			);
			// The sim-day fence's completions are anyone's to add, but nothing
			// else of the claim is, and a completion is never taken back.
			const simDay = doc(s, "leagues", code, "control", "simDay");
			const tA2 = transportOn(code, a.uid);
			assert.deepEqual(
				await tA2.claimSimDay({
					id: "slice",
					stageKey: "2026-1",
					day: 5,
					gids: [1, 2],
					leaseMs: 90_000,
					run: "runA",
				}),
				{ granted: true },
			);
			await tA2.completeSimDay({
				stageKey: "2026-1",
				day: 5,
				gids: [1],
				oldLeaseMs: 90_000,
				run: "runA",
			});
			assert.isTrue(
				await refused(setDoc(simDay, { maxDay: 0, day: 0 }, { merge: true })),
				"rewinding the sim-day fence in the holder's name",
			);
			assert.isTrue(
				await refused(setDoc(simDay, { completedGids: [] }, { merge: true })),
				"taking a completion back",
			);
			assert.isTrue(
				await refused(setDoc(simDay, { completed: false }, { merge: true })),
				"unmarking the day",
			);
			assert.isTrue(
				await refused(
					setDoc(
						simDay,
						{ completedGids: [1, 2], holderRun: "mine" },
						{ merge: true },
					),
				),
				"a completion that also takes the claim",
			);
			// (Marking a game done alone is anyone's to do.)
			await setDoc(simDay, { completedGids: [1, 2] }, { merge: true });
			// (A sim of several days that came to nothing: begun again by its own
			// device, from the day it began on.)
			for (const day of [6, 7]) {
				assert.isTrue(
					(
						await tA2.claimSimDay({
							id: `slice${day}`,
							stageKey: "2026-1",
							day,
							gids: [day * 10],
							leaseMs: 90_000,
							run: "runA",
						})
					).granted,
				);
			}
			assert.deepEqual(
				await tA2.claimSimDay({
					id: "again",
					stageKey: "2026-1",
					day: 5,
					gids: [3],
					leaseMs: 90_000,
					run: "runB",
					goneRuns: ["runA"],
				}),
				{ granted: true },
			);
			// Stray paths the game never uses.
			assert.isTrue(
				await refused(setDoc(doc(s, "leagues", code, "other", "x"), { a: 1 })),
			);
			assert.isTrue(await refused(setDoc(doc(s, "elsewhere", "x"), { a: 1 })));
			// And the glance has to be what a glance is.
			assert.isTrue(
				await refused(
					setDoc(doc(s, "glance", "g"), {
						holderId: stranger.uid,
						json: "y".repeat(200_001),
					}),
				),
			);

			// A log sent (ui/util/sendLog.ts): read by its code, never listed or
			// written over, and nothing else put up there.
			const log = { at: 1, text: "3D log" };
			await setDoc(doc(s, "logs", "ABCD2345"), log);
			assert.isTrue((await getDoc(doc(a.db, "logs", "ABCD2345"))).exists());
			assert.isTrue(await refused(getDocs(m.fs.collection(s, "logs"))));
			assert.isTrue(await refused(setDoc(doc(s, "logs", "ABCD2345"), log)));
			assert.isTrue(await refused(setDoc(doc(s, "logs", "abc"), log)));
			assert.isTrue(
				await refused(setDoc(doc(s, "logs", "ABCD2346"), { ...log, x: 1 })),
			);
			assert.isTrue(
				await refused(
					setDoc(doc(s, "logs", "ABCD2347"), {
						at: 1,
						text: "y".repeat(900_000),
					}),
				),
			);
			await deleteDoc(doc(s, "logs", "ABCD2345"));

			// Sanity: what a mate legitimately does still works.
			await deleteDoc(doc(s, "leagues", code, "control", "authority"));
		}, 60_000);
	},
);
