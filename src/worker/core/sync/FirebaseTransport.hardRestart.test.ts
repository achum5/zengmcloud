import { assert, beforeEach, describe, test, vi } from "vitest";

// A model of the SDK's provider: getFirestore() hands back the registered
// instance for the app until terminate() is CALLED on it, at which point the
// registration is dropped synchronously and the instance refuses further use.
// This is the exact contract hardRestart() leans on, so the model has to match
// it or the test proves nothing.
type FakeDb = { id: number; terminated: boolean };

let registered: FakeDb | undefined;
let nextId = 1;
const terminateCalls: FakeDb[] = [];

vi.mock("firebase/firestore", () => ({
	getFirestore: () => {
		registered ??= { id: nextId++, terminated: false };
		return registered;
	},
	terminate: (db: FakeDb) => {
		terminateCalls.push(db);
		if (registered === db) {
			registered = undefined;
		}
		db.terminated = true;
		// Mirrors a wedged client: the promise never settles.
		return new Promise<void>(() => {});
	},
	collection: (db: FakeDb, ...path: string[]) => ({ db, path }),
	doc: (at: FakeDb | { db: FakeDb; path: string[] }, ...rest: string[]) => {
		const [db, path] =
			"path" in at
				? [at.db, [...at.path, ...(rest.length > 0 ? rest : ["new-id"])]]
				: [at, rest];
		if (db.terminated) {
			throw new Error(
				"FirebaseError: [code=failed-precondition]: The client has already been terminated.",
			);
		}
		return { db, firestore: db, path: path.join("/") };
	},
	onSnapshot: () => () => {},
	// Everything else the module imports but this test never reaches
	addDoc: vi.fn(),
	setDoc: (ref: { db: FakeDb; path: string }, data: any) =>
		send(ref.db, ref.path, data),
	getDoc: vi.fn(),
	getDocFromServer: vi.fn(),
	getCountFromServer: vi.fn(),
	disableNetwork: vi.fn(),
	enableNetwork: vi.fn(),
	getDocsFromServer: vi.fn(),
	deleteDoc: vi.fn(),
	limit: vi.fn(),
	query: vi.fn(),
	orderBy: vi.fn(),
	// (One whose line is down never answers, terminated or not.)
	runTransaction: () => new Promise(() => {}),
	startAfter: vi.fn(),
	where: vi.fn(),
	Timestamp: { now: () => ({ toMillis: () => Date.now() }) },
	serverTimestamp: vi.fn(),
}));

vi.mock("./firebaseApp.ts", () => ({
	getFirebaseApp: () => ({ name: "test-app" }),
}));

vi.mock("./debugLog.ts", () => ({
	syncDebugLog: vi.fn(),
}));

// What the room has been told, and by which client. One whose line is down
// answers nothing, and when it is terminated never will.
let told: { by: number; path: string; data: any }[] = [];
const lineDown = new Set<number>();
let taken = new Set<string>();
let there: any;
const send = (db: FakeDb, path: string, data: any) => {
	if (lineDown.has(db.id)) {
		return new Promise<void>(() => {});
	}
	if (path.includes("/notifications/")) {
		if (taken.has(path)) {
			return Promise.reject(
				Object.assign(new Error("denied"), { code: "permission-denied" }),
			);
		}
		taken.add(path);
	}
	told.push({ by: db.id, path, data });
	return Promise.resolve();
};

vi.mock("./askCloud.ts", () => ({
	askCloud: async () => ({ data: () => there }),
}));

const { FirebaseTransport } = await import("./FirebaseTransport.ts");

describe("hardRestart", () => {
	beforeEach(() => {
		registered = undefined;
		nextId = 1;
		terminateCalls.length = 0;
		told = [];
		taken = new Set();
		lineDown.clear();
		there = undefined;
	});

	// 12-28, a test league: the button stayed gray and the draft waited for a GM
	// who had tapped Ready.
	test("what was said on the old client is said again on the new one, in order, and answered", async () => {
		const transport = new FirebaseTransport("room", "client-A");
		lineDown.add(1);
		const answered: string[] = [];
		const ready = transport
			.publishDraftReady({ untilPick: 30 } as any)
			.then(() => answered.push("ready"));
		const chat = transport
			.publishLiveChatMessage({ id: "m1" } as any)
			.then(() => answered.push("chat"));
		await Promise.resolve();
		assert.deepStrictEqual(told, []);

		// (The first new client's line is no better.)
		lineDown.add(2);
		await transport.hardRestart();
		await transport.hardRestart();
		await Promise.all([ready, chat]);
		assert.deepStrictEqual(answered, ["ready", "chat"]);
		assert.deepStrictEqual(
			told.map(({ by, path }) => [by, path]),
			[
				[3, "leagues/room/control/draftReady"],
				[3, "leagues/room/control/liveChat"],
			],
		);

		await transport.hardRestart();
		assert.lengthOf(told, 2, "once answered, never again");
	});

	test("what was asked of the old client is answered: it didn't get through", async () => {
		const transport = new FirebaseTransport("room", "client-A");
		const asked = transport
			.claimSimDay({ day: 5, gids: [1] } as any)
			.then(() => "answered")
			.catch((error) => error.code);
		await transport.hardRestart();
		assert.strictEqual(await asked, "cancelled");
	});

	test("news sent twice is told once, by whoever was first", async () => {
		const transport = new FirebaseTransport("room", "client-A");
		const news = { title: "t", body: "b", authorName: "A", onceId: "day-5" };
		const place = "leagues/room/notifications/day-5";
		const sent = async (first: string | undefined) => {
			taken = new Set();
			lineDown.add((transport as any).db.id);
			const mine = transport.publishNotification({
				...news,
				authorId: "client-A",
			} as any);
			if (first !== undefined) {
				taken.add(place);
				there = { authorId: first };
			}
			await transport.hardRestart();
			return mine;
		};
		assert.isTrue(await sent(undefined));
		assert.isTrue(await sent("client-A"), "it had got there after all");
		assert.isFalse(await sent("client-B"));
		// Refused the only time it was sent: somebody else's.
		assert.isFalse(
			await transport.publishNotification({
				...news,
				authorId: "client-A",
			} as any),
		);
	});

	test("hands the transport a client that is not the one it terminated", async () => {
		const transport = new FirebaseTransport("room", "client-A");
		const before = (transport as any).db as FakeDb;
		assert.strictEqual(before.id, 1);

		await transport.hardRestart();

		const after = (transport as any).db as FakeDb;
		assert.notStrictEqual(
			after,
			before,
			"the whole point of a hard restart is a NEW client",
		);
		assert.strictEqual(after.terminated, false);
		assert.strictEqual(before.terminated, true);
		assert.deepStrictEqual(
			terminateCalls.map((db) => db.id),
			[1],
			"exactly the old client is terminated",
		);
	});

	test("reads issued straight after the restart go to the live client", async () => {
		const transport = new FirebaseTransport("room", "client-A");
		await transport.hardRestart();

		// The first thing the engine does after a restart is put its listeners
		// back and read the pointer. With the old deferral, this is the read that
		// died with "The client has already been terminated".
		const { doc } = await import("firebase/firestore");
		assert.doesNotThrow(() =>
			doc((transport as any).db, "leagues", "room", "control", "v2state"),
		);

		// And the microtask queue draining afterwards must not change the answer
		await Promise.resolve();
		await Promise.resolve();
		assert.strictEqual(((transport as any).db as FakeDb).terminated, false);
	});

	test("a second restart in a row still produces a fresh client", async () => {
		const transport = new FirebaseTransport("room", "client-A");
		await transport.hardRestart();
		await transport.hardRestart();

		const db = (transport as any).db as FakeDb;
		assert.strictEqual(db.id, 3);
		assert.strictEqual(db.terminated, false);
		assert.deepStrictEqual(
			terminateCalls.map((x) => x.id),
			[1, 2],
		);
	});

	test("rebinds every tracked listener onto the new client", async () => {
		const transport = new FirebaseTransport("room", "client-A");
		const seen: FakeDb[] = [];
		(transport as any).tracked(() => {
			seen.push((transport as any).db);
			return () => {};
		});
		assert.strictEqual(seen.length, 1);

		await transport.hardRestart();

		assert.strictEqual(seen.length, 2, "the creator ran again");
		assert.notStrictEqual(seen[1], seen[0]);
		assert.strictEqual(seen[1], (transport as any).db);
		assert.strictEqual(seen[1]!.terminated, false);
	});
});

// enableNetwork waits in the SDK's one-at-a-time queue, behind whatever has
// jammed it - a commit hung on a dead socket. Awaited with no deadline, it
// never came back, and the engine's whole recovery waited on it (field
// capture, 2026-11-27).
const firestore = await import("firebase/firestore");

describe("cycleNetwork", () => {
	beforeEach(() => {
		registered = undefined;
		vi.mocked(firestore.disableNetwork).mockReset();
		vi.mocked(firestore.enableNetwork).mockReset();
	});

	test("gives up on a client that will not come back on", async () => {
		vi.useFakeTimers();
		try {
			vi.mocked(firestore.disableNetwork).mockReturnValue(
				new Promise<void>(() => {}),
			);
			vi.mocked(firestore.enableNetwork).mockReturnValue(
				new Promise<void>(() => {}),
			);
			const transport = new FirebaseTransport("room", "client-A");
			const outcome = transport.cycleNetwork().then(
				() => "finished",
				() => "gave up",
			);
			await vi.advanceTimersByTimeAsync(10_000);
			assert.strictEqual(await outcome, "gave up");
		} finally {
			vi.useRealTimers();
		}
	});

	test("a client that comes back on finishes the cycle", async () => {
		vi.useFakeTimers();
		try {
			vi.mocked(firestore.disableNetwork).mockResolvedValue(undefined);
			vi.mocked(firestore.enableNetwork).mockResolvedValue(undefined);
			const transport = new FirebaseTransport("room", "client-A");
			const outcome = transport.cycleNetwork().then(
				() => "finished",
				() => "gave up",
			);
			await vi.advanceTimersByTimeAsync(10_000);
			assert.strictEqual(await outcome, "finished");
			assert.strictEqual(
				vi.mocked(firestore.enableNetwork).mock.calls.length,
				1,
			);
		} finally {
			vi.useRealTimers();
		}
	});
});
