import { afterAll, assert, beforeAll, beforeEach, test, vi } from "vitest";
import { LEAGUE_DATABASE_VERSION } from "../../../common/constants.ts";
import type { OnlineCopy } from "../../../common/onlineLeague.ts";
import { makeSeededRandom } from "../../../common/random.ts";
import { createArenaLeague } from "../../../test/arena/runLeague.ts";
import { connectLeague, connectMeta, idb } from "../../db/index.ts";
import * as util from "../../util/index.ts";
import { getLeagueAgain, joinLeague, lookInLeague } from "./joinLeague.ts";
import { COPY_FORMAT, packLeague } from "./leagueCopy.ts";
import * as backend from "./loadSyncBackend.ts";
import { outbox } from "./outbox.ts";
import type { ChangesetEntry } from "./types.ts";

// GETTING A LEAGUE ONTO A DEVICE that had it before, or that opens its link
// long after its copy was made.

const importNode = (name: string) => import(/* @vite-ignore */ name);
const realRandom = Math.random;
const conditions = {} as any;
const HERE = 9961;
const CODE = "friends";
const link = { code: CODE };

// The room: its copy, and which of its changes are still there.
const there = {
	version: 0,
	kept: new Set<number>(),
	copy: undefined as OnlineCopy | undefined,
	pieces: [] as Uint8Array[],
	asked: 0,
};
// (What Firestore throws while it thinks the line is gone, so many times.)
let noAnswers = 0;
const overTheLine = () => {
	if (noAnswers > 0) {
		noAnswers -= 1;
		throw Object.assign(new Error("Failed to get document from server."), {
			code: "unavailable",
		});
	}
};
const lookedAt = async () => {
	overTheLine();
	return {
		about: { name: "Friends", season: 2026, phase: 0, teams: [] },
		gms: {},
		copy: there.copy,
		version: there.version,
		uid: "me",
		hasServer: false,
	};
};
const room = {
	uid: "me",
	look: lookedAt,
	readAbout: async () => ({
		name: "Friends",
		season: 2026,
		phase: 0,
		teams: [],
	}),
	takeTeam: async () => {},
	readCopy: async () => {
		overTheLine();
		return there.copy;
	},
	goesOnFrom: async (version: number) =>
		version >= there.version || there.kept.has(version + 1),
	readPiece: async (_generation: string, i: number) => {
		overTheLine();
		return there.pieces[i];
	},
	askForCopy: async () => {
		there.asked += 1;
	},
};
const toasts: string[] = [];
vi.spyOn(util, "logEvent").mockImplementation(async ({ text }) => {
	toasts.push(text!);
	return undefined;
});
vi.spyOn(backend, "loadSyncBackend").mockImplementation(
	async () => ({ openRoom: async () => room }) as any,
);

const copyAt = (version: number, changes: Partial<OnlineCopy> = {}) => {
	there.copy = {
		generation: `at${version}`,
		pieces: there.pieces.length,
		bytes: 1,
		version,
		since: 1,
		format: COPY_FORMAT,
		database: LEAGUE_DATABASE_VERSION,
		at: 0,
		...changes,
	};
};

const queue = async (id: string) => {
	await outbox.add(CODE, {
		id,
		authorId: "me",
		action: "main.reorderRosterDrag",
		changeset: { changes: [] },
	} as unknown as Omit<ChangesetEntry, "seq">);
	await outbox.stampSent(CODE, id, { version: 5, at: 1 });
	await outbox.addNotifications(CODE, id, ["news"]);
};

const attribute = async (lid: number, key: string) => {
	const db = await connectLeague(lid);
	const row = await db.get("gameAttributes", key as any);
	db.close();
	return row?.value;
};

beforeAll(async () => {
	await importNode("fake-indexeddb/auto");
	Math.random = makeSeededRandom(31);
	(idb as any).league = undefined;
	(idb as any).meta = await connectMeta();
	await createArenaLeague(HERE);
	await idb.cache.flush();
	there.pieces = await packLeague(idb.league);
	await idb.meta.put("leagues", { lid: HERE, name: "Friends" } as any);
}, 120_000);

afterAll(() => {
	vi.restoreAllMocks();
	Math.random = realRandom;
});

beforeEach(() => {
	there.version = 40;
	there.kept = new Set([38, 39, 40]);
	there.asked = 0;
	copyAt(37);
});

test("a copy is one to start from while the changes after it are there", async () => {
	assert.strictEqual((await lookInLeague(link))!.download, "yes");
	copyAt(40);
	assert.strictEqual((await lookInLeague(link))!.download, "yes");
	assert.strictEqual(there.asked, 0);

	// (Made long ago: what came after it isn't kept any more.)
	copyAt(20);
	assert.strictEqual((await lookInLeague(link))!.download, "none");
	assert.strictEqual(there.asked, 0);
	assert.strictEqual(
		(await lookInLeague({ ...link, ask: true }))!.download,
		"none",
	);
	assert.strictEqual(there.asked, 1);
	let error: Error | undefined;
	try {
		await getLeagueAgain(link, conditions);
	} catch (error_) {
		error = error_ as Error;
	}
	assert.strictEqual(error?.message, "There's nothing to download yet.");
});

test("what was waiting to go up from the league as it was here doesn't go up from the new copy", async () => {
	await queue("one");
	await queue("two~1");
	await queue("two");
	await outbox.add("elsewhere", { id: "other" } as any);
	toasts.length = 0;

	const lid = await getLeagueAgain(link, conditions);
	assert.notStrictEqual(lid, HERE);
	assert.strictEqual(await attribute(lid, "syncV2AppliedVersion"), 37);
	assert.strictEqual(await attribute(lid, "syncV2Room"), CODE);
	assert.strictEqual(await outbox.count(CODE), 0);
	assert.deepEqual(await outbox.pending(CODE), []);
	assert.isUndefined(await outbox.takeNotifications("one"));
	assert.strictEqual(await outbox.count("elsewhere"), 1);
	assert.deepEqual(toasts, [
		"The last 2 changes you made on this device may not have reached the league.",
	]);
});

test("nor from the league deleted here and joined again", async () => {
	await queue("three");
	const joined = await joinLeague(
		{ ...link, tid: 4, name: "Ann", again: false },
		conditions,
	);
	assert.isTrue("lid" in joined);
	assert.strictEqual(
		await attribute((joined as { lid: number }).lid, "userTid"),
		4,
	);
	assert.strictEqual(await outbox.count(CODE), 0);
});

test("a line that goes away for a moment doesn't stop a download", async () => {
	noAnswers = 3;
	const { lid } = (await joinLeague(
		{ ...link, tid: 3, name: "Ann" } as any,
		conditions,
	)) as { lid: number };
	assert.strictEqual(noAnswers, 0);
	assert.strictEqual(await attribute(lid, "userTid"), 3);
});

test("with no answer at all, it says so in plain words", async () => {
	noAnswers = 1;
	let error: Error | undefined;
	try {
		await lookInLeague(link);
	} catch (error_) {
		error = error_ as Error;
	}
	assert.strictEqual(
		error?.message,
		"Couldn't reach the league. Check your connection and try again.",
	);
});
