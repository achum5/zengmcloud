import { afterAll, assert, beforeAll, test, vi } from "vitest";
import type { MpRoom, OnlineCopy } from "../../../common/onlineLeague.ts";
import { roomNow } from "../../../common/roomClock.ts";
import { makeSeededRandom } from "../../../common/random.ts";
import { createArenaLeague } from "../../../test/arena/runLeague.ts";
import { connectMeta, idb } from "../../db/index.ts";
import * as util from "../../util/index.ts";
import { setSyncEngine } from "./engineHolder.ts";
import { keepRoom, stopKeepingRoom } from "./roomKeeper.ts";
import * as backend from "./loadSyncBackend.ts";
import type { SyncTransport } from "./types.ts";
import { SyncEngineV2 } from "./v2/engine.ts";
import { APPLIED_VERSION_KEY } from "./v2/protocol.ts";

// A LEAGUE'S COPY WHEN SOMEBODY ASKS FOR ONE, in a room of the game's own
// project, where none is made otherwise.

const importNode = (name: string) => import(/* @vite-ignore */ name);
const realRandom = Math.random;

const there = {
	copy: undefined as OnlineCopy | undefined,
	turns: 0,
	turnTaken: false,
	made: [] as number[],
	want: (_at: number) => {},
};
const room = {
	uid: "me",
	readCopy: async () => there.copy,
	onGms: () => () => {},
	onDiscord: () => () => {},
	onCopyWanted: (wanted: (at: number) => void) => {
		there.want = wanted;
		return () => {};
	},
	sayHere: async () => {},
	readSeen: async () => ({}),
	readAbout: async () => undefined,
	writeAbout: async () => {},
	takeCopyTurn: async () => {
		there.turns += 1;
		return !there.turnTaken;
	},
	endCopyTurn: async () => {},
	writePiece: async () => {},
	deletePieces: async () => {},
	putCopy: async (copy: OnlineCopy) => {
		const before = there.copy;
		there.copy = copy;
		there.made.push(copy.version);
		return { put: true, before };
	},
};

const is = { behind: false, gone: false };
let tell = () => {};
const engine = new SyncEngineV2({ clientId: "me" } as SyncTransport);
Object.assign(engine, {
	isCaughtUp: () => !is.behind,
	isTooFarBehind: () => is.gone,
	whenTooFarBehind: (then: () => void) => {
		tell = then;
	},
	pendingUploadCount: async () => 0,
	getCatchUpDiagnostics: () => ({ maxSeq: 50 }),
});

let mpRoom: MpRoom | undefined;
let went: string | undefined;

// (Connected again: what it does every minute, it does now.)
const tick = async () => {
	await keepRoom("friends");
	await new Promise((resolve) => {
		setTimeout(resolve, 400);
	});
};

beforeAll(async () => {
	await importNode("fake-indexeddb/auto");
	Math.random = makeSeededRandom(31);
	(idb as any).league = undefined;
	(idb as any).meta = await connectMeta();
	await createArenaLeague(9861);
	await idb.league.put("gameAttributes", {
		key: APPLIED_VERSION_KEY,
		value: 50,
	} as any);
	await idb.cache.flush();
	await idb.meta.put("leagues", { lid: 9861, name: "Friends" } as any);
	vi.spyOn(backend, "loadSyncBackend").mockImplementation(
		async () => ({ openRoom: async () => room }) as any,
	);
	vi.spyOn(util, "toUI").mockImplementation((async (
		name: string,
		args: any[],
	) => {
		if (name === "updateLocal" && "mpRoom" in args[0]) {
			({ mpRoom } = args[0]);
		} else if (name === "realtimeUpdate" && args[1] !== undefined) {
			went = args[1];
		}
	}) as any);
	setSyncEngine(engine);
}, 120_000);

afterAll(() => {
	stopKeepingRoom();
	setSyncEngine(undefined);
	vi.restoreAllMocks();
	Math.random = realRandom;
});

test("one is made when it's asked for, by a device that has the whole league", async () => {
	await tick();
	assert.strictEqual(there.turns, 0, "nobody asked");

	// (This one is behind itself: it leaves the turn to the others.)
	is.behind = true;
	const at = roomNow();
	there.want(at);
	await tick();
	assert.strictEqual(there.turns, 0);

	// Somebody else's turn, who went away in the middle of it: it's still due.
	is.behind = false;
	there.turnTaken = true;
	await tick();
	assert.strictEqual(there.turns, 1);
	assert.deepEqual(there.made, []);
	there.turnTaken = false;
	await tick();
	await vi.waitFor(() => {
		assert.deepEqual(there.made, [50]);
	});
	assert.isAtLeast(there.copy!.at, at);

	await tick();
	assert.deepEqual(there.made, [50]);
});

test("one made by an older version of the game is made again", async () => {
	there.copy = { ...there.copy!, database: 1 };
	// (A new version of the game is a new start of it.)
	stopKeepingRoom();
	await tick();
	assert.deepEqual(there.made, [50], "nobody ever asked, as far as it knows");
	there.want(there.copy.at - 1000);
	await tick();
	await vi.waitFor(() => {
		assert.deepEqual(there.made, [50, 50]);
	});
});

test("a device whose next change is gone gets the league again", async () => {
	assert.isFalse(mpRoom!.tooFarBehind);
	assert.isUndefined(went);
	is.behind = true;
	is.gone = true;
	tell();
	await vi.waitFor(() => {
		assert.isTrue(mpRoom!.tooFarBehind);
	});
	assert.match(went!, /\/multiplayer$/);
});
