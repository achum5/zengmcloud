import { afterAll, assert, beforeAll, beforeEach, test, vi } from "vitest";
import { PHASE, PLAYER } from "../../../common/constants.ts";
import { makeSeededRandom } from "../../../common/random.ts";
import { createArenaLeague } from "../../../test/arena/runLeague.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import { freeAgents, player } from "../index.ts";
import { boardEntry, setupFaBoard, teardownFaBoard } from "./faBoard.ts";
import type { FaBoardEntry, SyncTransport } from "./types.ts";

// THE DAY SETTLES THE BOARDS THE ROOM HAS NOW, whatever the listener on this
// device last said: nothing yet, on one that has only just loaded, or how they
// were a while ago, on one whose updates have gone quiet.

const importNode = (name: string) => import(/* @vite-ignore */ name);
const realRandom = Math.random;

type Boards = Record<string, FaBoardEntry | null>;
let room: Boards | undefined;
let hear: (boards: Boards | undefined) => void;
const TID = 3;

beforeAll(async () => {
	await importNode("fake-indexeddb/auto");
	Math.random = makeSeededRandom(12);
	(idb as any).league = undefined;
	await createArenaLeague(9993);
	g.setWithoutSavingToDB("phase", PHASE.FREE_AGENCY);
	g.setWithoutSavingToDB("daysLeft", 20);
	g.setWithoutSavingToDB("userTids", [0, TID]);
	g.setWithoutSavingToDB("salaryCapType", "none");
}, 120_000);

afterAll(() => {
	teardownFaBoard();
	Math.random = realRandom;
});

beforeEach(() => {
	room = {};
	setupFaBoard({
		clientId: "here",
		subscribeFaBoard: (onChange: typeof hear) => {
			hear = onChange;
			return () => {};
		},
		fetchFaBoards: async () => {
			if (!room) {
				throw new Error("timeout");
			}
			return room;
		},
	} as unknown as SyncTransport);
});

// Free agents the team could sign, the best first.
const wanted = async () => {
	const players = await idb.cache.players.indexGetAll(
		"playersByTid",
		PLAYER.FREE_AGENT,
	);
	players.sort((a, b) => b.value - a.value);
	const pids: number[] = [];
	for (const p of players) {
		if ((await player.moodInfo(p, TID)).willing) {
			pids.push(p.pid);
		}
	}
	return pids;
};
const board = (pid: number, at: number) => ({
	...boardEntry({ pids: [pid] }, { tid: TID, name: "" })!,
	at,
});
const teamOf = async (pid: number) => (await idb.cache.players.get(pid))!.tid;

test("a device that hasn't heard yet", async () => {
	const [pid] = await wanted();
	room = { phone: board(pid!, 1) };
	const daysLeft = g.get("daysLeft");
	await freeAgents.play(1, {});
	assert.strictEqual(await teamOf(pid!), TID);
	assert.strictEqual(g.get("daysLeft"), daysLeft - 1);
}, 60_000);

test("one that heard before the team changed its board", async () => {
	const [before, now] = await wanted();
	hear({ phone: board(before!, 1) });
	room = { phone: board(now!, 2) };
	await freeAgents.play(1, {});
	assert.strictEqual(await teamOf(now!), TID);
	assert.notStrictEqual(await teamOf(before!), TID);
}, 60_000);

test("its own board, still on its way up", async () => {
	const [pid] = await wanted();
	hear({ here: board(pid!, 1) });
	await freeAgents.play(1, {});
	assert.strictEqual(await teamOf(pid!), TID);
}, 60_000);

test("no answer: the day waits, and nobody is signed", async () => {
	const [pid] = await wanted();
	hear({ phone: board(pid!, 1) });
	room = undefined;
	const daysLeft = g.get("daysLeft");
	const put = vi.spyOn(idb.cache.players, "put");
	await freeAgents.play(5, {});
	assert.strictEqual(g.get("daysLeft"), daysLeft);
	assert.strictEqual(put.mock.calls.length, 0);
	put.mockRestore();

	// And is played the next time it is asked for.
	room = { phone: board(pid!, 1) };
	await freeAgents.play(1, {});
	assert.strictEqual(g.get("daysLeft"), daysLeft - 1);
	assert.strictEqual(await teamOf(pid!), TID);
}, 60_000);
