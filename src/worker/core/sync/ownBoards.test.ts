import { afterAll, assert, beforeAll, beforeEach, test, vi } from "vitest";
import type { PartHere } from "../../../common/leaguePeople.ts";
import type { OwnBoards, SyncTransport } from "./types.ts";

// (Modules of their own, for what the page is told to be counted.)
const toUI = vi.fn(async (_name: string) => {});
let part: PartHere | undefined;
const load = async () => {
	vi.resetModules();
	vi.doMock("../../util/toUI.ts", async (original) => ({
		...(await original<object>()),
		toUI,
	}));
	vi.doMock("./partHere.ts", async (original) => ({
		...(await original<object>()),
		partHere: () => part,
		onlyWatches: () => part?.id === undefined,
	}));
	const { resetG } = await import("../../../test/helpers.ts");
	const { g } = await import("../../util/index.ts");
	return { resetG, g, ...(await import("./ownBoards.ts")) };
};
let modules: Awaited<ReturnType<typeof load>>;

const refreshes = () =>
	toUI.mock.calls.filter(([name]) => name === "realtimeUpdate").length;

// Each time a team's are asked for.
let asked: {
	tid: number;
	arrive: (boards: OwnBoards) => void;
	refuse: () => void;
}[];
const pids = () => modules.ownBoards()?.fa?.pids;
const known = () => modules.ownBoards()?.known;
const board = (...pids: number[]) => ({ fa: { pids } }) as OwnBoards;

beforeAll(async () => {
	modules = await load();
	modules.resetG();
});
beforeEach(() => {
	vi.useFakeTimers();
	asked = [];
	part = { id: "me", team: { tid: 3 } } as PartHere;
	modules.g.setWithoutSavingToDB("userTid", 3);
	modules.setupOwnBoards({
		subscribeOwnBoards: (
			tid: number,
			arrive: (boards: OwnBoards) => void,
			refuse: () => void,
		) => {
			asked.push({ tid, arrive, refuse });
			return () => {};
		},
	} as unknown as SyncTransport);
	toUI.mockClear();
});
afterAll(() => {
	modules.teardownOwnBoards();
	vi.useRealTimers();
	vi.doUnmock("../../util/toUI.ts");
	vi.doUnmock("./partHere.ts");
	vi.resetModules();
});

test("a team's boards aren't taken for empty ones before the room has said", () => {
	assert.strictEqual(known(), false);
	asked[0]!.arrive(board(5, 3));
	assert.strictEqual(known(), true);
	assert.deepEqual(pids(), [5, 3]);
	assert.strictEqual(refreshes(), 1);
	asked[0]!.arrive(board(5, 3));
	assert.strictEqual(refreshes(), 1);
	assert.strictEqual(asked.length, 1);
});

test("the page hears that there are none, too", () => {
	assert.strictEqual(known(), false);
	asked[0]!.arrive({});
	assert.strictEqual(known(), true);
	assert.strictEqual(refreshes(), 1);
});

test("a device the server doesn't know yet asks again by itself", () => {
	assert.strictEqual(known(), false);
	asked[0]!.refuse();
	assert.strictEqual(known(), false);
	vi.advanceTimersByTime(11_000);
	assert.strictEqual(asked.length, 2);
	asked[1]!.arrive(board(5));
	assert.strictEqual(refreshes(), 1);
	assert.deepEqual(pids(), [5]);
	vi.advanceTimersByTime(60_000);
	assert.strictEqual(asked.length, 2);
});

test("somebody else's stay unknown, until the team is this device's", () => {
	modules.g.setWithoutSavingToDB("userTid", 8);
	assert.strictEqual(known(), false);
	asked[0]!.refuse();
	vi.advanceTimersByTime(5_000);
	assert.strictEqual(known(), false);
	assert.strictEqual(asked.length, 1);
	part = { id: "me", team: { tid: 8 } } as PartHere;
	assert.strictEqual(known(), false);
	assert.strictEqual(asked.length, 2);
	asked[1]!.arrive(board(7));
	assert.deepEqual(pids(), [7]);

	// Off the team again: what was on it goes from the page.
	toUI.mockClear();
	asked[1]!.refuse();
	assert.strictEqual(refreshes(), 1);
	assert.isUndefined(pids());
	assert.strictEqual(known(), false);
});
