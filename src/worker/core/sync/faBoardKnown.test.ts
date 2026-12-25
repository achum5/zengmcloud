import { afterAll, assert, beforeAll, beforeEach, test, vi } from "vitest";
import { PHASE } from "../../../common/constants.ts";
import type { FaBoardEntry, SyncTransport } from "./types.ts";

// (Modules of its own, for what the page is told to be counted.)
const toUI = vi.fn(async (_name: string) => {});
const load = async () => {
	vi.resetModules();
	vi.doMock("../../util/toUI.ts", async (original) => ({
		...(await original<object>()),
		toUI,
	}));
	const { resetG } = await import("../../../test/helpers.ts");
	const { g } = await import("../../util/index.ts");
	return { resetG, g, ...(await import("./faBoard.ts")) };
};
let modules: Awaited<ReturnType<typeof load>>;

const refreshes = () =>
	toUI.mock.calls.filter(([name]) => name === "realtimeUpdate").length;

type Boards = Record<string, FaBoardEntry | null> | undefined;
let arrive: (boards: Boards) => void;
const connect = () => {
	modules.setupFaBoard({
		subscribeFaBoard: (onChange: typeof arrive) => {
			arrive = onChange;
			return () => {};
		},
	} as unknown as SyncTransport);
	toUI.mockClear();
};

const board = (tid: number, pids: number[], at = 1): FaBoardEntry => ({
	season: modules.g.get("season"),
	tid,
	pids,
	at,
	name: "",
});

beforeAll(async () => {
	modules = await load();
	const { g, resetG } = modules;
	resetG();
	g.setWithoutSavingToDB("phase", PHASE.FREE_AGENCY);
	g.setWithoutSavingToDB("userTids", [0, 1]);
	g.setWithoutSavingToDB("userTid", 0);
});
beforeEach(connect);
afterAll(() => {
	modules.teardownFaBoard();
	vi.doUnmock("../../util/toUI.ts");
	vi.resetModules();
});

test("a board isn't taken for an empty one before the room has said", () => {
	assert.strictEqual(modules.faBoardKnown(), false);
	arrive({ me: board(0, [5, 3]) });
	assert.strictEqual(modules.faBoardKnown(), true);
	assert.deepEqual(modules.getMyFaBoard()?.pids, [5, 3]);
	assert.strictEqual(refreshes(), 1);
});

test("the page hears that there is none, too", () => {
	arrive(undefined);
	assert.strictEqual(modules.faBoardKnown(), true);
	assert.strictEqual(modules.getMyFaBoard(), undefined);
	assert.strictEqual(refreshes(), 1);
});

test("the page is told of its own team's board only", () => {
	arrive({ me: board(0, [5]) });
	arrive({ me: board(0, [5]), other: board(1, [7]) });
	assert.strictEqual(refreshes(), 1);
	arrive({
		me: board(0, [5]),
		other: board(1, [7]),
		phone: board(0, [5, 7], 2),
	});
	assert.strictEqual(refreshes(), 2);
	assert.deepEqual(modules.getMyFaBoard()?.pids, [5, 7]);
});

test("another connection starts from not knowing", () => {
	arrive({ me: board(0, [5]) });
	connect();
	assert.strictEqual(modules.faBoardKnown(), false);
});
