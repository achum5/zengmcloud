import { afterAll, assert, beforeAll, test } from "vitest";
import { makeSeededRandom } from "../../common/random.ts";
import { PLAYER } from "../../common/constants.ts";
import { createArenaLeague } from "../../test/arena/runLeague.ts";
import api from "../api/index.ts";
import { captureChangeset } from "../core/sync/changeset.ts";
import { player } from "../core/index.ts";
import { g, helpers } from "../util/index.ts";
import { changeTracker } from "./changeTracker.ts";
import { Cache, idb } from "./index.ts";

// WHAT A SHARED LEAGUE'S OTHER DEVICES GET of the changes made to its whole
// history: an award renamed, the voting behind old winners, filed recaps
// cleared. They were written straight to the database, past the cache, so
// nobody else ever got them (12-31).

const importNode = (name: string) => import(/* @vite-ignore */ name);
const realRandom = Math.random;
let pid: number;

beforeAll(async () => {
	await importNode("fake-indexeddb/auto");
	Math.random = makeSeededRandom(31);
	(idb as any).league = undefined;
	await createArenaLeague(9972);

	// A season long over, its award on a man who has retired since, and its
	// games with recaps on them: none of it in the cache.
	const season = g.get("season") - 3;
	const { winner, ...mvp } = {
		...g.get("awards")[0]!,
		winner: undefined as any,
	};
	void winner;
	const p = (await idb.cache.players.indexGetAll("playersByTid", 5))[0]!;
	pid = p.pid;
	p.awards = [
		{
			season,
			name: mvp.name,
			shortName: mvp.shortName,
			index: 0,
			rank: 1,
		} as any,
	];
	await player.retire(p, {} as any);
	assert.strictEqual(p.tid, PLAYER.RETIRED);
	await idb.cache.players.put(p);
	await idb.cache.awards.put({
		season,
		awards: [{ ...mvp, winner: [{ pid, tid: 5 }] }],
	} as any);
	for (const gid of [1, 2, 3]) {
		await idb.cache.games.put({
			gid,
			season,
			day: gid,
			teams: [],
			won: { tid: 0 },
			lost: { tid: 1 },
			...(gid < 3 ? { note: "filed", noteBool: 1 } : {}),
			...(gid === 2 ? { dayNote: "filed", dayNoteBool: 1 } : {}),
		} as any);
	}
	await idb.cache.flush();
	idb.cache.stopAutoFlush();
	idb.cache = new Cache();
	await idb.cache.fill();
	changeTracker.enable();
	changeTracker.reset();
}, 120_000);

afterAll(() => {
	Math.random = realRandom;
	changeTracker.disable();
	changeTracker.reset();
});

const sentBy = async (call: () => Promise<unknown>) => {
	await changeTracker.runCaptured(call);
	return (await captureChangeset()).changes as any[];
};

test("an award renamed, in every season played", async () => {
	assert.isUndefined((await idb.cache.players.getAllByKey())[pid]);
	const awards = helpers.deepCopy(g.get("awards"));
	awards[0]!.name = "The Best";
	awards[0]!.shortName = "BEST";
	const sent = await sentBy(() => api.awardSettings.save(awards));

	const season = sent.find((change) => change.store === "awards")!;
	assert.strictEqual(season.value.awards[0].name, "The Best");
	const p = sent.find((change) => change.store === "players")!;
	assert.strictEqual(p.id, pid);
	assert.strictEqual(p.value.awards[0].shortName, "BEST");
	// What changed about him, not his whole career.
	assert.deepEqual(
		new Set(p.paths.map(([field]: any) => field)),
		new Set(["awards"]),
	);

	// And saved here, like anything else.
	await idb.cache.flush();
	const stored = await idb.league.get("players", pid);
	assert.strictEqual((stored!.awards[0] as any).name, "The Best");
});

test("filed recaps cleared", async () => {
	const sent = await sentBy(() => api.toolsMenu.clearFiledRecaps());
	assert.deepEqual(
		sent.map(({ store, id, value }) => [store, id, value.note, value.dayNote]),
		[
			["games", 1, undefined, undefined],
			["games", 2, undefined, undefined],
		],
	);
});
