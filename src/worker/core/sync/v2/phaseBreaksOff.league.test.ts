import { afterAll, assert, beforeAll, test, vi } from "vitest";
import { PHASE } from "../../../../common/constants.ts";
import { makeSeededRandom } from "../../../../common/random.ts";
import { createArenaLeague } from "../../../../test/arena/runLeague.ts";
import { differences, dump } from "../../../../test/twoDevices.ts";
import { changeTracker } from "../../../db/changeTracker.ts";
import { idb } from "../../../db/index.ts";
import { g } from "../../../util/index.ts";
import { phase } from "../../index.ts";
import { afterAction } from "../afterAction.ts";
import { setAfterActionHook } from "../afterActionHook.ts";
import { setSyncEngine } from "../engineHolder.ts";
import type { SyncTransport } from "../types.ts";
import { SyncEngineV2 } from "./engine.ts";

// A PHASE CHANGE THAT BREAKS OFF WITH AN ERROR ON THE WAY - the names file didn't load, the app ran out of memory. In a shared league the half of
// it that was done went up with whatever was sent next, and every device had a
// league between two phases. It is dropped: the league is as it was, and the
// next try does all of it.

const importNode = (name: string) => import(/* @vite-ignore */ name);
const realRandom = Math.random;

let engine: SyncEngineV2;
// What went in line for the room, by its label.
let queued: () => string[];

beforeAll(async () => {
	await importNode("fake-indexeddb/auto");
	Math.random = makeSeededRandom(31);
	(idb as any).league = undefined;
	await createArenaLeague(9991);
	await idb.cache.flush();

	// (Nobody answers: what is queued stays in line.)
	engine = new SyncEngineV2({ clientId: "A" } as SyncTransport);
	const send = vi.spyOn(engine, "onLocalChangeset");
	queued = () => send.mock.calls.map(([, label]) => label);
	setSyncEngine(engine);
	setAfterActionHook(afterAction);
	changeTracker.enable();
	changeTracker.setCanary(true);
}, 120_000);

afterAll(() => {
	engine.stop();
	setSyncEngine(undefined);
	setAfterActionHook(undefined);
	changeTracker.setCanary(false);
	changeTracker.disable();
	changeTracker.reset();
	Math.random = realRandom;
});

const saved = async () => {
	await idb.cache.flush();
	return dump(idb.league);
};

test("none of it is left here, and none of it goes up", async () => {
	const from = g.get("phase");
	const before = await saved();

	vi.spyOn(idb.cache.teamSeasons, "putAll").mockImplementationOnce(async () => {
		assert.isAbove(changeTracker.size(), 0, "most of it was done");
		throw new Error("The names file didn't load");
	});
	let error: unknown;
	try {
		await phase.newPhase(PHASE.PLAYOFFS, {});
	} catch (error_) {
		error = error_;
	}
	assert.strictEqual(
		(error as Error).message,
		"The names file didn't load",
		(error as Error).stack,
	);

	assert.strictEqual(g.get("phase"), from);
	assert.strictEqual(changeTracker.size(), 0);
	await afterAction("main", "lockSet");
	assert.deepStrictEqual(queued(), []);
	assert.isFalse(idb.cache.savesWait);
	assert.deepStrictEqual(differences(before, await saved()), []);
}, 60_000);

test("done again, it goes up whole", async () => {
	await phase.newPhase(PHASE.PLAYOFFS, {});
	await afterAction("playMenu", "day");
	assert.strictEqual(g.get("phase"), PHASE.PLAYOFFS);
	assert.deepStrictEqual(queued(), ["playMenu.day"]);
	assert.isAbove(await engine.pendingUploadCount(), 0);
	assert.isTrue(await idb.cache.flush());
}, 60_000);
