import { afterEach, assert, beforeEach, test } from "vitest";
import { resetCache, resetG } from "../../../test/helpers.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import { setSyncEngine } from "./engineHolder.ts";
import { decideOwnGameSimCall } from "./ownGameSimGate.ts";

const realMeta = idb.meta;
beforeEach(async () => {
	(idb as any).meta = { get: async () => undefined, put: async () => {} };
	resetG();
	await resetCache();
	g.setWithoutSavingToDB("userTid", 7);
	setSyncEngine({
		isAuthority: () => false,
		getAuthority: () => undefined,
	} as any);
	await idb.cache.schedule.add({ gid: 1, day: 3, homeTid: 7, awayTid: 8 });
	await idb.cache.schedule.add({ gid: 2, day: 3, homeTid: 9, awayTid: 10 });
});
afterEach(() => {
	setSyncEngine(undefined);
	(idb as any).meta = realMeta;
});

test("a GM not in charge of simming plays his own team's game, and no other", async () => {
	assert.deepEqual(await decideOwnGameSimCall(1), { allow: true });
	assert.deepEqual(await decideOwnGameSimCall(2), {
		allow: false,
		reason: "You can only sim your own team's game.",
	});
});

test("his own game, played before his tap got there, isn't said to be somebody else's", async () => {
	await idb.cache.schedule.delete(1);
	assert.deepEqual(await decideOwnGameSimCall(1), {
		allow: false,
		reason: "That game has already been played.",
	});
});
