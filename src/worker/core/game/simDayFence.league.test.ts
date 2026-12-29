import { afterAll, afterEach, assert, beforeAll, test, vi } from "vitest";
import { PHASE } from "../../../common/constants.ts";
import { makeSeededRandom } from "../../../common/random.ts";
import { createArenaLeague } from "../../../test/arena/runLeague.ts";
import { SimDayRoom } from "../../../test/simDayRoom.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import { game, phase, season } from "../index.ts";
import { setAfterActionHook } from "../sync/afterActionHook.ts";
import { setSyncEngine } from "../sync/engineHolder.ts";
import {
	completeDeferredSimDayFence,
	setupSimDayFence,
	teardownSimDayFence,
} from "../sync/simDayFence.ts";

// GAMES CLAIMED IN A SHARED LEAGUE, through game.play itself: whatever becomes
// of a sim, its games are either done, and in the league, or anybody's.

const importNode = (name: string) => import(/* @vite-ignore */ name);
const realRandom = Math.random;
const conditions = {} as any;
const MIN = 60_000;

// (The room's clock, for its leases.)
let ahead = 0;
const room = new SimDayRoom(() => Date.now() + ahead);
let uploads: "up" | "held" = "up";

const settled = () =>
	new Promise((resolve) => {
		setTimeout(resolve, 0);
	});

const league = () =>
	new Proxy(
		{
			isAuthority: () => false,
			inAdvance: () => false,
			isHeldForSim: () => uploads === "held",
			hasGameWaiting: async () => uploads === "held",
			pendingUploadCount: async () => (uploads === "held" ? 1 : 0),
		} as Record<string, unknown>,
		{
			get: (target, key: string) =>
				key in target ? target[key] : async () => undefined,
		},
	) as any;

const stageKey = () => `sim:${g.get("season")}`;
const others = (who: string, day: number, gids: number[], leaseMs = 2 * MIN) =>
	room.claim(who, {
		id: `${who}:${gids.join()}`,
		stageKey: stageKey(),
		day,
		gids,
		leaseMs,
		run: `${who}-run`,
	});
const played = async (gid: number) =>
	(await idb.cache.games.get(gid)) !== undefined;

beforeAll(async () => {
	await importNode("fake-indexeddb/auto");
	Math.random = makeSeededRandom(1228);
	(idb as any).league = undefined;
	await createArenaLeague(9961);
	await phase.newPhase(PHASE.REGULAR_SEASON, conditions);
	setSyncEngine(league());
}, 600_000);

afterEach(() => {
	vi.restoreAllMocks();
	uploads = "up";
});

afterAll(() => {
	Math.random = realRandom;
	setSyncEngine(undefined);
	teardownSimDayFence();
	setAfterActionHook(undefined as any);
});

test("a night with everything that went wrong on 2026-12-28", async () => {
	const me = room.device("me");
	setupSimDayFence(me.transport);
	setAfterActionHook((async () => uploads === "up") as any);
	const schedule = await season.getSchedule(true);
	const day = schedule[0]!.day;
	const gids = schedule.map(({ gid }) => gid);
	const [failing, theirs, own] = gids as [number, number, number];

	// A sim that fails right after its claim: nobody waits for it.
	const claim = me.transport.claimSimDay!;
	me.transport.claimSimDay = async (ask) => {
		const answer = await claim(ask);
		vi.spyOn(idb.cache.players, "indexGetAll").mockRejectedValue(
			new Error("the sim failed"),
		);
		return answer;
	};
	let failed = false;
	try {
		await game.play(1, conditions, failing);
	} catch {
		failed = true;
	}
	me.transport.claimSimDay = claim;
	vi.restoreAllMocks();
	await settled();
	assert.isTrue(failed);
	assert.isFalse(await played(failing));
	assert.lengthOf(me.released, 1);
	assert.isTrue(others("dom", day, [failing]).granted);

	// Dom's app is closed on it. It's his for his lease, tried again here for
	// all we like, and marked done by nobody.
	await game.play(1, conditions, failing);
	await game.play(1, conditions, failing);
	await settled();
	assert.isFalse(await played(failing));
	assert.deepEqual(me.done, []);
	// (The rest of the night goes on being simmed.)
	ahead += MIN;
	assert.isTrue(others("simmer", day, [theirs], 10 * MIN).granted);
	ahead += MIN;
	await game.play(1, conditions, failing);
	await settled();
	assert.isTrue(await played(failing));
	assert.deepEqual(me.done, [{ day, gids: [failing] }]);

	// A game whose upload waits: still ours, whatever else is simmed, and the
	// day doesn't end without it.
	uploads = "held";
	await game.play(1, conditions, own);
	await settled();
	assert.isTrue(await played(own));
	assert.lengthOf(me.done, 1);
	const rest = gids.filter((gid) => ![failing, theirs].includes(gid));
	assert.deepInclude(others("simmer", day, rest), {
		granted: false,
		reason: "lease-held",
	});
	uploads = "up";
	completeDeferredSimDayFence();
	await settled();
	assert.deepEqual(me.done[1], { day, gids: [own] });

	// And the day ends, with what is left of it: the simmer's phone died a
	// minute and a half ago, on a claim good for ten.
	ahead += MIN / 2;
	await game.play(1, conditions);
	await settled();
	assert.sameMembers(
		room.doc!.verifiedGids!.filter((gid) => gids.includes(gid)),
		gids,
	);
	for (const gid of gids) {
		assert.isTrue(await played(gid));
	}
	assert.notEqual((await season.getSchedule(true))[0]!.day, day);
}, 300_000);
