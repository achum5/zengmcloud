import { afterAll, assert, beforeAll, beforeEach, test } from "vitest";
import { PHASE } from "../../../common/constants.ts";
import { ALL_STAR_GAME_TIDS } from "../../../common/specialGames.ts";
import { makeSeededRandom } from "../../../common/random.ts";
import { createArenaLeague } from "../../../test/arena/runLeague.ts";
import { changeTracker } from "../../db/changeTracker.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import api from "../../api/index.ts";
import { allStar, game, phase, season } from "../index.ts";
import { afterAction } from "./afterAction.ts";
import { runAfterActionHook, setAfterActionHook } from "./afterActionHook.ts";
import { setSyncEngine } from "./engineHolder.ts";
import { pickAllStars } from "./pickAllStars.ts";
import {
	captureChangeset,
	type CapturedChangeset,
	type SyncChange,
} from "./changeset.ts";

// The All-Stars are picked by the device in charge of simming, and everybody
// has the same ones: whatever got the league to their game.

const importNode = (name: string) => import(/* @vite-ignore */ name);
const realRandom = Math.random;
const conditions = {} as any;

let sent: { action: string; changes: SyncChange[] }[] = [];
let version = 0;
const engine: any = {
	getIsHost: () => true,
	getAuthority: () => undefined,
	isAuthority: () => true,
	inAdvance: () => false,
	isCaughtUp: () => true,
	getPersistedSeq: () => version,
	localName: "Alex",
	onLocalChangeset: async (
		{ changes }: { changes: SyncChange[] },
		action: string,
		_notifications: unknown,
		{ onQueued }: { onQueued: () => void },
	) => {
		sent.push({ action, changes });
		version += 1;
		onQueued();
		return "confirmed";
	},
};

beforeAll(async () => {
	await importNode("fake-indexeddb/auto");
	Math.random = makeSeededRandom(12);
	(idb as any).league = undefined;
	await createArenaLeague(9801);
	await phase.newPhase(PHASE.REGULAR_SEASON, conditions);
	await idb.cache.flush();
	changeTracker.enable();
	setAfterActionHook(afterAction);
	setSyncEngine(engine);
}, 120_000);

afterAll(() => {
	Math.random = realRandom;
	changeTracker.disable();
	changeTracker.reset();
	setAfterActionHook(undefined);
	setSyncEngine(undefined);
});

beforeEach(async () => {
	changeTracker.reset();
	sent = [];
	version += 1;
});

// (A press of a button: worker/index.ts.)
const press = async (name: string, call: () => Promise<unknown>) => {
	await changeTracker.runCaptured(call);
	await runAfterActionHook("main", name);
};

// Everything there is of them, which has to be in what was sent.
const allSent = async (action: string) => {
	const { teams, remaining } = (await idb.cache.allStars.get(g.get("season")))!;
	const pids = [...teams.flat(), ...remaining].map(({ pid }) => pid);
	assert.isAtLeast(pids.length, 20);
	assert.deepEqual(
		sent.map((change) => change.action),
		[action],
	);
	const has = (store: string) =>
		new Set(
			sent[0]!.changes
				.filter((change) => change.store === store && change.type === "put")
				.map(({ id }) => id),
		);
	assert.deepEqual([...has("allStars")], [g.get("season")]);
	const players = has("players");
	assert.deepEqual(
		pids.filter((pid) => !players.has(pid)),
		[],
	);
};

const none = async () => {
	const year = g.get("season");
	const allStars = await idb.cache.allStars.get(year);
	for (const { pid } of [
		...(allStars?.teams.flat() ?? []),
		...(allStars?.remaining ?? []),
	]) {
		const p = (await idb.cache.players.get(pid))!;
		p.awards = p.awards.filter((award) => award.season !== year);
		await idb.cache.players.put(p);
	}
	if (allStars) {
		await idb.cache.allStars.delete(year);
	}
	changeTracker.reset();
};

test("the All-Star Game played now", async () => {
	await press("allStarGameNow", () => (api.main as any).allStarGameNow());
	await allSent("main.allStarGameNow");
});

test("a league mate's game was the last one before it", async () => {
	await none();
	const [next] = await season.getSchedule();
	assert.strictEqual(next!.homeTid, ALL_STAR_GAME_TIDS[0]);

	// A page only shows them.
	assert.isUndefined(await allStar.getOrCreate(g.get("season")));
	assert.isUndefined(await idb.cache.allStars.get(g.get("season")));

	await pickAllStars({ ...engine, isAuthority: () => false });
	await pickAllStars({ ...engine, isCaughtUp: () => false });
	assert.deepEqual(sent, []);

	await pickAllStars(engine);
	await allSent("main.pickAllStars");
	assert.isDefined(await allStar.getOrCreate(g.get("season")));

	// Once.
	version += 1;
	await pickAllStars(engine);
	assert.lengthOf(sent, 1);
});

// Two devices can both play it, and only the first one counts. The other is
// taken back, which takes knowing what everything was before it.
test("the game itself can be taken back", async () => {
	const key = `allStars:${g.get("season")}`;
	setSyncEngine(undefined);
	const captured: CapturedChangeset[] = [];
	setAfterActionHook(async () => {
		captured.push(await captureChangeset());
		return true;
	});
	await changeTracker.runCaptured(() => game.play(1, conditions));
	const sim = captured.find(({ changes }) =>
		changes.some(({ store }) => store === "allStars"),
	)!;
	const played = (await idb.cache.allStars.get(g.get("season")))!;
	assert.isDefined(played.score);
	const before = sim.before?.[key] as typeof played | undefined;
	assert.isDefined(before);
	assert.isUndefined(before!.score);
});
