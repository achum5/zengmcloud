import { afterAll, assert, beforeAll, test } from "vitest";
import { PHASE } from "../../common/constants.ts";
import { makeSeededRandom } from "../../common/random.ts";
import { createArenaLeague } from "../../test/arena/runLeague.ts";
import { game, phase } from "../core/index.ts";
import { idb } from "../db/index.ts";
import { g } from "./index.ts";
import { newsFeed, type NewsDay } from "./newsFeed.ts";

// THE NEWS FEED OF A LEAGUE AS IT PLAYS: its days in order, each story told
// once, and the pages of it one after another without a day twice.

const importNode = (name: string) => import(/* @vite-ignore */ name);
const realRandom = Math.random;
const conditions = {} as any;

beforeAll(async () => {
	await importNode("fake-indexeddb/auto");
	Math.random = makeSeededRandom(31);
	(idb as any).league = undefined;
	await createArenaLeague(9421);
	await phase.newPhase(PHASE.REGULAR_SEASON, conditions);
	await game.play(20, conditions);
}, 600_000);

afterAll(() => {
	Math.random = realRandom;
});

const read = async (extra: Partial<Parameters<typeof newsFeed>[0]> = {}) => {
	const out: NewsDay[] = [];
	let before: number | undefined;
	do {
		const page = await newsFeed({
			season: g.get("season"),
			userTid: g.get("userTid"),
			before,
			...extra,
		});
		out.push(...page.days);
		before = page.next;
	} while (before !== undefined);
	return out;
};

test("days newest first, a story once, the biggest first", async () => {
	const days = await read();
	assert.isAbove(days.length, 10);
	const orders = days.map((day) => day.order);
	assert.deepStrictEqual(
		orders,
		[...new Set(orders)].sort((a, b) => b - a),
	);
	const keys = days.flatMap((day) => day.stories.map((s) => s.key));
	assert.deepStrictEqual(
		keys.filter((key, i) => keys.indexOf(key) !== i),
		[],
	);
	for (const { stories } of days) {
		const weights = stories.map((s) => s.weight);
		assert.deepStrictEqual(
			weights,
			[...weights].sort((a, b) => b - a),
		);
	}
});

test("every night has a game told, and yours always", async () => {
	const days = await read();
	const games = await idb.cache.games.getAll();
	const userTid = g.get("userTid");
	const told = new Set(
		days.flatMap((day) => day.stories.flatMap((s) => s.game?.gid ?? [])),
	);
	for (const { gid, teams } of games) {
		if (teams.some((t) => t.tid === userTid)) {
			assert.isTrue(told.has(gid), `game ${gid}`);
		}
	}
	// (And only the ones worth it.)
	assert.isBelow(told.size, games.length);
});

test("one team's, one kind's and a man's are only theirs", async () => {
	for (const { stories } of await read({ tid: 3 })) {
		for (const s of stories) {
			assert.include(s.tids, 3);
		}
	}
	for (const { stories } of await read({ kinds: new Set(["injury"]) })) {
		for (const s of stories) {
			assert.strictEqual(s.kind, "injury");
		}
	}
	assert.deepStrictEqual(await read({ watchPids: new Set() }), []);
});
