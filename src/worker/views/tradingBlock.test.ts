import { afterAll, assert, beforeAll, test } from "vitest";
import { makeSeededRandom } from "../../common/random.ts";
import { conditions, createLeague } from "../../test/college/proCollegeRun.ts";
import api from "../api/index.ts";
import { idb } from "../db/index.ts";
import { g } from "../util/index.ts";
import tradingBlock from "./tradingBlock.ts";

// The Trading Block comes back as it was left: what's checked, what's looked
// for and the offers shown.

const importNode = (name: string) => import(/* @vite-ignore */ name);
const realRandom = Math.random;

beforeAll(async () => {
	await importNode("fake-indexeddb/auto");
	Math.random = makeSeededRandom(23);
	(idb as any).league = undefined;
	await createLeague(9751, false);
}, 600_000);

afterAll(() => {
	Math.random = realRandom;
});

const open = async () =>
	(
		await (tradingBlock as any).load({
			inputs: {},
			updateEvents: new Set(["firstRun"]),
			prevInputs: undefined,
			prevOutput: {},
			conditions,
		})
	).savedTradingBlock;

const lookingFor = {
	positions: {},
	skills: {},
	assets: { draftPicks: false, prospects: true, bestCurrentPlayers: false },
	player: { per: "", through: "", salaryMost: "" },
} as any;

const tradable = async () => {
	const roster = (await (tradingBlock as any).load({
		inputs: {},
		updateEvents: new Set(["firstRun"]),
	})) as { userRoster: { pid: number; untradable: boolean }[] };
	return roster.userRoster.filter((p) => !p.untradable).map((p) => p.pid);
};

test("as it was left, not as offers were last asked for", async () => {
	const [a, b, c] = (await tradable()) as [number, number, number];

	const offers = await api.main.getTradingBlockOffers(
		{ pids: [a, b], dpids: [], lookingFor },
		conditions,
	);
	assert.isNotEmpty(offers);
	let block = await open();
	assert.deepStrictEqual(block.pids, [a, b]);
	assert.deepStrictEqual(block.lookingFor, lookingFor);

	// (The same as the page was given, or it would have to start over)
	assert.deepStrictEqual(block.offers, offers);

	// Another player checked and those two unchecked, one offer taken away: the others are still for those two
	await api.main.saveTradingBlock({
		dpids: [],
		lookingFor,
		offers: offers.slice(1),
		pids: [c],
	});
	block = await open();
	assert.deepStrictEqual(block.pids, [c]);
	assert.deepStrictEqual(block.offers, offers.slice(1));

	// One of the two is gone: so are the offers for them, and nothing else
	const p = (await idb.cache.players.get(a))!;
	const other = offers[0]!.tid;
	p.tid = other;
	await idb.cache.players.put(p);
	block = await open();
	assert.deepStrictEqual(block.pids, [c]);
	assert.deepStrictEqual(block.lookingFor, lookingFor);
	assert.isEmpty(block.offers);
	p.tid = g.get("userTid");
	await idb.cache.players.put(p);
});

test("a player put on the block from his page is on it, by himself", async () => {
	const [a, b] = (await tradable()) as [number, number];
	await api.main.saveTradingBlock({
		dpids: [],
		lookingFor,
		offers: [],
		pids: [a],
	});
	await api.actions.addToTradingBlock({ pids: [b] }, conditions);
	const block = await open();
	assert.deepStrictEqual(block.pids, [b]);
	assert.isEmpty(block.dpids);
	assert.isUndefined(block.lookingFor);
});

test("one saved before offers said what they were for", async () => {
	const [a] = (await tradable()) as [number];
	const offers = await api.main.getTradingBlockOffers(
		{ pids: [a], dpids: [], lookingFor },
		conditions,
	);
	await idb.cache.savedTradingBlock.put({
		rid: 0,
		dpids: [],
		pids: [a],
		tid: g.get("userTid"),
		offers: offers.map(({ dpids, pids, tid }) => ({ dpids, pids, tid })),
		lookingFor,
	});
	const block = await open();
	assert.deepStrictEqual(block.pids, [a]);
	assert.deepStrictEqual(block.offers, offers);
});
