import { afterAll, assert, beforeAll, test } from "vitest";
import { PHASE } from "../../common/constants.ts";
import { makeSeededRandom } from "../../common/random.ts";
import { createArenaLeague } from "../../test/arena/runLeague.ts";
import { draft, freeAgents, game, league, phase } from "../core/index.ts";
import { g } from "../util/index.ts";
import { idb } from "./index.ts";

// A RECORD IS CHANGED, THEN PUT. One changed in memory after its last put is
// saved only if something else about it happens to be, later on: a league
// closed before that never had the change, and league mates' devices and a
// league's own server never get it. After a play-in the first round began that
// way, and its first games didn't count (12-31).
//
// A season is played through, and after every step whatever is in memory has to
// be as it was last put.

const importNode = (name: string) => import(/* @vite-ignore */ name);
const realRandom = Math.random;
const conditions = {} as any;

const asPut = new Map<string, string>();

const changedSince = (before: any, now: any, path: string): string[] => {
	if (
		typeof before !== "object" ||
		typeof now !== "object" ||
		before === null ||
		now === null
	) {
		return before === now ? [] : [path];
	}
	return [...new Set([...Object.keys(before), ...Object.keys(now)])].flatMap(
		(key) =>
			changedSince(
				before[key],
				now[key],
				`${path}.${Array.isArray(now) ? "#" : key}`,
			),
	);
};

const unsaved = () => {
	const found = new Set<string>();
	for (const [store, rows] of Object.entries<any>((idb.cache as any)._data)) {
		for (const [id, row] of Object.entries<any>(rows ?? {})) {
			const key = `${store}:${id}`;
			const now = JSON.stringify(row);
			const before = asPut.get(key);
			if (before !== undefined && before !== now) {
				for (const path of changedSince(
					JSON.parse(before),
					JSON.parse(now),
					"",
				)) {
					found.add(`${store}${path}`);
				}
			}
			asPut.set(key, now);
		}
	}
	return [...found];
};

const step = async (what: string, run: () => Promise<unknown>) => {
	await run();
	assert.deepEqual(unsaved(), [], `${g.get("season")}, ${what}`);
};

beforeAll(async () => {
	await importNode("fake-indexeddb/auto");
	Math.random = makeSeededRandom(29);
	(idb as any).league = undefined;
	await createArenaLeague(9841);
	await league.setGameAttributes({
		numGames: 8,
		numGamesPlayoffSeries: [1, 1, 1, 1],
		playIn: true,
		simStopDays: "",
		userTids: [0],
	} as any);
	// (This league's own cache.)
	const cache = idb.cache as any;
	const storeObj = cache._storeObj;
	cache._storeObj = function (
		type: string,
		store: string,
		obj: any,
		...more: any[]
	) {
		const result = storeObj.call(this, type, store, obj, ...more);
		// (It has its id by now.)
		const { keyPath } = (idb.league as any)
			.transaction(store)
			.objectStore(store);
		asPut.set(`${store}:${obj[keyPath]}`, JSON.stringify(obj));
		return result;
	};
	unsaved();
	assert.isAbove(asPut.size, 1000);
}, 120_000);

afterAll(() => {
	Math.random = realRandom;
});

test("everything a season changes is put", async () => {
	await step("the season begins", () =>
		phase.newPhase(PHASE.REGULAR_SEASON, conditions),
	);
	let playIn = false;
	for (let i = 0; i < 100 && g.get("phase") < PHASE.DRAFT_LOTTERY; i++) {
		await step(`day ${i} of phase ${g.get("phase")}`, () =>
			game.play(1, conditions),
		);
		const series = await idb.cache.playoffSeries.get(g.get("season"));
		playIn ||= series?.currentRound === -1;
	}
	assert.strictEqual(g.get("phase"), PHASE.DRAFT_LOTTERY);
	assert.isTrue(playIn);
	await step("the draft", () => phase.newPhase(PHASE.DRAFT, conditions));
	await step("its picks", () =>
		draft.runPicks({ type: "untilEnd" }, conditions),
	);
	for (const next of [
		PHASE.AFTER_DRAFT,
		PHASE.RESIGN_PLAYERS,
		PHASE.FREE_AGENCY,
	] as const) {
		if (g.get("phase") < next) {
			await step(`phase ${next}`, () => phase.newPhase(next, conditions));
		}
	}
	await step("a day of free agency", () => freeAgents.play(1, conditions));
	await step("the rest of it", () => freeAgents.play(29, conditions));
	if (g.get("phase") === PHASE.FREE_AGENCY) {
		await step("the next season", () =>
			phase.newPhase(PHASE.PRESEASON, conditions),
		);
	}
}, 120_000);
