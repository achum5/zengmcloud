import { afterAll, assert, beforeAll, test } from "vitest";
import { PHASE } from "../../../common/constants.ts";
import { makeSeededRandom } from "../../../common/random.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import { createArenaLeague } from "../../../test/arena/runLeague.ts";
import { game, phase } from "../index.ts";
import dailySchedule from "../../views/dailySchedule.ts";
import type { View } from "../../../common/types.ts";

// The award races kept each time a sim stops in the regular season, and the
// league hub's front page reading them: each man's place night to night and
// the user's team's night and next game.

const importNode = (name: string) => import(/* @vite-ignore */ name);
const realRandom = Math.random;
const conditions = {} as any;

beforeAll(async () => {
	await importNode("fake-indexeddb/auto");
	Math.random = makeSeededRandom(77);
	(idb as any).league = undefined;
	await createArenaLeague(9721);
	await phase.newPhase(PHASE.REGULAR_SEASON, conditions);
}, 600_000);

afterAll(() => {
	Math.random = realRandom;
});

const lastDayPlayed = async () => {
	let day = -1;
	for (const x of await idb.cache.games.getAll()) {
		if (x.season === g.get("season") && x.day !== undefined && x.day > day) {
			day = x.day;
		}
	}
	return day;
};

test("each sim keeps the races as they stand, and the front page reads them", async () => {
	assert.isUndefined(g.get("awardRacePulses"));
	const days: number[] = [];
	for (let i = 0; i < 4; i++) {
		await game.play(1, conditions);
		days.push(await lastDayPlayed());
	}
	const pulses = g.get("awardRacePulses")!;
	assert.deepEqual(
		pulses.map((p) => p.day),
		days,
	);
	for (const p of pulses) {
		assert.strictEqual(p.season, g.get("season"));
		assert.isAbove(p.races.mvp!.length, 0);
		assert.isAtMost(p.races.mvp!.length, 15);
	}

	// A second stop on the same night replaces that night's.
	const { recordAwardRaces } = await import("./awardRacePulses.ts");
	await recordAwardRaces();
	assert.strictEqual(g.get("awardRacePulses")!.length, days.length);

	const day = days.at(-1)!;
	const view = (await (dailySchedule as any).load({
		inputs: { season: g.get("season"), day, cid: undefined, college: false },
		updateEvents: new Set(["firstRun"]),
		prevInputs: undefined,
		prevOutput: {},
		conditions,
	})) as View<"dailySchedule">;
	const front = view.front!;
	const mvp = front.ladders.find((l) => l.key === "mvp")!;
	assert.deepEqual(mvp.history!.days, days);
	for (const row of mvp.rows) {
		const ranks = mvp.history!.ranks[row.pid]!;
		assert.strictEqual(ranks.length, days.length);
	}

	// The user's team first among its teams, its next game after the night.
	const yours = front.yours[0]!;
	assert.strictEqual(yours.tid, g.get("userTid"));
	if (yours.next) {
		assert.isAbove(yours.next.day, day);
		assert.notStrictEqual(yours.next.oppTid, yours.tid);
	}
	if (yours.game) {
		assert.isDefined(yours.man);
		assert.strictEqual(yours.man!.tid, yours.tid);
	}
}, 600_000);
