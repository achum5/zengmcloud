import { afterAll, assert, beforeAll, test } from "vitest";
import { makeSeededRandom } from "../common/random.ts";
import { PHASE } from "../common/constants.ts";
import { isSchoolTid } from "../common/college.ts";
import { COLLEGE_POSTSEASON_KINDS } from "../common/collegeTypes.ts";
import type { Player } from "../common/types.ts";
import { idb } from "../worker/db/index.ts";
import { g } from "../worker/util/index.ts";
import { logValues } from "../common/ratingsLog.ts";
import { last } from "../common/utils.ts";
import { game, phase } from "../worker/core/index.ts";
import { YEAR_STEPS } from "../worker/core/player/dailyProgs.ts";
import { openArrivedYears } from "../worker/core/player/dailyProgsLeague.ts";
import { changeProgs } from "../worker/core/player/progs.ts";
import { conditions, createLeague } from "./college/proCollegeRun.ts";

// WHEN A YEAR OF DAILY PROGS ENDS (player/dailyProgsLeague.ts THE YEAR'S
// CLOCK): a pro's on the last day of the pros' regular season, a school
// player's before the college postseason, one begun on the old clock at the
// end of the playoffs. Whole leagues, played day by day. The college ones take
// ~7 minutes each: only with DAILY_CLOCK_COLLEGE=1.

const COLLEGE = (globalThis as any).process?.env?.DAILY_CLOCK_COLLEGE === "1";

const importNode = (name: string) => import(/* @vite-ignore */ name);
const realRandom = Math.random;

beforeAll(async () => {
	await importNode("fake-indexeddb/auto");
});
afterAll(() => {
	Math.random = realRandom;
});

// A player's rows this season, as they are.
const rowsKey = (p: Player) =>
	JSON.stringify([p.ratings.length, logValues(last(p.ratings) as any)]);

const everyone = () => idb.cache.players.getAllWithSchools();
const split = async () => {
	const all = (await everyone()).filter((p) => p.dailyProgs !== undefined);
	return {
		pros: all.filter((p) => !isSchoolTid(p.tid)),
		schools: all.filter((p) => isSchoolTid(p.tid)),
	};
};
const inRegularSeason = () =>
	g.get("phase") === PHASE.REGULAR_SEASON ||
	g.get("phase") === PHASE.AFTER_TRADE_DEADLINE;

const start = async (
	lid: number,
	college: boolean,
	settings: Record<string, unknown>,
) => {
	Math.random = makeSeededRandom(lid);
	(idb as any).league = undefined;
	await createLeague(lid, college, {
		dailyProgs: true,
		numGamesPlayoffSeries: [1, 1, 1, 1],
		...settings,
	});
	if (college) {
		// The schools arrived after the league was made (createLeague).
		await openArrivedYears(await everyone());
	}
	if (g.get("phase") === PHASE.PRESEASON) {
		await phase.newPhase(PHASE.REGULAR_SEASON, conditions);
	}
};

// The playoffs played out: nobody's ratings move but a long injury's (a new
// row).
const assertPlayoffsStill = async () => {
	const before = new Map((await everyone()).map((p) => [p.pid, rowsKey(p)]));
	const rows = new Map(
		(await everyone()).map((p) => [p.pid, p.ratings.length]),
	);
	while (g.get("phase") === PHASE.PLAYOFFS) {
		await game.play(1, conditions);
		if (g.get("phase") !== PHASE.PLAYOFFS) {
			break;
		}
		for (const p of await everyone()) {
			if (before.has(p.pid) && rows.get(p.pid) === p.ratings.length) {
				assert.strictEqual(rowsKey(p), before.get(p.pid), `${p.pid}`);
			}
		}
	}
	// (Nor as the season closes.)
	for (const p of await everyone()) {
		if (before.has(p.pid) && rows.get(p.pid) === p.ratings.length) {
			assert.strictEqual(rowsKey(p), before.get(p.pid), `${p.pid} closed`);
		}
	}
};

test(
	"pros' years are done with the regular season",
	{ timeout: 10 * 60 * 1000 },
	async () => {
		await start(7811, false, { numGames: 16 });
		assert.isAbove((await split()).pros.length, 300);
		let lastStep = 0;
		let lastDayRows = new Map<number, string>();
		while (inRegularSeason()) {
			const { pros } = await split();
			const steps = new Set(pros.map((p) => p.dailyProgs!.step));
			assert.strictEqual(steps.size, 1);
			lastStep = [...steps][0]!;
			assert.isBelow(lastStep, YEAR_STEPS);
			lastDayRows = new Map(pros.map((p) => [p.pid, rowsKey(p)]));
			await game.play(1, conditions);
		}
		// The day before the last, nearly all of it was in; the last day's
		// games ended it.
		assert.isAbove(lastStep, 0.85 * YEAR_STEPS);
		assert.strictEqual(g.get("phase"), PHASE.PLAYOFFS);
		assert.strictEqual((await split()).pros.length, 0);
		let moved = 0;
		for (const p of await everyone()) {
			const before = lastDayRows.get(p.pid);
			if (before !== undefined && before !== rowsKey(p)) {
				moved += 1;
			}
		}
		assert.isAbove(moved, 0);
		await assertPlayoffsStill();
		assert.strictEqual(g.get("phase"), PHASE.DRAFT_LOTTERY);
	},
);

test(
	"a season moved on to the playoffs early ends its years there",
	{ timeout: 10 * 60 * 1000 },
	async () => {
		await start(7812, false, { numGames: 16 });
		await game.play(4, conditions);
		assert.isAbove((await split()).pros.length, 300);
		await phase.newPhase(PHASE.PLAYOFFS, conditions);
		assert.strictEqual((await split()).pros.length, 0);
	},
);

test(
	"years begun on the old clock go on through the playoffs",
	{ timeout: 10 * 60 * 1000 },
	async () => {
		await start(7813, false, { numGames: 16 });
		for (const p of await everyone()) {
			if (p.dailyProgs) {
				delete p.dailyProgs.ends;
				await idb.cache.players.put(p);
			}
		}
		let rerolled: number | undefined;
		while (inRegularSeason()) {
			await game.play(1, conditions);
			if (rerolled === undefined) {
				// His progs rolled again: still the clock his year began on. (Last
				// season's row, which a new league's players don't have.)
				const p = (await split()).pros[0]!;
				const row = last(p.ratings);
				p.ratings.unshift({ ...row, season: row.season - 1 });
				const { step } = p.dailyProgs!;
				await changeProgs(p, "reroll");
				await idb.cache.players.put(p);
				assert.isUndefined(p.dailyProgs!.ends);
				assert.strictEqual(p.dailyProgs!.step, step);
				rerolled = p.pid;
			}
		}
		assert.strictEqual(g.get("phase"), PHASE.PLAYOFFS);
		const { pros } = await split();
		assert.isAbove(pros.length, 300);
		for (const p of pros) {
			assert.strictEqual(p.dailyProgs!.step, Math.round(0.75 * YEAR_STEPS));
		}
		// (The play-in tournament, then the first round.)
		await game.play(3, conditions);
		assert.isAbove(
			(await split()).pros[0]!.dailyProgs!.step,
			Math.round(0.75 * YEAR_STEPS),
		);
		while (g.get("phase") === PHASE.PLAYOFFS) {
			await game.play(1, conditions);
		}
		assert.strictEqual((await split()).pros.length, 0);

		// The next preseason's years are on the new one.
		for (const next of [
			PHASE.DRAFT,
			PHASE.AFTER_DRAFT,
			PHASE.RESIGN_PLAYERS,
			PHASE.FREE_AGENCY,
			PHASE.PRESEASON,
		] as const) {
			await phase.newPhase(next, conditions);
		}
		const started = (await split()).pros;
		assert.isAbove(started.length, 300);
		for (const p of started) {
			assert.strictEqual(p.dailyProgs!.ends, "regularSeason");
		}
	},
);

const collegeSeason = async (lid: number, calendar: boolean) => {
	await start(lid, true, { nbaCalendar: calendar });
	assert.isAbove((await split()).schools.length, 3000);
	let doneAtPros: number | undefined;
	let regularLeft = 0;
	while (inRegularSeason()) {
		await game.play(1, conditions);
		if (doneAtPros !== undefined) {
			continue;
		}
		const { pros, schools } = await split();
		// The college regular season's last games: played when the years are done.
		const left = await idb.cache.collegeSchedule();
		if (schools.length === 0) {
			doneAtPros = pros[0]!.dailyProgs!.step;
			regularLeft = left.filter(
				(game) => !COLLEGE_POSTSEASON_KINDS.has(game.kind),
			).length;
		}
	}
	assert.isDefined(doneAtPros);
	assert.isBelow(doneAtPros!, YEAR_STEPS - 10);
	assert.strictEqual(regularLeft, 0);
	const { pros, schools } = await split();
	assert.strictEqual(pros.length + schools.length, 0);
};

test.runIf(COLLEGE)(
	"school players' years are done before the college postseason, on league days",
	{ timeout: 30 * 60 * 1000 },
	() => collegeSeason(7814, false),
);

test.runIf(COLLEGE)(
	"school players' years are done before the college postseason, on the NBA calendar",
	{ timeout: 30 * 60 * 1000 },
	() => collegeSeason(7815, true),
);
