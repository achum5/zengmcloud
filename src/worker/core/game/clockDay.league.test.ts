import { afterAll, assert, beforeAll, test } from "vitest";
import { PHASE } from "../../../common/constants.ts";
import { clockGame } from "../../../common/clockGame.ts";
import {
	clockFrom,
	clockReaches,
	formatClock,
	type ClockDay,
	type LeagueClock,
} from "../../../common/leagueClock.ts";
import { makeSeededRandom } from "../../../common/random.ts";
import { connectLeague, idb } from "../../db/index.ts";
import { changeTracker } from "../../db/changeTracker.ts";
import { g } from "../../util/index.ts";
import { createArenaLeague } from "../../../test/arena/runLeague.ts";
import {
	applyPayloads,
	captureWrites,
	copyInto,
	differences,
	dump,
	loadLeague,
} from "../../../test/twoDevices.ts";
import { game, league, phase, season } from "../index.ts";
import { getAutoPlayPreview } from "../sync/autoPlayDays.ts";
import {
	clearRoomAutoPlay,
	setRoomAutoPlay,
} from "../sync/roomAutoPlayClock.ts";
import dailySchedule from "../../views/dailySchedule.ts";
import { closeClockDay, getClockDay, simTips } from "./clockDay.ts";

// A LEAGUE DAY ON THE REAL CLOCK, ON TWO DEVICES: the one in charge of simming
// plays the games as they tip and ends the day at midnight; a league mate plays
// his own in between, the last of the day. After every step both have the same
// day and clock, and at the end the same league, record for record.

const importNode = (name: string) => import(/* @vite-ignore */ name);
const realRandom = Math.random;
const conditions = {} as any;

const LEADER = 9951;
const MATE = 9952;

beforeAll(async () => {
	await importNode("fake-indexeddb/auto");
	Math.random = makeSeededRandom(83);
	(idb as any).league = undefined;
}, 600_000);

afterAll(() => {
	Math.random = realRandom;
	clearRoomAutoPlay();
	changeTracker.disable();
	changeTracker.reset();
});

const counted = () => g.get("lastDailyCountdownDay")?.day;

test("tips, a league mate's own game last, midnight: the same league on both", async () => {
	await createArenaLeague(LEADER);
	await league.setGameAttributes({ nbaCalendar: true });
	await phase.newPhase(PHASE.REGULAR_SEASON, conditions);
	// To a night with games at a few different times.
	let today = await season.getSchedule(true);
	while (new Set(today.map(({ tip }) => tip)).size < 3 || today.length < 6) {
		await game.play(1, conditions);
		today = await season.getSchedule(true);
	}
	const { day, date } = today[0]!;
	today.sort((a, b) => a.tip! - b.tip!);

	// Two users: one leaves his games to the clock, the other plays his own.
	const atTip = today[0]!;
	const own = today[1]!;
	await league.setGameAttributes({
		userTid: atTip.homeTid,
		userTids: [atTip.homeTid, own.awayTid],
	});
	const t = (await idb.cache.teams.get(atTip.homeTid))!;
	t.simAtTip = true;
	await idb.cache.teams.put(t);
	await idb.cache.flush();
	const mate = await connectLeague(MATE);
	await copyInto(idb.league, mate);
	mate.close();

	const clockOf = ({ fromEt }: ClockDay): LeagueClock => ({
		opensAt: 1_000_000,
		closesAt: 1_000_000 + 20 * 60_000,
		fromEt,
	});
	const start = (await getClockDay())!;
	const clock = clockOf(start);
	assert.strictEqual(start.fromEt, clockFrom(today.map(({ tip }) => tip!)));
	assert.deepEqual(
		start.tips.toSorted((a, b) => a - b),
		today.filter(({ gid }) => gid !== own.gid).map(({ tip }) => tip),
	);
	assert.isFalse(start.begun);
	assert.isFalse(start.due);

	// The device in charge: every tip as it comes.
	const steps: { payloads: string[]; day: ClockDay }[] = [];
	const tips = [...new Set(start.tips)].sort((a, b) => a - b);
	for (const through of tips) {
		const payloads = await captureWrites(() =>
			simTips({ key: start.key, through, clock, speed3d: 1.5 }, conditions),
		);
		const now = (await getClockDay())!;
		steps.push({ payloads, day: now });
		assert.isTrue(now.begun);
		assert.strictEqual(now.key, start.key);
		assert.deepEqual(
			now.tips,
			start.tips.filter((tip) => tip > through),
		);
		// (Nothing left due: a second look sims nothing.)
		const again = await captureWrites(() =>
			simTips({ key: start.key, through, clock }, conditions),
		);
		assert.lengthOf(again, 0);
	}
	assert.isUndefined(await idb.cache.games.get(own.gid));
	assert.notEqual(counted(), day);

	// The league mate's device: the same day and clock after each.
	await loadLeague(MATE);
	const nextRunAt = Date.now() + 60_000;
	setRoomAutoPlay({
		enabled: true,
		nextRunAt,
		rules: [],
		scheduleRules: [],
		clock,
	});
	for (const step of steps) {
		await applyPayloads(step.payloads);
		const mine = (await getClockDay())!;
		assert.deepEqual(mine, step.day);
		for (let now = clock.opensAt; now <= clock.closesAt; now += 1000) {
			assert.strictEqual(
				formatClock(clockOf(mine), now),
				formatClock(clock, now),
			);
		}
	}
	// He plays his: the last of the day, which waits for midnight all the same.
	const up = await captureWrites(() => game.play(1, conditions, own.gid));
	assert.isDefined(await idb.cache.games.get(own.gid));
	assert.strictEqual(g.get("dayCloseDue")?.day, day);
	assert.notEqual(counted(), day);
	assert.strictEqual(await season.getCalendarDate(), date);
	const held = (await getClockDay())!;
	assert.isTrue(held.due);
	assert.strictEqual(held.key, start.key);
	assert.strictEqual(held.fromEt, start.fromEt);
	assert.isTrue((await getAutoPlayPreview()).upcomingDays[0]!.held);
	const shown = await (dailySchedule as any).load({
		inputs: { season: g.get("season"), today: true },
		updateEvents: new Set(["firstRun"]),
		prevInputs: undefined,
		prevOutput: {},
		conditions,
	});
	assert.strictEqual(shown.day, day);
	assert.isTrue(shown.isToday);

	// The device in charge gets it, and ends the day.
	await loadLeague(LEADER);
	await applyPayloads(up);
	assert.deepEqual(await getClockDay(), held);
	const down = await captureWrites(() => closeClockDay(start.key, conditions));
	assert.isUndefined(g.get("dayCloseDue"));
	assert.strictEqual(counted(), day);
	const next = (await getClockDay())!;
	assert.notEqual(next.key, start.key);
	// (Ended once: another look at the old day does nothing.)
	assert.lengthOf(
		await captureWrites(() => closeClockDay(start.key, conditions)),
		0,
	);
	const leader = await dump(idb.league);

	await loadLeague(MATE);
	await applyPayloads(down);
	assert.deepEqual(await getClockDay(), next);
	assert.deepEqual(differences(leader, await dump(idb.league)), []);

	// Each game knows when it tipped, on the room's clock.
	for (const row of today) {
		const played = (await idb.cache.games.get(row.gid))!;
		assert.strictEqual(played.tip, row.tip);
		if (row.gid === own.gid) {
			assert.isUndefined(played.onClock);
		} else {
			assert.strictEqual(
				played.onClock!.tipAt,
				Math.round(clockReaches(clock, row.tip!)),
			);
			assert.strictEqual(clockGame(played)!.speed, 1.5);
		}
	}
}, 600_000);

test("midnight with games not simmed yet (his to play, and never played): the day and all of it", async () => {
	clearRoomAutoPlay();
	const start = (await getClockDay())!;
	const today = await season.getSchedule(true);
	const clock: LeagueClock = {
		opensAt: 1_000_000,
		closesAt: 1_000_000 + 20 * 60_000,
		fromEt: start.fromEt,
	};
	const first = Math.min(...start.tips);
	await simTips({ key: start.key, through: first, clock }, conditions);
	await closeClockDay(start.key, conditions);
	for (const { gid } of today) {
		assert.isDefined(await idb.cache.games.get(gid));
	}
	assert.strictEqual(counted(), today[0]!.day);
	assert.isUndefined(g.get("dayCloseDue"));
}, 600_000);

test("a day stop is behind a day under way", async () => {
	const today = await season.getSchedule(true);
	const { day } = today[0]!;
	await league.setGameAttributes({ simStopDays: String(day) });
	assert.isTrue((await getClockDay())!.atStop);
	await game.play(1, conditions, today[0]!.gid);
	assert.isFalse((await getClockDay())!.atStop);
}, 600_000);
