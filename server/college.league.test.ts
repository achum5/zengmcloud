import { afterAll, assert, beforeAll, test } from "vitest";
import { collegeDayDate, sidOfTid } from "../src/common/college.ts";
import { PHASE } from "../src/common/constants.ts";
import type { OrderAnswer, OwnAttributes } from "../src/common/leagueServer.ts";
import { makeSeededRandom } from "../src/common/random.ts";
import { newRule, type ScheduleRule } from "../src/common/scheduleTime.ts";
import { conditions, createLeague } from "../src/test/college/proCollegeRun.ts";
import { collegeDayMap } from "../src/worker/core/collegeLevel/proDays.ts";
import { collegeGidsTonight } from "../src/worker/core/collegeLevel/season.ts";
import { league, phase, season } from "../src/worker/core/index.ts";
import { setAfterActionHook } from "../src/worker/core/sync/afterActionHook.ts";
import {
	setClockGamesSimmedHook,
	setLiveHoldHook,
} from "../src/worker/core/sync/liveBroadcastHook.ts";
import { serializeChangeset } from "../src/worker/core/sync/serialize.ts";
import {
	setRoomAgreedToStopCheck,
	setRoomReadyRefresher,
	setTradeDeadlineGateActive,
} from "../src/worker/core/sync/tradeDeadlineGate.ts";
import { changeTracker } from "../src/worker/db/changeTracker.ts";
import { connectMeta, idb } from "../src/worker/db/index.ts";
import { env } from "../src/worker/util/env.ts";
import { g } from "../src/worker/util/index.ts";
import { look } from "./autoPlay.ts";
import { Boards, hear, playOrder, type Turn } from "./calls.ts";
import { hashOfKey } from "./key.ts";
import { openCopy, packCopy, play, takeOverHooks } from "./league.ts";

// A LEAGUE WITH A COLLEGE LEVEL, on a server of its own.

const realRandom = Math.random;
const key = hashOfKey("team 1");
let turn: Turn;

beforeAll(async () => {
	await import(/* @vite-ignore */ "fake-indexeddb/auto" as string);
	Math.random = makeSeededRandom(23);
	(idb as any).league = undefined;
	(idb as any).meta = await connectMeta();
	takeOverHooks();
	await createLeague(1, true);
	await phase.newPhase(PHASE.REGULAR_SEASON, conditions);
	await league.setGameAttributes({ userTids: [0, 1], spectator: false });
	// The college opener goes with the pros' first day.
	const year = g.get("season");
	const opener = Math.min(
		...(await idb.cache.collegeSchedule()).map((row) => row.day),
	);
	const map = collegeDayMap(year)!;
	await league.setGameAttributes({
		collegeDayMaps: {
			[year]: {
				...map,
				days: map.days.map((day, i) => (i < opener ? 1 : Math.max(2, day))),
			},
		},
	});
	await openCopy(await packCopy(0));
	turn = {
		people: {
			list: [
				{
					id: "gm",
					name: "GM",
					team: { tid: 1 },
					devices: [{ key: hashOfKey(key), uid: "gm" }],
				},
			],
			passwords: [],
			wrong: [],
		},
		ownerKey: "owner",
		devicesCalled: async () => [],
		putPhone: async () => {},
		boards: new Boards({
			readyUps: async () => ({}),
			faBoards: async () => ({}),
			draftBoards: async () => ({}),
		}),
	};
}, 600_000);

afterAll(() => {
	Math.random = realRandom;
	idb.cache.stopAutoFlush();
	env.onServer = false;
	setAfterActionHook(async () => false);
	setClockGamesSimmedHook(async () => {});
	setLiveHoldHook(undefined);
	setTradeDeadlineGateActive(false);
	setRoomAgreedToStopCheck(undefined);
	setRoomReadyRefresher(undefined, undefined);
	changeTracker.disable();
	changeTracker.reset();
});

const press = async (label: string, param: unknown, own: OwnAttributes) => {
	const [type, name] = label.split(".");
	const heard = await hear(
		{
			id: `${label} ${param}`,
			tid: 0,
			at: Date.now(),
			name: "call",
			param: serializeChangeset({ type, name, param, tid: 1, own }),
			key,
		},
		turn.people,
	);
	let answer!: OrderAnswer;
	const { records } = await play(async () => {
		answer = (await playOrder(heard, turn)).answer;
	});
	return { why: answer.ok ? undefined : answer.why, records };
};

test("a GM has the next game of their school played, to watch or not", async () => {
	const games = await idb.cache.collegeSchedule();
	const [first, second, other] = await collegeGidsTonight();
	const schoolIn = (gid: number) =>
		sidOfTid(games.find((game) => game.gid === gid)!.homeTid);

	for (const [label, gid] of [
		["actions.simGame", first!],
		["actions.liveGame", second!],
	] as const) {
		const { why, records } = await press(label, gid, {
			followSid: schoolIn(gid),
		});
		assert.isUndefined(why, label);
		assert.isAbove(records, 0);
		assert(await idb.merged.games.get(gid), label);
	}
	const { why } = await press("actions.simGame", other, {
		followSid: schoolIn(first!),
	});
	assert.equal(why, "You can only sim your own team's game.");
}, 60_000);

test("a date only college plays on is simmed as it comes, when auto play says so", async () => {
	// (The pros' next night is two dates after college's.)
	const year = g.get("season");
	const night = Math.min(
		...(await idb.cache.collegeSchedule()).map((row) => row.day),
	);
	const schedule = await idb.cache.schedule.getAll();
	const next = Math.min(...schedule.map((row) => row.day));
	for (const row of schedule) {
		await idb.cache.schedule.put({
			...row,
			date: collegeDayDate(year, night + 2 + row.day - next),
		});
	}
	await league.setGameAttributes({
		nbaCalendar: true,
		collegeDayMaps: {
			[year]: {
				dated: true,
				days: collegeDayMap(year)!.days.map((_, i) =>
					i + 1 < night ? next - 1 : next + Math.max(0, i + 1 - night - 2),
				),
			},
		},
	});
	const now = new Date(2026, 11, 21, 12, 5).getTime();
	const on = (rule: Partial<ScheduleRule>) =>
		look(
			{
				enabled: true,
				rules: [{ ...newRule(), everyMinutes: 60, ...rule }],
				timeZone: "America/New_York",
			},
			now,
		);
	for (const mode of ["every", "clock"] as const) {
		const waits = (await on({ mode }))!;
		assert.isUndefined(waits.due);
		const goes = (await on({ mode, collegeAtOnce: true }))!;
		assert.strictEqual(goes.due!.at, now);
		assert.strictEqual(goes.shown.clock !== undefined, mode === "clock");
	}
	const before = (await idb.cache.collegeSchedule()).length;
	await (await on({ mode: "every", collegeAtOnce: true }))!.due!.run();
	const left = await idb.cache.collegeSchedule();
	assert.isBelow(left.length, before);
	assert.isTrue(left.every((row) => row.day > night));
	assert.strictEqual((await season.getSchedule())[0]!.day, next);
}, 120_000);
