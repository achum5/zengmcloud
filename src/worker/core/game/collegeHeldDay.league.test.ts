import { afterAll, assert, beforeAll, test } from "vitest";
import { PHASE } from "../../../common/constants.ts";
import { makeSeededRandom } from "../../../common/random.ts";
import {
	conditions,
	createLeague,
} from "../../../test/college/proCollegeRun.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import { collegeDayMap } from "../collegeLevel/proDays.ts";
import { collegeGidsTonight } from "../collegeLevel/season.ts";
import { game, league, phase, season } from "../index.ts";
import dailySchedule from "../../views/dailySchedule.ts";

// The pros' last game of the day over and the day waiting for its end
// (dayClose.ts, the real clock's midnight): its college games are still
// tonight's, to watch or sim one at a time (Alex 12-23: no play button on
// Kentucky's game at 11:17 PM), and the rest are played as the day ends.

const importNode = (name: string) => import(/* @vite-ignore */ name);
const realRandom = Math.random;

beforeAll(async () => {
	await importNode("fake-indexeddb/auto");
	Math.random = makeSeededRandom(23);
	(idb as any).league = undefined;
	await createLeague(9741, true);
	await phase.newPhase(PHASE.REGULAR_SEASON, conditions);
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
}, 600_000);

const played = async (gid: number) =>
	(await idb.cache.games.get(gid)) ?? (await idb.league.get("games", gid));

afterAll(() => {
	Math.random = realRandom;
});

test("a college game of a day waiting for its end is played on its own, the rest as it ends", async () => {
	const tonight = await collegeGidsTonight();
	assert.isAbove(tonight.length, 1);
	const pros = await season.getSchedule(true);
	const day = pros[0]!.day;
	await game.play(1, conditions, undefined, undefined, {
		gids: pros.map((row) => row.gid),
		holdDayClose: true,
	});
	assert.strictEqual(g.get("dayCloseDue")?.day, day);

	// Still today, on the page too.
	assert.deepStrictEqual(await collegeGidsTonight(), tonight);
	const page = await (dailySchedule as any).load({
		inputs: { season: g.get("season"), today: true, college: true },
		updateEvents: new Set(["firstRun"]),
		prevInputs: undefined,
		prevOutput: {},
		conditions,
	});
	assert.isTrue(page.isToday);
	assert.strictEqual(page.upcoming.length, tonight.length);
	assert.strictEqual(page.previews.length, tonight.length);

	const [gid, ...rest] = tonight;
	await game.play(1, conditions, gid);
	assert.isDefined(await played(gid!));
	for (const other of rest) {
		assert.isUndefined(await played(other));
	}
	assert.strictEqual(g.get("dayCloseDue")?.day, day, "not ended by it");
	assert.deepStrictEqual(await collegeGidsTonight(), rest);

	const before = await played(gid!);
	await game.closeDay(conditions);
	assert.isUndefined(g.get("dayCloseDue"));
	assert.strictEqual(g.get("lastDailyCountdownDay")?.day, day);
	for (const other of rest) {
		assert.isDefined(await played(other));
	}
	assert.deepStrictEqual(await played(gid!), before);
	assert.isEmpty(
		(await collegeGidsTonight()).filter((x) => tonight.includes(x)),
	);
}, 300_000);
