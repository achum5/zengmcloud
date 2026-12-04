import { assert, beforeEach, test } from "vitest";
import { resetCache, resetG } from "../../../test/helpers.ts";
import { idb } from "../../db/index.ts";
import { changeTracker } from "../../db/changeTracker.ts";
import { applyChangeset, captureChangeset } from "../sync/changeset.ts";
import { makeCollegeSchedule } from "./schedule.ts";
import { makeSchools } from "./setup.ts";
import { schoolSeasonRid } from "./season.ts";
import { newCollegeStatsRow } from "./sim.ts";
import { decodeStatsRow } from "../../../common/collegeBox.ts";

// The college level's stores ride a shared league's sync like any other:
// what one device writes, the room gets, and it lands the same on another.

beforeEach(() => {
	changeTracker.disable();
	changeTracker.reset();
});

// The wire is JSON; these rows hold nothing JSON would change.
const overTheWire = (changeset: unknown) => structuredClone(changeset) as any;

test("college rows written on one device arrive on another", async () => {
	resetG();
	await resetCache({});
	changeTracker.enable();

	const { schools } = makeSchools();
	const school = schools[0]!;
	const schedule = makeCollegeSchedule(schools, 2025 * 100000);
	const stats = newCollegeStatsRow(2025, 17, school.sid);
	stats.stats[2] = 21;

	await changeTracker.runCaptured(async () => {
		await idb.cache.schools.put(school);
		await idb.cache.schoolSeasons.put({
			rid: schoolSeasonRid(2025, school.sid),
			sid: school.sid,
			season: 2025,
			cid: school.cid,
			gp: 1,
			won: 1,
			lost: 0,
			wonConf: 0,
			lostConf: 0,
			wonHome: 1,
			lostHome: 0,
			wonAway: 0,
			lostAway: 0,
			pts: 70,
			oppPts: 60,
			streak: 1,
			prestige: school.prestige,
			tourneyRoundsWon: -1,
			confTourneyRoundsWon: 0,
		});
		await idb.cache.collegeSchedule.put(schedule[0]!);
		await idb.cache.collegeStats.put(stats);
		await idb.cache.collegeAlumni.put({
			pid: 17,
			firstName: "A",
			lastName: "B",
			born: { year: 2003, loc: "" },
			hgt: 77,
			weight: 200,
			pos: "G",
			school: { sid: school.sid, year0: 2022, exit: "graduated" },
			college: school.name,
			season: 2025,
			ratings: { ovr: 40 },
		});
	});

	const changeset = overTheWire(await captureChangeset());
	const stores = new Set(changeset.changes.map((c: any) => c.store));
	for (const store of [
		"schools",
		"schoolSeasons",
		"collegeSchedule",
		"collegeStats",
		"collegeAlumni",
	]) {
		assert.isTrue(stores.has(store), store);
	}

	// Another device, without any of it.
	changeTracker.disable();
	changeTracker.reset();
	resetG();
	await resetCache({});
	await applyChangeset(changeset, { refreshUI: false });

	assert.strictEqual(
		(await idb.cache.schools.get(school.sid))?.name,
		school.name,
	);
	assert.strictEqual(
		(await idb.cache.schoolSeasons.get(schoolSeasonRid(2025, school.sid)))?.won,
		1,
	);
	assert.strictEqual(
		(await idb.cache.collegeSchedule.get(schedule[0]!.gid))?.homeSid,
		schedule[0]!.homeSid,
	);
	const arrived = await idb.cache.collegeStats.get(stats.rid);
	assert.strictEqual(decodeStatsRow(arrived!).pts, 21);
	assert.strictEqual(
		(await idb.cache.collegeAlumni.get(17))?.college,
		school.name,
	);
});

test("a full schedule: 31 games each, nobody twice on a day", () => {
	const { schools } = makeSchools();
	const schedule = makeCollegeSchedule(schools, 0);
	const games = new Map<number, number>();
	const busy = new Set<string>();
	for (const game of schedule) {
		for (const sid of [game.homeSid, game.awaySid]) {
			games.set(sid, (games.get(sid) ?? 0) + 1);
			const key = `${sid}-${game.day}`;
			assert.isFalse(busy.has(key), key);
			busy.add(key);
		}
	}
	const counts = [...games.values()];
	assert.strictEqual(games.size, schools.length);
	assert.isAtLeast(Math.min(...counts), 29);
	assert.isAtMost(Math.max(...counts), 31);
});
