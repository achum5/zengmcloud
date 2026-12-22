import { schoolTid, sidOfTid } from "../../../common/college.ts";
import {
	legacyRid,
	putLegacySchoolSeason,
	schoolSeasonOf,
} from "../../../test/college/schoolSeasons.ts";
import { assert, beforeEach, test } from "vitest";
import { mockIDBLeague, resetCache, resetG } from "../../../test/helpers.ts";
import { idb } from "../../db/index.ts";
import { changeTracker } from "../../db/changeTracker.ts";
import { applyChangeset, captureChangeset } from "../sync/changeset.ts";
import { saveCollegeSchedule } from "../../../test/college/schedule.ts";
import { makeSchools } from "./setup.ts";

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
	// One of a season's games, as BBGM's schedule maker makes it.
	const schedule = [
		{
			gid: 2025 * 100000,
			day: 20,
			homeTid: schoolTid(school.sid),
			awayTid: schoolTid(schools[1]!.sid),
			kind: "reg" as const,
		},
	];

	await changeTracker.runCaptured(async () => {
		await idb.cache.schools.put(school);
		await putLegacySchoolSeason({
			rid: legacyRid(2025, school.sid),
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
		await idb.cache.schedule.put(schedule[0]!);
	});

	const changeset = overTheWire(await captureChangeset());
	const stores = new Set(changeset.changes.map((c: any) => c.store));
	// (A school is a row of teams, version 102.)
	for (const store of ["teams", "teamSeasons", "teamStats", "schedule"]) {
		assert.isTrue(stores.has(store), store);
	}
	const schoolChange = changeset.changes.find((c: any) => c.store === "teams");
	assert.strictEqual(schoolChange.id, schoolTid(school.sid));

	// Another device, without any of it.
	changeTracker.disable();
	changeTracker.reset();
	resetG();
	await resetCache({});
	// (A college game is looked for on disk: here, none.)
	idb.league = mockIDBLeague();
	await applyChangeset(changeset, { refreshUI: false });
	// @ts-expect-error
	idb.league = undefined;

	assert.strictEqual(
		(await idb.cache.schools.get(school.sid))?.name,
		school.name,
	);
	assert.strictEqual((await schoolSeasonOf(school.sid, 2025))?.won, 1);
	assert.strictEqual(
		(await idb.cache.schedule.get(schedule[0]!.gid))?.homeTid,
		schedule[0]!.homeTid,
	);
});

test("a full schedule: 31 games each, nobody twice on a day", async () => {
	resetG();
	await resetCache();
	const { schools } = makeSchools();
	const schedule = await saveCollegeSchedule(schools);
	const games = new Map<number, number>();
	const busy = new Set<string>();
	for (const game of schedule) {
		for (const sid of [game.homeTid, game.awayTid].map(sidOfTid)) {
			games.set(sid, (games.get(sid) ?? 0) + 1);
			const key = `${sid}-${game.day}`;
			assert.isFalse(busy.has(key), key);
			busy.add(key);
		}
	}
	const counts = [...games.values()];
	assert.strictEqual(games.size, schools.length);
	assert.isAtLeast(Math.min(...counts), 29);
	// (An odd number of schools: one plays a 32nd game, as the 2026-27 limit
	// allows.)
	assert.isAtMost(Math.max(...counts), 32);
	assert.isAtMost(counts.filter((n) => n > 31).length, 1);
});
