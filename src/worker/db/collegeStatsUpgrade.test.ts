import "fake-indexeddb/auto";
import { openDB } from "@dumbmatter/idb";
import { assert, test } from "vitest";
import { schoolTid } from "../../common/college.ts";
import connectLeague from "./connectLeague.ts";

// League database version 92: the old collegeStats store's rows move onto
// the players as pro stats rows (school tids), and the store goes away.
test("v91 college stat lines become stats rows on the players", async () => {
	const lid = 9192;
	const old = await openDB(`league${lid}`, 91, {
		upgrade(db) {
			db.createObjectStore("players", { keyPath: "pid", autoIncrement: true });
			db.createObjectStore("collegeStats", { keyPath: "rid" });
		},
	});
	await old.put("players", {
		pid: 1,
		tid: -2,
		stats: [{ tid: 4, season: 2027, playoffs: false, gp: 70, pts: 900 }],
		statsTids: [4],
	});
	const stats = Array.from({ length: 30 }, (_, i) => i + 1);
	await old.put("collegeStats", {
		rid: "2026-5-1",
		pid: 1,
		season: 2026,
		sid: 5,
		gp: 32,
		stats,
	});
	await old.put("collegeStats", {
		rid: "2025-5-1",
		pid: 1,
		season: 2025,
		sid: 5,
		gp: 30,
		stats,
	});
	// A row for a player who is gone is dropped with the store.
	await old.put("collegeStats", {
		rid: "2026-5-2",
		pid: 2,
		season: 2026,
		sid: 5,
		gp: 3,
		stats,
	});
	old.close();

	const db = await connectLeague(lid);
	assert.isFalse(db.objectStoreNames.contains("collegeStats" as any));
	assert.isTrue(
		(db.transaction("players").store.indexNames as any).contains(
			"school.year0",
		),
	);
	const p: any = await db.get("players", 1);
	assert.deepStrictEqual(
		p.stats.map((row: any) => [row.season, row.tid, row.yearsWithTeam]),
		[
			[2025, schoolTid(5), 1],
			[2026, schoolTid(5), 2],
			[2027, 4, undefined],
		],
	);
	assert.strictEqual(p.stats[0].gp, 30);
	assert.strictEqual(p.stats[0].gs, 1);
	assert.strictEqual(p.stats[1].playoffs, false);
	assert.includeMembers(p.statsTids, [4, schoolTid(5)]);
	db.close();
});
