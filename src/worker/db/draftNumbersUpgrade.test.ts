import "fake-indexeddb/auto";
import { openDB } from "@dumbmatter/idb";
import { assert, test } from "vitest";
import connectLeague from "./connectLeague.ts";

// A build before version 111 set a pick's draft numbers back to his first
// season's at school (draft/selectPlayer.ts). A league already on 110 has
// them put right: his ratings the year he was drafted.
test("version 111 puts right the picks of a league on 110", async () => {
	const lid = 110;
	const old = await openDB(`league${lid}`, 110, {
		upgrade(db) {
			db.createObjectStore("gameAttributes", { keyPath: "key" });
			const players = db.createObjectStore("players", {
				keyPath: "pid",
				autoIncrement: true,
			});
			players.createIndex("tid", "tid");
		},
	});
	const ratings = [
		{ season: 2026, ovr: 31, pot: 56, skills: [] },
		{ season: 2027, ovr: 41, pot: 63, skills: [] },
		{ season: 2028, ovr: 55, pot: 69, skills: ["3"] },
		{ season: 2029, ovr: 60, pot: 70, skills: ["3", "B"] },
	];
	const firstRow = { year: 2028, round: 1, ovr: 31, pot: 56, skills: [] };
	await old.put("players", {
		pid: 1,
		tid: 19,
		school: { sid: 6, exit: "draft" },
		draft: firstRow,
		ratings,
	});
	// Never at school: as he is.
	await old.put("players", { pid: 2, tid: 19, draft: firstRow, ratings });
	old.close();

	const db = await connectLeague(lid);
	const p: any = await db.get("players", 1);
	assert.deepEqual(p.draft, {
		year: 2028,
		round: 1,
		ovr: 55,
		pot: 69,
		skills: ["3"],
	});
	assert.deepEqual((await db.get("players", 2))!.draft as any, firstRow);
	db.close();
});
