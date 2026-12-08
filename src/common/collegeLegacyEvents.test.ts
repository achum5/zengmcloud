import { assert, test } from "vitest";
import { isCollegeEvent, upgradeLegacyCollegeEvent } from "./college.ts";

// An older build's college news, on BBGM's own event types (DB version 105).

test("an older build's school signings become textless freeAgent events", () => {
	const recruit: any = {
		type: "collegeSigned",
		text: "",
		college: { pos: "PG", stars: 5, nil: 1200 },
		pids: [1],
		tids: [100003],
		season: 2026,
		score: 20,
	};
	assert.isTrue(upgradeLegacyCollegeEvent(recruit));
	assert.strictEqual(recruit.type, "freeAgent");
	assert.notProperty(recruit, "text");
	assert.deepStrictEqual(recruit.college, { pos: "PG", stars: 5, nil: 1200 });

	const transfer: any = {
		type: "collegeTransfer",
		text: "",
		college: { pos: "C" },
		pids: [2],
		tids: [100003, 100007],
		season: 2026,
	};
	assert.isTrue(upgradeLegacyCollegeEvent(transfer));
	assert.strictEqual(transfer.type, "freeAgent");
	assert.deepStrictEqual(transfer.tids, [100003, 100007]);
	assert.deepStrictEqual(transfer.college, { pos: "C" });
});

test("the rest keep their payload, on BBGM's types", () => {
	for (const [from, to] of [
		["collegeDeclared", "draft"],
		["collegeAward", "award"],
		["collegeFeat", "playerFeat"],
		["collegeHallOfFame", "hallOfFame"],
	]) {
		const event: any = {
			type: from,
			text: "",
			college: { pos: "G" },
			pids: [1],
			tids: [100001],
			season: 2026,
		};
		assert.isTrue(upgradeLegacyCollegeEvent(event));
		assert.strictEqual(event.type, to);
		assert.strictEqual(event.text, "");
		assert.deepStrictEqual(event.college, { pos: "G" });
	}
});

test("pro events and conference moves are left as they are", () => {
	const pro: any = { type: "freeAgent", pids: [1], tids: [3], season: 2026 };
	assert.isFalse(upgradeLegacyCollegeEvent(pro));
	const realign: any = { type: "collegeRealign", text: "x", tids: [100001] };
	assert.isFalse(upgradeLegacyCollegeEvent(realign));
	assert.strictEqual(realign.type, "collegeRealign");
});

test("college news is a school's, by its tids", () => {
	assert.isTrue(isCollegeEvent({ tids: [100001] }));
	assert.isTrue(isCollegeEvent({ tids: [100001, 100002] }));
	assert.isFalse(isCollegeEvent({ tids: [3] }));
	assert.isFalse(isCollegeEvent({}));
});
