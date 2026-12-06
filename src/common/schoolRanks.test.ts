import { assert, test } from "vitest";
import { pollRanks, schoolRecord, type SchoolPolls } from "./collegeTypes.ts";
import { helpers } from "./helpers.ts";
import { updateRecordForGameResult } from "./updateRecordForGameResult.ts";

const polls: SchoolPolls = {
	season: 2026,
	weeks: [
		{ day: 0, sids: [4, 7, 9] },
		{ day: 10, sids: [7, 4, 9], ranks: [1, 2, 2] },
	],
};

test("a school's rank now, and going into a game on a day", () => {
	assert.deepEqual(
		[...pollRanks(polls, 2026)],
		[
			[7, 1],
			[4, 2],
			[9, 2],
		],
	);
	// (The poll out before day 10's games is the preseason one.)
	assert.strictEqual(pollRanks(polls, 2026, 10).get(4), 1);
	assert.strictEqual(pollRanks(polls, 2026, 11).get(4), 2);
	// (Another season's: none kept.)
	assert.strictEqual(pollRanks(polls, 2025).size, 0);
});

test("a school's record shows its conference record once conference play starts", () => {
	assert.strictEqual(schoolRecord({ won: 7, lost: 1 }), "7-1");
	assert.strictEqual(
		schoolRecord({ won: 7, lost: 1, wonConf: 0, lostConf: 0 }),
		"7-1",
	);
	assert.strictEqual(
		schoolRecord({ won: 18, lost: 4, wonConf: 9, lostConf: 2 }),
		"18-4, 9-2 Conf",
	);
	// (A pro team's as BBGM's, even with conference wins on it.)
	assert.strictEqual(
		helpers.formatTeamRecord({ tid: 3, won: 18, lost: 4, wonConf: 9 }),
		"18-4",
	);
	assert.strictEqual(
		helpers.formatTeamRecord({
			tid: 100003,
			won: 18,
			lost: 4,
			wonConf: 9,
			lostConf: 2,
		}),
		"18-4, 9-2 Conf",
	);
});

test("a live conference game's result comes off and back on the conference record", () => {
	const t = { tid: 100003, won: 18, lost: 4, wonConf: 9, lostConf: 2 };
	const game = {
		kind: "conf",
		overtimes: 0,
		won: { tid: 100003, pts: 70 },
		lost: { tid: 100004, pts: 60 },
	};
	updateRecordForGameResult(t, game, false, -1);
	assert.deepEqual(t, {
		tid: 100003,
		won: 17,
		lost: 4,
		wonConf: 8,
		lostConf: 2,
	});
	updateRecordForGameResult(t, { ...game, kind: "reg" }, false, 1);
	assert.deepEqual(t, {
		tid: 100003,
		won: 18,
		lost: 4,
		wonConf: 8,
		lostConf: 2,
	});
});
