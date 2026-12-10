import { assert, describe, test } from "vitest";
import { readVersion } from "./catchUpBeats.ts";
import { SCHOOL_TID_OFFSET } from "../../../../common/college.ts";

const game = (gid: number, tid: number, date: string, playoffs?: boolean) => ({
	store: "games" as const,
	id: gid,
	type: "put" as const,
	value: {
		gid,
		season: 2027,
		day: gid,
		date,
		playoffs,
		teams: [{ tid }, { tid: tid + 1 }],
		won: { tid },
		lost: { tid: tid + 1 },
	},
});

describe("readVersion", () => {
	test("a sim day: its last night, pro and college games, the top news", () => {
		const read = readVersion("playMenu.sim", {
			changes: [
				game(1, 0, "2027-01-11"),
				game(2, 2, "2027-01-12"),
				game(3, SCHOOL_TID_OFFSET + 4, "2027-01-12"),
				{
					store: "events",
					id: 1,
					type: "put",
					value: {
						eid: 1,
						type: "injured",
						text: "a",
						season: 2027,
						score: 12,
					},
				},
				{
					store: "events",
					id: 2,
					type: "put",
					value: {
						eid: 2,
						type: "playerFeat",
						text: "b",
						season: 2027,
						score: 25,
					},
				},
				{
					store: "events",
					id: 3,
					type: "put",
					value: { eid: 3, type: "injured", text: "c", season: 2027, score: 3 },
				},
			],
		} as any);
		assert.strictEqual(read.games, 2);
		assert.strictEqual(read.collegeGames, 1);
		assert.strictEqual(read.date, "2027-01-12");
		assert.strictEqual(read.season, 2027);
		assert.strictEqual(read.headline?.eid, 2);
	});

	test("a game rewritten by an edit is not a game played", () => {
		const read = readVersion("main.saveReplayShots", {
			changes: [game(1, 0, "2027-01-11")],
		} as any);
		assert.strictEqual(read.games, undefined);
	});

	test("a new phase", () => {
		const read = readVersion("playMenu.untilPlayoffs", {
			changes: [
				{
					store: "gameAttributes",
					id: "phase",
					type: "put",
					value: { key: "phase", value: 3 },
				},
				{
					store: "gameAttributes",
					id: "season",
					type: "put",
					value: { key: "season", value: 2027 },
				},
			],
		} as any);
		assert.strictEqual(read.phase, 3);
		assert.strictEqual(read.season, 2027);
	});
});
