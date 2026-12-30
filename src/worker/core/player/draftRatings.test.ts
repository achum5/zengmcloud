import { afterEach, assert, beforeEach, describe, test } from "vitest";
import { PHASE, PLAYER } from "../../../common/constants.ts";
import { mockIDBLeague, resetCache, resetG } from "../../../test/helpers.ts";
import { draft, player } from "../index.ts";
import { idb } from "../../db/index.ts";
import { g, helpers } from "../../util/index.ts";
import { DEFAULT_LEVEL } from "../../../common/budgetLevels.ts";
import {
	draftedOffFirstRow,
	draftRatingsFromRows,
	schoolTid,
} from "../../../common/college.ts";
import type { DraftPick, Player } from "../../../common/types.ts";
import {
	upgradeLegacyChanges,
	upgradeLegacySnapshotStores,
} from "../sync/normalizeRecords.ts";
import { buildNotifications } from "../sync/notifications.ts";

// Draft History's "At Draft" is p.draft.ovr/pot: his ratings as the draft
// took him. A player who went to school first used to keep the numbers from
// when he was last a prospect, out of high school (Alex 12-21: Kiyan Anthony
// 28/56 "At Draft", his 2026 freshman row, drafted off his 2027 44/64).

const schoolPlayer = () => {
	g.setWithoutSavingToDB("season", 2026);
	const p = {
		pid: 0,
		...player.generate(PLAYER.UNDRAFTED, 18, 2027, false, DEFAULT_LEVEL),
	} as Player;
	p.ratings[0].season = 2026;
	p.tid = schoolTid(5);
	(p as any).school = { sid: 5, year0: 2026 };
	return p;
};

beforeEach(() => {
	resetG();
});

describe("draft numbers follow his ratings till a team takes him", () => {
	test("at school, each year's development", async () => {
		const p = schoolPlayer();
		await player.develop(p, 0);
		const first = { ovr: p.ratings[0].ovr, pot: p.ratings[0].pot };
		g.setWithoutSavingToDB("season", 2027);
		player.addRatingsRow(p);
		await player.develop(p, 1);
		const now = p.ratings.at(-1)!;
		assert.strictEqual(p.draft.ovr, now.ovr);
		assert.strictEqual(p.draft.pot, now.pot);
		assert.deepEqual(p.draft.skills, now.skills);
		assert.notDeepEqual(
			{ ovr: p.draft.ovr, pot: p.draft.pot },
			first,
			"(a year at school moved him)",
		);
	});

	test("once drafted, development leaves them be", async () => {
		const p = schoolPlayer();
		await player.develop(p, 0);
		const atDraft = { ovr: p.draft.ovr, pot: p.draft.pot };
		p.tid = 3;
		p.draft.round = 1;
		g.setWithoutSavingToDB("season", 2027);
		player.addRatingsRow(p);
		await player.develop(p, 1);
		assert.deepEqual({ ovr: p.draft.ovr, pot: p.draft.pot }, atDraft);
	});
});

// Alex 12-30: "With the 2nd pick in the 2028 draft, the New York Knicks select
// Elzie Harrington (31, 56)" - his 2026 freshman row. The pick set his draft
// numbers back to his first season's.
describe("a team takes him", () => {
	const threeYears = {
		school: { sid: 5, year0: 2024, exit: "draft" },
		rows: [
			{ season: 2024, ovr: 31, pot: 56, skills: [] },
			{ season: 2025, ovr: 41, pot: 63, skills: [] },
			{ season: 2026, ovr: 55, pot: 69, skills: ["3"] },
		],
	};

	afterEach(() => {
		// @ts-expect-error
		idb.league = undefined;
	});

	test("his draft numbers, and the news of the pick, are his latest row's", async () => {
		g.setWithoutSavingToDB("season", 2026);
		g.setWithoutSavingToDB("phase", PHASE.DRAFT);
		g.setWithoutSavingToDB("collegeLevel", true);
		const p = {
			pid: 7,
			...player.generate(PLAYER.UNDRAFTED, 21, 2026, false, DEFAULT_LEVEL),
		} as Player;
		(p as any).school = threeYears.school;
		p.ratings = threeYears.rows.map((row) => ({
			...helpers.deepCopy(p.ratings[0]),
			...row,
		})) as any;
		await resetCache({ players: [p] });
		idb.league = mockIDBLeague();

		const dp: DraftPick = {
			dpid: 0,
			tid: 3,
			originalTid: 3,
			round: 1,
			pick: 2,
			season: 2026,
		};
		await idb.cache.draftPicks.put(dp);
		await draft.selectPlayer(dp, 7);

		const drafted = (await idb.cache.players.get(7))!;
		assert.strictEqual(drafted.tid, 3);
		assert.strictEqual(drafted.draft.ovr, 55);
		assert.strictEqual(drafted.draft.pot, 69);
		assert.deepEqual(drafted.draft.skills, ["3"]);

		const notices = await buildNotifications(
			"playMenu.onePick",
			{
				changes: [
					{ store: "players", id: 7, type: "put", value: drafted },
					{
						store: "events",
						id: 1,
						type: "put",
						value: { eid: 1, type: "draft", pids: [7], tids: [3] },
					},
				],
			},
			{} as any,
		);
		const pick = notices.find((n) => n.title === "Draft pick");
		assert.include(pick?.body ?? "", "(55, 69)");
	});

	test("one an older build took: put right on its way in from the room", async () => {
		const taken = () => ({
			pid: 7,
			tid: 3,
			school: threeYears.school,
			contracts: [],
			draft: { year: 2026, round: 1, pick: 2, ovr: 31, pot: 56, skills: [] },
			ratings: threeYears.rows,
		});
		const right = { ...taken().draft, ovr: 55, pot: 69, skills: ["3"] };

		const value = taken();
		const [change] = await upgradeLegacyChanges([
			{ store: "players", id: 7, type: "put", value },
		]);
		assert.deepEqual((change as any).value.draft, right);
		assert.strictEqual(value.draft.ovr, 31, "(this device's own copy is left)");

		const stores: Record<string, unknown[]> = { players: [taken()] };
		upgradeLegacySnapshotStores(stores);
		assert.deepEqual((stores.players![0] as any).draft, right);

		// This build's own picks are as they are, a freshman's too.
		const now = { ...taken(), draft: right };
		assert.isFalse(draftedOffFirstRow(now));
		assert.isFalse(
			draftedOffFirstRow({ ...taken(), ratings: [{ ...threeYears.rows[2]! }] }),
		);
		const changes = [
			{ store: "players", id: 7, type: "put", value: now } as const,
		];
		assert.strictEqual(await upgradeLegacyChanges(changes), changes as any);
	});
});

describe("draftRatingsFromRows (the version 111 upgrade)", () => {
	const rows = [
		{ season: 2026, ovr: 28, pot: 56, skills: [] },
		{ season: 2027, ovr: 44, pot: 64, skills: ["3"] },
		{ season: 2028, ovr: 45, pot: 60, skills: ["3"] },
	];
	const stale = () => ({ year: 2027, ovr: 28, pot: 56, skills: [] });

	test("left school for the draft: his draft year's row", () => {
		const p = {
			tid: 2,
			school: { exit: "draft" },
			draft: stale(),
			ratings: rows,
		};
		assert.isTrue(draftRatingsFromRows(p));
		assert.deepEqual(p.draft, {
			year: 2027,
			ovr: 44,
			pot: 64,
			skills: ["3"],
		});
		assert.isFalse(draftRatingsFromRows(p), "(once)");
	});

	test("still at school: his latest row", () => {
		const p = {
			tid: schoolTid(1),
			school: {},
			draft: { ...stale(), year: 2029 },
			ratings: rows,
		};
		assert.isTrue(draftRatingsFromRows(p));
		assert.strictEqual(p.draft.ovr, 45);
	});

	test("never at school, or graduated: as they were", () => {
		for (const p of [
			{ tid: 2, draft: stale(), ratings: rows },
			{
				tid: PLAYER.RETIRED,
				school: { exit: "graduated" },
				draft: stale(),
				ratings: rows,
			},
		]) {
			assert.isFalse(draftRatingsFromRows(p));
			assert.strictEqual(p.draft.ovr, 28);
		}
	});
});
