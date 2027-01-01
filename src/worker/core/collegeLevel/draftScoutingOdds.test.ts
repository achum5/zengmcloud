import { afterEach, assert, beforeEach, test } from "vitest";
import { COLLEGE_SEASONS, scoutedFuzz } from "../../../common/college.ts";
import { PLAYER } from "../../../common/constants.ts";
import { makeSeededRandom } from "../../../common/random.ts";
import { DEFAULT_LEVEL } from "../../../common/budgetLevels.ts";
import { mockIDBLeague, resetCache, resetG } from "../../../test/helpers.ts";
import { draft } from "../index.ts";
import { enableCollegeLevel } from "./setup.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import draftScouting, { ovrGainToDraft } from "../../views/draftScouting.ts";
import { gainsBetween, ovrNow } from "./setup.ts";
import { boardRows, draftBoardNow } from "./declare.ts";
import {
	comingDraftClass,
	expectedFromCollege,
	PROJECTED_IN,
	projectCollegeProspects,
} from "./draftClass.ts";
import { draftProjections } from "./draftProjection.ts";
import { collegeLevelPlayers } from "./players.ts";
import { startRecruitingClass } from "./recruiting.ts";

// Draft Scouting, the player page's draft odds and projected pick, and the
// decision to declare all go by one board, the scouts' (Alex, 2026-12-08:
// a #4 on Draft Scouting showed "7%, proj. pick 59"), and the scouts learn
// a college player with every season he plays.

const SEASON = 2026;
const realRandom = Math.random;

beforeEach(async () => {
	resetG();
	g.setWithoutSavingToDB("season", SEASON);
	g.setWithoutSavingToDB("collegeLevel", true);
	idb.meta = {
		get: async () => undefined,
		put: async () => {},
	} as any;
	await resetCache({});
	idb.league = mockIDBLeague();
	Math.random = makeSeededRandom(2);
});
afterEach(() => {
	Math.random = realRandom;
});

test("Draft Scouting shows each prospect now, with his ovr projected to his draft", () => {
	const at = (rowSeason: number, ovr: number) => ({
		born: { year: 2008 },
		ratings: [{ season: rowSeason, ovr }],
	});
	// A college freshman now, listed in next year's class: a season's growth
	// at his age, "36 (40)".
	assert.strictEqual(
		ovrGainToDraft(at(2026, 36), 2027, 2026),
		Math.round(36 + gainsBetween(2008, 2026, 2027)) - 36,
	);
	assert.isAbove(ovrGainToDraft(at(2026, 36), 2027, 2026), 2);
	// A prospect whose ratings are his draft's (a pro league's, a recruit's
	// freshman ones): shown now, that draft's in parentheses.
	assert.strictEqual(
		ovrGainToDraft(at(2027, 42), 2027, 2026),
		42 - ovrNow(42, 2008, 2027, 2026),
	);
	// This season's class: one number.
	assert.strictEqual(ovrGainToDraft(at(2026, 36), 2026, 2026), 0);
});

test("the scouts' error shrinks by sqrt(2) a season", () => {
	assert.strictEqual(scoutedFuzz(8, 0), 8);
	assert.approximately(scoutedFuzz(8, 2), 4, 1e-9);
	assert.approximately(scoutedFuzz(-8, 4), -2, 1e-9);
});

test(
	"Draft Scouting's order is the board's: projected picks go up down the list, and everyone has odds",
	{ timeout: 600_000 },
	async () => {
		for (let year = SEASON; year < SEASON + 3; year++) {
			await draft.genPlayers(year, DEFAULT_LEVEL);
		}
		await enableCollegeLevel();
		const board = await draftBoardNow();
		const out: any = await (draftScouting as any).load({
			updateEvents: new Set(["firstRun"]),
			inputs: {},
			prevOutput: {},
			conditions: {},
		});
		const coming = out;
		assert.strictEqual(coming.season, board.draftSeason);
		assert.isAbove(coming.players.length, 40);
		let lastPick = 0;
		for (const row of coming.players) {
			const odds = board.odds.get(row.pid);
			assert.isDefined(odds, `${row.rank} has odds`);
			assert.isDefined(row.draftChance, `${row.rank} shows a chance`);
			assert.isAtLeast(odds!.pick, lastPick);
			lastPick = odds!.pick;
		}
		// The top of the list: lottery picks, nearly all going.
		for (const row of coming.players.slice(0, 10)) {
			assert.isAtMost(board.odds.get(row.pid)!.pick, 12);
			assert.isAbove(row.draftChance, 0.9);
		}

		// Fifth-years are in it for sure.
		const rows = await boardRows(board.draftSeason);
		const fifth = rows.find(
			(row) =>
				row.p.school &&
				board.draftSeason - row.p.school.year0 + 1 === COLLEGE_SEASONS,
		);
		assert.isDefined(fifth);
		const odds = board.odds.get(fifth!.p.pid)!;
		assert.strictEqual(odds.chance, 1);
		assert.isTrue(odds.final);

		// A senior is better known to the scouts than a freshman.
		const rms = (year: number) => {
			const fz = rows
				.filter(
					(row) =>
						row.p.school && g.get("season") - row.p.school.year0 + 1 === year,
				)
				.map((row) => row.p.ratings.at(-1)!.fuzz);
			return Math.sqrt(fz.reduce((a, b) => a + b * b, 0) / fz.length);
		};
		assert.isBelow(rms(4), rms(1) / 2);

		// One class at a time (the year dropdown), each prospect with his
		// school, class, every rating and, in the coming class, his projected
		// pick on the same board.
		assert.strictEqual(out.draftYears[0], board.draftSeason);
		assert.isAtLeast(out.draftYears.length, 3);
		for (const row of coming.players) {
			assert.strictEqual(row.ratingValues.length, out.ratingKeys.length);
			assert.isAbove(row.hgt, 60);
			if (row.school) {
				assert.include(["FR", "SO", "JR", "SR", "5TH"], row.classLabel);
				assert.isString(row.school.conf);
			}
		}
		// One number for his place and one for his pick, the same on every
		// page (Alex, 2026-12-09: #27 on Draft Scouting, "proj. pick 26" on
		// his page): the projected pick is a mock draft down the list, the
		// players above him likely to go (50%+) going first, so it's his rank
		// less those above him projected to go back to school.
		const shownClass = await comingDraftClass();
		let goingBack = 0;
		for (const row of coming.players) {
			const shown = shownClass.shown.get(row.pid)!;
			assert.strictEqual(shown.rank, row.rank);
			assert.strictEqual(shown.pick, row.rank - goingBack);
			const going = (row.draftChance ?? 1) >= PROJECTED_IN;
			if (going) {
				assert.strictEqual(row.proj.pick, shown.pick);
			} else {
				// (No pick in the mock for one going back.)
				assert.isUndefined(row.proj);
				goingBack += 1;
			}
		}
		assert.isAbove(goingBack, 0);
		// The top of the list: everyone going, so the pick is the rank.
		for (const row of coming.players.slice(0, 10)) {
			assert.strictEqual(row.proj.pick, row.rank);
		}

		// Those out of eligibility: 100% if they're in the class Draft
		// Scouting lists, else nothing (they finish their careers), not the
		// "Draft odds: 100%" every 5th-year in the country had.
		const listed = new Set(coming.players.map((row: any) => row.pid));
		const fifths = rows.filter(
			(row) =>
				row.p.school &&
				board.draftSeason - row.p.school.year0 + 1 === COLLEGE_SEASONS,
		);
		const inClass = fifths.filter((row) => listed.has(row.p.pid));
		assert.isAbove(inClass.length, 0);
		assert.isAbove(fifths.length, inClass.length * 5);
		for (const row of fifths) {
			const shownOdds = shownClass.odds.get(row.p.pid);
			if (listed.has(row.p.pid)) {
				assert.strictEqual(shownOdds?.chance, 1);
			} else {
				assert.isUndefined(shownOdds);
			}
		}

		// What a pick in it is worth goes by the same class: each of its college
		// players once, a prospect of that draft, by his chance of being in it.
		const expected = await expectedFromCollege(board.draftSeason);
		assert.isAbove(expected.length, 0);
		assert.strictEqual(
			new Set(expected.map((x) => x.p.pid)).size,
			expected.length,
		);
		for (const { p, chance } of expected) {
			assert.isTrue(listed.has(p.pid));
			assert.strictEqual(chance, shownClass.chances.get(p.pid) ?? 1);
			assert.strictEqual(p.tid, PLAYER.UNDRAFTED);
			assert.strictEqual(p.draft.year, board.draftSeason);
		}
		// Nobody knows who is in the one after.
		assert.deepStrictEqual(
			await expectedFromCollege(board.draftSeason + 1),
			[],
		);

		// A recruit on a mock draft (the Recruiting page's "Projected draft")
		// is in that draft's class on Draft Scouting.
		await startRecruitingClass();
		const recruits = (await collegeLevelPlayers()).filter(
			(p) => p.recruit && !p.recruit.transfer,
		);
		const mock = await draftProjections(recruits);
		assert.isAbove(mock.size, 5);
		const listedIn = new Map<number, number>();
		for (const [year, players] of (await projectCollegeProspects()).classes) {
			for (const p of players) {
				listedIn.set(p.pid, year);
			}
		}
		for (const [pid, proj] of mock) {
			assert.strictEqual(listedIn.get(pid), proj.year, `recruit ${pid}`);
		}

		const next: any = await (draftScouting as any).load({
			updateEvents: new Set(["firstRun"]),
			inputs: { focusSeason: board.draftSeason + 1 },
			prevOutput: {},
			conditions: {},
		});
		assert.strictEqual(next.season, board.draftSeason + 1);
		assert.isAbove(next.players.length, 40);
		// (Later classes' underclassmen are on the coming board with long
		// odds: no projected pick for them.)
		assert.isTrue(next.players.every((row: any) => row.proj === undefined));
	},
);
