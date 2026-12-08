import { afterEach, assert, beforeEach, test } from "vitest";
import { COLLEGE_SEASONS, scoutedFuzz } from "../../../common/college.ts";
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
		const coming = out.seasons[0];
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

		// Global Settings "One class, full detail": the class picked in the
		// dropdown only, each prospect with his school, class, every rating
		// and, in the coming class, his projected pick on the same board.
		idb.meta = {
			get: async (_store: string, key: string) =>
				key === "options" ? { draftScoutingDetailed: true } : undefined,
			put: async () => {},
		} as any;
		const load = async (focusSeason?: number) =>
			(await (draftScouting as any).load({
				updateEvents: new Set(["firstRun"]),
				inputs: { focusSeason },
				prevOutput: {},
				conditions: {},
			})) as any;
		const yearly = await load();
		assert.isTrue(yearly.detailed);
		assert.strictEqual(yearly.seasons.length, 1);
		assert.deepEqual(
			yearly.draftYears.slice(0, 3),
			out.seasons.slice(0, 3).map((info: any) => info.season),
		);
		const shown = yearly.seasons[0];
		assert.strictEqual(shown.season, board.draftSeason);
		assert.deepEqual(
			shown.players.map((row: any) => row.pid),
			coming.players.map((row: any) => row.pid),
		);
		for (const row of shown.players) {
			assert.strictEqual(row.pick, Math.round(board.odds.get(row.pid)!.pick));
			assert.strictEqual(row.ratingValues.length, yearly.ratingKeys.length);
			assert.isAbove(row.hgt, 60);
			if (row.school) {
				assert.include(["FR", "SO", "JR", "SR", "5TH"], row.classLabel);
				assert.isString(row.school.conf);
			}
		}
		const next = await load(board.draftSeason + 1);
		assert.strictEqual(next.seasons[0].season, board.draftSeason + 1);
		assert.isAbove(next.seasons[0].players.length, 40);
	},
);
