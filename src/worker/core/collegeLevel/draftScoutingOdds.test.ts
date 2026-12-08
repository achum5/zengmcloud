import { afterEach, assert, beforeEach, test } from "vitest";
import { COLLEGE_SEASONS, scoutedFuzz } from "../../../common/college.ts";
import { makeSeededRandom } from "../../../common/random.ts";
import { DEFAULT_LEVEL } from "../../../common/budgetLevels.ts";
import { mockIDBLeague, resetCache, resetG } from "../../../test/helpers.ts";
import { draft } from "../index.ts";
import { enableCollegeLevel } from "./setup.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import draftScouting, { asOfDraft } from "../../views/draftScouting.ts";
import { gainsBetween } from "./setup.ts";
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

test("Draft Scouting shows everyone as projected to his draft, as a pro league does", () => {
	const at = (rowSeason: number, ovr: number) =>
		({
			born: { year: 2007 },
			draft: { year: 2030 },
			ratings: [{ season: rowSeason, ovr }],
		}) as any;
	// A pro league's prospect: his ratings are his draft's already.
	assert.strictEqual(asOfDraft(at(2027, 42), 2027).ratings[0]!.ovr, 42);
	// A college freshman now, listed in next year's class: a season's growth
	// on, at his age.
	const shown = asOfDraft(at(2026, 40), 2027);
	assert.strictEqual(
		shown.ratings[0]!.ovr,
		Math.round(40 + gainsBetween(2007, 2026, 2027)),
	);
	assert.isAbove(shown.ratings[0]!.ovr, 40);
	assert.strictEqual(shown.draft.year, 2027);
	// This season's class: as he is.
	assert.strictEqual(asOfDraft(at(2026, 40), 2026).ratings[0]!.ovr, 40);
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
	},
);
