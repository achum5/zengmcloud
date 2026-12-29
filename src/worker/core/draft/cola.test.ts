import {
	afterAll,
	assert,
	beforeAll,
	beforeEach,
	describe,
	test,
} from "vitest";
import { mockIDBLeague, resetCache, resetG } from "../../../test/helpers.ts";
import { g } from "../../util/index.ts";
import { idb } from "../../db/index.ts";
import { chargeColaOptOuts, updateColaAfterPlayoffs } from "./cola.ts";
import {
	COLA_ALPHA,
	COLA_OPT_OUT_PENALTY,
	PHASE,
} from "../../../common/constants.ts";
import setGameAttributes from "../league/setGameAttributes.ts";
import type { Team } from "../../../common/types.ts";

// COLA chance changes compound (+= alpha, or *= playoff factor), so the
// after-playoffs update must be a no-op if it ever executes twice for the same
// season - a replayed/raced phase change must not double-charge anyone.
describe("updateColaAfterPlayoffs idempotence", () => {
	beforeEach(async () => {
		resetG();
		g.setWithoutSavingToDB("draftType", "cola");
	});

	test("running twice for one season changes chances exactly once", async () => {
		const season = g.get("season");
		await resetCache({
			teams: [
				{ tid: 0, draftLottery: { type: "cola", chances: 1000 } },
				{ tid: 1, draftLottery: { type: "cola", chances: 1000 } },
			] as any,
			teamSeasons: [
				// Missed the playoffs: += COLA_ALPHA
				{ rid: 1, tid: 0, season, playoffRoundsWon: -1 },
				// Champion (4 playoff rounds in the default settings): *= 0
				{
					rid: 2,
					tid: 1,
					season,
					playoffRoundsWon: g.get("numGamesPlayoffSeries", "current").length,
				},
			] as any,
		});

		await updateColaAfterPlayoffs();

		const after1 = [
			(await idb.cache.teams.get(0))!.draftLottery!,
			(await idb.cache.teams.get(1))!.draftLottery!,
		];
		assert.strictEqual((after1[0] as any).chances, 1000 + COLA_ALPHA);
		assert.strictEqual((after1[1] as any).chances, 0);

		// The exact double-run hazard: run it again for the same season.
		await updateColaAfterPlayoffs();

		const after2 = [
			(await idb.cache.teams.get(0))!.draftLottery!,
			(await idb.cache.teams.get(1))!.draftLottery!,
		];
		assert.strictEqual(
			(after2[0] as any).chances,
			1000 + COLA_ALPHA,
			"alpha must not be added twice",
		);
		assert.strictEqual((after2[1] as any).chances, 0);
	});
});

// An opt out is declared before the draw and paid for after it, and the two
// are separate calls because a COLA league can reach draft day without running
// the draw at all - genOrder falls back to "noLottery" when too few teams hold a
// first rounder. A flag left standing after that would sit the team out for
// free, every season, forever.
describe("chargeColaOptOuts", () => {
	test("an opt out is paid for even when no lottery is held", async () => {
		resetG();
		g.setWithoutSavingToDB("draftType", "cola");
		await resetCache({
			teams: [
				{
					tid: 0,
					draftLottery: { type: "cola", chances: 40_000, optOut: true },
				},
				{ tid: 1, draftLottery: { type: "cola", chances: 40_000 } },
			] as any,
		});

		await chargeColaOptOuts();

		const optedOut = (await idb.cache.teams.get(0))!.draftLottery!;
		assert.strictEqual(
			(optedOut as any).chances,
			40_000 - COLA_OPT_OUT_PENALTY,
		);
		assert.isUndefined(
			(optedOut as any).optOut,
			"the flag has to come off, or the team sits out again next year",
		);
		const stayedIn = (await idb.cache.teams.get(1))!.draftLottery!;
		assert.strictEqual((stayedIn as any).chances, 40_000);
	});
});

describe("switching to another draft type and back", () => {
	const CHANCES = [2250, 6040, 0, 10312, 1000, 700];
	const champion = 5;

	beforeAll(() => {
		idb.league = mockIDBLeague();
	});
	afterAll(() => {
		// @ts-expect-error
		idb.league = undefined;
	});

	const setUp = async (phase: number) => {
		resetG();
		g.setWithoutSavingToDB("draftType", "cola");
		g.setWithoutSavingToDB("phase", phase as any);
		const season = g.get("season");
		const rounds = g.get("numGamesPlayoffSeries", "current").length;
		await resetCache({
			teams: CHANCES.map((chances, tid) => ({
				tid,
				disabled: false,
				draftLottery: { type: "cola", chances },
			})) as any,
			// The history says something else, like after opt outs
			teamSeasons: [season - 1, season].flatMap((season, i) =>
				CHANCES.map((_, tid) => ({
					rid: i * 100 + tid,
					tid,
					season,
					playoffRoundsWon:
						i === 1 && phase <= PHASE.PLAYOFFS
							? -1
							: tid === champion
								? rounds
								: -1,
				})),
			) as any,
		});
		return season;
	};

	const drawLottery = async (season: number) => {
		await idb.cache.draftLotteryResults.put({
			season,
			draftType: "tiered",
			result: [0, 1, 2, 3, 4].map((tid) => ({
				tid,
				originalTid: tid,
				chances: 10,
				pick: tid + 1,
				dpid: tid,
			})),
		} as any);
	};

	const getTeams = async () => (await idb.cache.teams.getAll()) as Team[];
	const getChances = async () =>
		(await getTeams()).map((t) => {
			assert(t.draftLottery?.type === "cola");
			assert.isUndefined(t.colaAside);
			return t.draftLottery.chances;
		});

	for (const draftType of ["tiered", "nba2027", "nba2019"] as const) {
		for (const phase of [
			PHASE.REGULAR_SEASON,
			PHASE.DRAFT_LOTTERY,
			PHASE.DRAFT,
		]) {
			test(`nothing lost with ${draftType} in phase ${phase}`, async () => {
				const season = await setUp(phase);
				if (phase === PHASE.DRAFT) {
					await drawLottery(season);
				}
				await setGameAttributes({ draftType });
				for (const t of await getTeams()) {
					assert.notStrictEqual(t.draftLottery?.type, "cola");
				}
				await setGameAttributes({ draftType: "cola" });
				assert.deepStrictEqual(await getChances(), CHANCES);
			});
		}
	}

	test("what happened in between counts once", async () => {
		const season = await setUp(PHASE.REGULAR_SEASON);
		await setGameAttributes({ draftType: "tiered" });

		// The season ends, and its lottery is held
		g.setWithoutSavingToDB("phase", PHASE.DRAFT);
		for (const ts of await idb.cache.teamSeasons.getAll()) {
			if (ts.season === season && ts.tid === champion) {
				ts.playoffRoundsWon = g.get("numGamesPlayoffSeries", "current").length;
				await idb.cache.teamSeasons.put(ts);
			}
		}
		await drawLottery(season);

		await setGameAttributes({ draftType: "cola" });
		assert.deepStrictEqual(await getChances(), [
			0,
			Math.round((CHANCES[1]! + COLA_ALPHA) * 0.25),
			(CHANCES[2]! + COLA_ALPHA) * 0.5,
			Math.round((CHANCES[3]! + COLA_ALPHA) * 0.75),
			CHANCES[4]! + COLA_ALPHA,
			0,
		]);
	});
});
