import { afterEach, assert, beforeEach, describe, test, vi } from "vitest";
import { resetCache, resetG } from "../../test/helpers.ts";
import { DEFAULT_LEVEL } from "../../common/budgetLevels.ts";
import { schoolTid } from "../../common/college.ts";
import { PHASE } from "../../common/constants.ts";
import { player } from "../core/index.ts";
import { idb } from "../db/index.ts";
import { g } from "../util/index.ts";
import { processAssets } from "./tradeSummary.ts";

// Win shares after a trade, for players whose college seasons are rows in the
// same stats array as their pro ones.

const NEW = 4;
const OLD = 5;

const row = (season: number, tid: number, ws: number) => ({
	season,
	tid,
	playoffs: false,
	gp: 30,
	ows: ws,
	dws: 0,
});

const COLLEGE = [2026, 2027].map((season) => row(season, schoolTid(3), 7));

const setUp = async (stats: any[], attrs: any = {}) => {
	const p: any = {
		pid: 0,
		...player.generate(NEW, 22, 2027, false, DEFAULT_LEVEL),
	};
	p.stats = stats;
	Object.assign(p, attrs);
	p.draft = { ...p.draft, year: 2027, round: 1, pick: 23, dpid: 9 };
	await resetCache({ players: [p] });

	// (The pick's player is looked up in the draft class on disk.)
	vi.stubGlobal("IDBKeyRange", { bound: () => undefined });
	idb.league = {
		transaction: () => ({
			store: {
				index: () => ({
					async *iterate() {
						yield { value: p };
					},
				}),
			},
		}),
	} as any;
};

const received = async (asset: any, season: number, phase: number) => {
	const bySeason: any = [{}, {}];
	const [info]: any[] = await processAssets(
		{
			type: "trade",
			eid: 0,
			season,
			phase,
			tids: [NEW, OLD],
			pids: [],
			dpids: [],
			teams: [{ assets: [asset] }, { assets: [] }],
		} as any,
		0,
		bySeason,
	);
	return {
		ws: info.stat,
		withTeam: info.statTeam,
		bySeason: bySeason[0],
		outcome: info.outcome,
	};
};

const traded = (statsIndex: number) => ({
	pid: 0,
	name: "",
	contract: { amount: 1000, exp: 2030 },
	ratingsIndex: 0,
	statsIndex,
});

describe("win shares after a trade", () => {
	beforeEach(() => {
		resetG();
		g.setWithoutSavingToDB("season", 2029);
		g.setWithoutSavingToDB("phase", PHASE.REGULAR_SEASON);
	});

	afterEach(() => {
		vi.unstubAllGlobals();
		(idb as any).league = undefined;
	});

	test("a traded pick's player: his pro seasons only", async () => {
		await setUp([...COLLEGE, row(2028, NEW, -0.1)]);
		const pick = { dpid: 9, round: 1, season: 2027, originalTid: OLD };
		const out = await received(pick, 2027, PHASE.DRAFT);
		assert.strictEqual(out.ws, -0.1);
		assert.strictEqual(out.withTeam, -0.1);
		assert.deepStrictEqual(Object.keys(out.bySeason), ["2028"]);
	});

	test("a rookie traded after the draft, before his first game", async () => {
		await setUp([...COLLEGE, row(2028, NEW, 2), row(2029, OLD, 3)]);
		const out = await received(traded(1), 2027, PHASE.DRAFT);
		assert.strictEqual(out.ws, 5);
		assert.strictEqual(out.withTeam, 2);
	});

	test("a player traded in midseason: only his row for the new team on", async () => {
		await setUp([...COLLEGE, row(2028, OLD, 4), row(2028, NEW, 1)]);
		const out = await received(traded(3), 2028, PHASE.REGULAR_SEASON);
		assert.strictEqual(out.ws, 1);
		assert.strictEqual(out.withTeam, 1);
	});

	test("signing with the same team again is not leaving it", async () => {
		const deal = { season: 2028, phase: PHASE.REGULAR_SEASON };
		const transactions: any[] = [
			{ ...deal, type: "trade", tid: NEW, fromTid: OLD, eid: 0 },
			{ ...deal, type: "freeAgent", tid: NEW },
		];
		await setUp([row(2028, NEW, 1)], { tid: NEW, transactions });
		const stayed = await received(traded(0), 2028, PHASE.REGULAR_SEASON);
		assert.deepStrictEqual(stayed.outcome, { type: "stillOnTeam" });

		transactions.push({ ...deal, season: 2029, type: "freeAgent", tid: OLD });
		await setUp([row(2028, NEW, 1)], { tid: OLD, transactions });
		const left = await received(traded(0), 2028, PHASE.REGULAR_SEASON);
		assert.strictEqual(left.outcome.type, "freeAgent");
		assert.strictEqual(left.outcome.tid, OLD);
	});
});
