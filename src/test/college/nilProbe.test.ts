import { afterAll, beforeAll, test } from "vitest";
import { makeSeededRandom } from "../../common/random.ts";
import { idb } from "../../worker/db/index.ts";
import { g } from "../../worker/util/index.ts";
import { createLeague, runSeasons } from "./proCollegeRun.ts";
import { collegeLevelPlayers } from "../../worker/core/collegeLevel/players.ts";
import { nilBudgetOf } from "../../worker/core/collegeLevel/athleticDirector.ts";
import {
	schoolRevenue,
	schoolSpending,
} from "../../worker/core/collegeLevel/budget.ts";
import { schoolSeasonNow } from "../../worker/core/collegeLevel/read.ts";

// NIL probe (college money vs real life, 12-08): a pro + college league
// played NIL_SEASONS seasons; at each preseason (rosters set) one JSON line
// to NIL_OUT: payroll and budget by school rank, the best-paid players, pay
// by talent, recruits' asks by stars, and money (with the Budget on).
// NIL_DUMP=1 adds every school's players (for fitting). Skipped unless
// NIL_OUT is set.

const env = (globalThis as any).process?.env ?? {};
const OUT = env.NIL_OUT as string | undefined;
const SEASONS = Number(env.NIL_SEASONS ?? 3);
const SEED = Number(env.NIL_SEED ?? 1);
const DUMP = env.NIL_DUMP === "1";

const importNode = (name: string) => import(/* @vite-ignore */ name);
const realRandom = Math.random;

beforeAll(async () => {
	await importNode("fake-indexeddb/auto");
	Math.random = makeSeededRandom(SEED);
	(idb as any).league = undefined;
});
afterAll(() => {
	Math.random = realRandom;
});

const RANKS = [1, 5, 10, 25, 50, 75, 100, 150, 200, 250, 300, 365];
const at = (sorted: number[], rank: number) =>
	sorted[Math.min(sorted.length, rank) - 1] ?? 0;
const r1 = (x: number) => Math.round(x * 10) / 10;
const sd = (xs: number[]) => {
	if (xs.length < 2) {
		return 0;
	}
	const m = xs.reduce((a, b) => a + b, 0) / xs.length;
	return (
		Math.round(
			Math.sqrt(xs.reduce((a, b) => a + (b - m) ** 2, 0) / xs.length) * 100,
		) / 100
	);
};

const snapshotNil = async (season: number) => {
	const schools = await idb.cache.schools.getAll();
	const players = await collegeLevelPlayers();
	const onRoster = players.filter(
		(p) =>
			p.school &&
			p.school.exit === undefined &&
			!p.recruit &&
			p.school.year0 <= season,
	);
	const bySid = new Map<number, typeof onRoster>();
	for (const p of onRoster) {
		const list = bySid.get(p.school!.sid) ?? [];
		list.push(p);
		bySid.set(p.school!.sid, list);
	}
	const ranked = [...onRoster].sort((a, b) => b.value - a.value);
	const pct = new Map(ranked.map((p, i) => [p.pid, i / ranked.length]));

	const rows = schools.map((s) => {
		const list = bySid.get(s.sid) ?? [];
		const pay = list.map((p) => p.school!.nil ?? 0).sort((a, b) => b - a);
		return {
			sid: s.sid,
			prestige: s.prestige,
			payroll: pay.reduce((a, b) => a + b, 0),
			budget: nilBudgetOf(s),
			n: list.length,
			top: pay[0] ?? 0,
			pay,
		};
	});
	const byPrestige = [...rows].sort((a, b) => b.prestige - a.prestige);
	const payrolls = rows.map((r) => r.payroll).sort((a, b) => b - a);
	const budgets = rows.map((r) => r.budget).sort((a, b) => b - a);
	const allPay = onRoster.map((p) => p.school!.nil ?? 0).sort((a, b) => b - a);

	// Pay by talent percentile band.
	const bands = [0.01, 0.02, 0.05, 0.1, 0.2, 0.35, 0.5, 0.75, 1];
	const payByPct: number[] = [];
	let lo = 0;
	for (const hi of bands) {
		const inBand = onRoster
			.filter((p) => pct.get(p.pid)! >= lo && pct.get(p.pid)! < hi)
			.map((p) => p.school!.nil ?? 0);
		payByPct.push(
			Math.round(
				inBand.reduce((a, b) => a + b, 0) / Math.max(1, inBand.length),
			),
		);
		lo = hi;
	}

	// The top school's roster pay, and a typical mid and low one.
	const payOf = (r: (typeof rows)[number] | undefined) => r?.pay ?? [];

	// Recruits' asks by stars (the class being recruited now: none at the
	// preseason, so the signees who just arrived).
	const askByStars: Record<number, number[]> = {};
	for (const p of players) {
		const rec = p.recruit;
		if (rec && !rec.transfer) {
			(askByStars[rec.stars] ??= []).push(rec.ask);
		}
	}

	// Money (Budget on): profit by prestige band.
	const profit: number[] = [];
	for (const r of byPrestige) {
		const ss = await schoolSeasonNow(r.sid, season - 1);
		if (ss?.revenues) {
			profit.push(schoolRevenue(ss) - schoolSpending(ss));
		} else {
			profit.push(Number.NaN);
		}
	}
	const band = (list: number[], a: number, b: number) => {
		const xs = list.slice(a, b).filter((x) => Number.isFinite(x));
		return Math.round(xs.reduce((s, x) => s + x, 0) / Math.max(1, xs.length));
	};

	const out: any = {
		season,
		salaryCap: g.get("salaryCap"),
		players: onRoster.length,
		payrollAtRank: RANKS.map((k) => r1(at(payrolls, k) / 1000)),
		budgetAtRank: RANKS.map((k) => r1(at(budgets, k) / 1000)),
		payrollByPrestigeRank: RANKS.map((k) =>
			r1((byPrestige[Math.min(byPrestige.length, k) - 1]?.payroll ?? 0) / 1000),
		),
		prestigeAtRank: RANKS.map(
			(k) => byPrestige[Math.min(byPrestige.length, k) - 1]?.prestige ?? 0,
		),
		topPlayers: [1, 2, 5, 10, 25, 50, 100, 200, 500, 1000, 2000].map((k) =>
			at(allPay, k),
		),
		payByPct,
		overBudget: rows.filter((r) => r.payroll > r.budget).length,
		topSchoolPay: payOf(byPrestige[0]),
		school10Pay: payOf(byPrestige[9]),
		school50Pay: payOf(byPrestige[49]),
		school150Pay: payOf(byPrestige[149]),
		school300Pay: payOf(byPrestige[299]),
		askByStars: Object.fromEntries(
			Object.entries(askByStars).map(([k, v]) => [
				k,
				Math.round(v.reduce((a, b) => a + b, 0) / v.length),
			]),
		),
		profitByPrestige: [
			band(profit, 0, 25),
			band(profit, 25, 75),
			band(profit, 75, 150),
			band(profit, 150, 250),
			band(profit, 250, 365),
		],
		total: Math.round(payrolls.reduce((a, b) => a + b, 0) / 1000),
		// The athletic director's money grades (with the Budget on): their
		// spread, against his wins and postseason ones.
		adMoneySD: sd(
			schools
				.map((s) => s.adGrades?.at(-1)?.money)
				.filter((x): x is number => x !== undefined),
		),
		adGradeSD: sd(
			schools
				.map((s) => s.adGrades?.at(-1)?.grade)
				.filter((x): x is number => x !== undefined),
		),
		budgetOverPayroll: r1(
			rows.reduce((a, r) => a + r.budget, 0) /
				Math.max(
					1,
					rows.reduce((a, r) => a + r.payroll, 0),
				),
		),
	};
	if (DUMP) {
		out.dump = byPrestige.map((r) => ({
			prestige: r.prestige,
			players: (bySid.get(r.sid) ?? []).map((p) => [
				Math.round(pct.get(p.pid)! * 1000) / 1000,
				p.school!.nil ?? 0,
				season - p.school!.year0,
				p.school!.joined === undefined ? 0 : 1,
			]),
		}));
	}
	return out;
};

test.skipIf(!OUT)("NIL probe", { timeout: 24 * 3600 * 1000 }, async () => {
	const fs = await importNode("node:fs");
	await createLeague(9900 + SEED, true, { budget: true });
	if (env.NIL_ATTRS) {
		const { league } = await import("../../worker/core/index.ts");
		await league.setGameAttributes(JSON.parse(env.NIL_ATTRS));
	}
	fs.appendFileSync(
		OUT,
		JSON.stringify(await snapshotNil(g.get("season"))) + "\n",
	);
	await runSeasons({
		seasons: SEASONS,
		college: true,
		write: async (line: any) => {
			const keep = {
				season: line.season,
				secs: line.secs,
				draft: line.draft,
				pro: line.pro,
				tierTop8: line.college?.tierTop8,
				prestigeByTier: line.college?.prestigeByTier,
				fourFive: line.college?.fourFiveStarFreshmenByTier,
				portal: line.college?.portal,
				bigBeatsSmall: line.college?.bigBeatsSmall,
			};
			fs.appendFileSync(OUT, JSON.stringify({ lottery: keep }) + "\n");
		},
		heapMB: () => undefined,
		sizes: async () => ({}),
		atPreseason: async (season) => {
			fs.appendFileSync(OUT, JSON.stringify(await snapshotNil(season)) + "\n");
		},
	});
});
