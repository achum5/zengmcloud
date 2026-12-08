import { test } from "vitest";
import { mockIDBLeague, resetCache, resetG } from "../helpers.ts";
import { idb } from "../../worker/db/index.ts";
import { g } from "../../worker/util/index.ts";
import { player } from "../../worker/core/index.ts";
import {
	calibrateClass,
	classSizeFor,
	makeSchools,
	pickWeighted,
	NON_PRO_TUNING,
	PROS_PER_CLASS,
} from "../../worker/core/collegeLevel/setup.ts";
import { turnOnDeclarers } from "../../worker/core/collegeLevel/declare.ts";
import {
	overseasTarget,
	pickOverseas,
	splitLeavers,
} from "../../worker/core/collegeLevel/draftClass.ts";
import genPlayersWithoutSaving from "../../worker/core/draft/genPlayersWithoutSaving.ts";
import { autoSchoolLevel } from "../../common/collegeBudget.ts";
import { COLLEGE_SEASONS } from "../../common/college.ts";
import { DEFAULT_LEVEL } from "../../common/budgetLevels.ts";
import type { PlayerWithoutKey } from "../../common/types.ts";
import { stockFreshman, withSeed } from "./realisticCollegeClasses.ts";

// One draft class with and without college, without games: BBGM's class
// (genPlayersWithoutSaving) beside a high school class followed through
// college to the draft (as realisticCollegeClasses.ts does), each player then
// developed to 25 with default coaching, so classes compare at one age
// whatever age they were drafted. Who in the college class was a "pro" (kept
// at BBGM ratings by calibrateClass) and who a lowered non-pro.
// CLASS_CHECK_OUT=file, CLASS_CHECK_N=classes.

const env = (globalThis as any).process?.env ?? {};
const OUT = env.CLASS_CHECK_OUT as string | undefined;
const N = Number(env.CLASS_CHECK_N ?? 10);

// CLASS_CHECK_TUNE='{"mid":14}': other non-pro ratings (NON_PRO_TUNING).
if (env.CLASS_CHECK_TUNE) {
	Object.assign(NON_PRO_TUNING, JSON.parse(env.CLASS_CHECK_TUNE));
}

const valueOf = (p: PlayerWithoutKey) =>
	player.value(p, { ovrMean: 47, ovrStd: 10 });

const collegeClass = async (seed: number) => {
	const year0 = g.get("season");
	const { schools } = makeSchools();
	const level = new Map(
		schools.map((s) => [s.sid, autoSchoolLevel(s.facilities)]),
	);
	const classSize = classSizeFor(schools.length);
	const freshmen: PlayerWithoutKey[] = await withSeed(seed, async () => {
		const out = [];
		for (let i = 0; i < classSize; i++) {
			const p = await stockFreshman(year0);
			await player.develop(p, 0);
			out.push(p);
		}
		return out;
	});
	const before = new Map(freshmen.map((p) => [p, p.ratings.at(-1)!.ovr]));
	await withSeed(seed + 1, () =>
		calibrateClass(freshmen, Number(env.CLASS_CHECK_PROS ?? PROS_PER_CLASS())),
	);
	const fresh = new Map(freshmen.map((p) => [p, p.ratings.at(-1)!.ovr]));
	const nonPro = new Set(
		freshmen.filter((p) => p.ratings.at(-1)!.ovr < before.get(p)! - 0.5),
	);
	const sidOf = new Map<PlayerWithoutKey, number>();
	await withSeed(seed + 2, () => {
		const open = new Map(schools.map((s) => [s.sid, 4]));
		for (const p of freshmen.toSorted((a, b) => b.value - a.value)) {
			const choices = schools.filter((s) => open.get(s.sid)! > 0);
			const s = pickWeighted(choices, (s2) => Math.exp(s2.prestige / 15));
			open.set(s.sid, open.get(s.sid)! - 1);
			sidOf.set(p, s.sid);
		}
	});
	const leavers: { p: PlayerWithoutKey; senior: boolean }[] = [];
	let stayed = freshmen;
	for (let year = 1; year <= COLLEGE_SEASONS; year++) {
		if (year > 1) {
			for (const [i, p] of stayed.entries()) {
				await withSeed(seed * 104_729 + 1000 * year + i, async () => {
					p.ratings.at(-1)!.season += 1;
					await player.develop(p, 1, false, level.get(sidOf.get(p)!));
					p.value = valueOf(p);
				});
			}
		}
		if (year < COLLEGE_SEASONS) {
			const declared = new Set(
				await withSeed(seed * 31 + year, () =>
					turnOnDeclarers(stayed.map((p) => ({ p, year, year0 }))),
				),
			);
			for (const p of declared) {
				leavers.push({ p, senior: false });
			}
			stayed = stayed.filter((p) => !declared.has(p));
		} else {
			for (const p of stayed) {
				leavers.push({ p, senior: true });
			}
		}
	}
	const overseas = await withSeed(seed + 3, async () =>
		pickOverseas(
			await genPlayersWithoutSaving(g.get("season"), DEFAULT_LEVEL, []),
			overseasTarget(),
		),
	);
	const { toDraft } = splitLeavers(leavers, overseas.kept);
	const pros = freshmen.filter((p) => !nonPro.has(p));
	return {
		players: [...toDraft.map((row) => row.p), ...overseas.kept],
		nonPro,
		fresh,
		prosLeft: pros.filter((p) => toDraft.some((row) => row.p === p)).length,
		prosTotal: pros.length,
	};
};

// Developed to 25 with default coaching (a copy: the class is kept).
const at25 = async (players: PlayerWithoutKey[], seed: number) => {
	const out = [];
	for (const [i, p0] of players.entries()) {
		const p = structuredClone(p0);
		const age = p.ratings.at(-1)!.season - p.born.year;
		await withSeed(seed * 9973 + i, async () => {
			for (let a = age; a < 25; a++) {
				p.ratings.at(-1)!.season += 1;
				await player.develop(p, 1, false, DEFAULT_LEVEL);
			}
		});
		out.push(p.ratings.at(-1)!.ovr);
	}
	return out.sort((a, b) => b - a);
};

const mean = (xs: number[]) =>
	Math.round((10 * xs.reduce((a, b) => a + b, 0)) / Math.max(1, xs.length)) /
	10;

test.skipIf(!OUT)(
	"draft class talent with and without college",
	{ timeout: 4 * 3_600_000 },
	async () => {
		const fs = await import(("node" + ":fs") as any);
		resetG();
		await resetCache();
		idb.league = mockIDBLeague();
		g.setWithoutSavingToDB("specializedDraftProspects", false);
		g.setWithoutSavingToDB("realisticDraftProspects", false);
		g.setWithoutSavingToDB("userTids", []);
		g.setWithoutSavingToDB("userTid", 0);
		for (let seed = 1; seed <= N; seed++) {
			const bbgm = await withSeed(seed + 500, () =>
				genPlayersWithoutSaving(g.get("season"), DEFAULT_LEVEL, []),
			);
			const college = await collegeClass(seed);
			// Draft order = value at the draft.
			const byValue = (list: PlayerWithoutKey[]) =>
				list.toSorted((a, b) => valueOf(b) - valueOf(a)).slice(0, 60);
			const b60 = byValue(bbgm);
			const c60 = byValue(college.players);
			const summary = async (list: PlayerWithoutKey[], s: number) => {
				const o25 = await at25(list, s);
				return {
					drafted: {
						ovr: mean(list.map((p) => p.ratings.at(-1)!.ovr)),
						pot: mean(list.map((p) => p.ratings.at(-1)!.pot)),
						age: mean(list.map((p) => p.ratings.at(-1)!.season - p.born.year)),
					},
					at25: {
						top1: o25[0],
						top5: mean(o25.slice(0, 5)),
						top14: mean(o25.slice(0, 14)),
						top30: mean(o25.slice(0, 30)),
						all60: mean(o25),
						n60: o25.filter((x) => x >= 60).length,
						n65: o25.filter((x) => x >= 65).length,
					},
				};
			};
			const line = {
				seed,
				bbgm: await summary(b60, seed),
				college: await summary(c60, seed),
				nonProsDrafted: c60.filter((p) => college.nonPro.has(p)).length,
				nonProsTop30: c60.slice(0, 30).filter((p) => college.nonPro.has(p))
					.length,
				// Drafted non-pros' freshman ovr, and the drafted pros'.
				nonProFresh: c60
					.filter((p) => college.nonPro.has(p))
					.map((p) => college.fresh.get(p) ?? -1),
				proFresh: c60
					.filter((p) => !college.nonPro.has(p) && college.fresh.has(p))
					.map((p) => college.fresh.get(p)!),
				nonProFreshQ: (() => {
					const xs = [...college.nonPro]
						.map((p) => college.fresh.get(p)!)
						.sort((a, b) => a - b);
					return [0.05, 0.25, 0.5, 0.75, 0.95, 0.99].map(
						(q) => xs[Math.floor(q * xs.length)],
					);
				})(),
				prosToDraft: `${college.prosLeft}/${college.prosTotal}`,
			};
			fs.appendFileSync(OUT, `${JSON.stringify(line)}\n`);
			console.log(JSON.stringify(line));
		}
	},
);
