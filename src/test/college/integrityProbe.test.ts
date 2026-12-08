import { afterAll, beforeAll, test } from "vitest";
import { makeSeededRandom } from "../../common/random.ts";
import { PHASE } from "../../common/constants.ts";
import { idb } from "../../worker/db/index.ts";
import { draft } from "../../worker/core/index.ts";
import { conditions, createLeague, runSeasons } from "./proCollegeRun.ts";
import { integrityCheck } from "./integrity.ts";

// College-pro audit probe (2026-12-08): a pro + college league played for
// INTEG_SEASONS seasons, the integrity check (integrity.ts) at each preseason
// and draft lottery, one JSON line each to INTEG_OUT, the draft run to its end
// and a "drafted" line after it (who went, from which college year). INTEG_PROFILE_DIR:
// CPU profiles of the start of the regular season (phase 0's step) in the
// seasons INTEG_PROFILE_SEASONS lists (offsets from the first, "1,20").
// Skipped unless INTEG_OUT is set.
// Its timings are fake-indexeddb's: reads there slow down as the stores grow
// (about +1 s a season at the regular season's start by 2034, where a real
// browser stays flat, 2026-12-08), and the CPU profiles can't name the code
// behind that time. Time phases with proCollegeProbe.check.browser.ts (real
// IndexedDB).

const env = (globalThis as any).process?.env ?? {};
const OUT = env.INTEG_OUT as string | undefined;
const SEASONS = Number(env.INTEG_SEASONS ?? 2);
const SEED = Number(env.INTEG_SEED ?? 1);
const PROFILE_DIR = env.INTEG_PROFILE_DIR as string | undefined;
const PROFILE_AT = new Set(
	String(env.INTEG_PROFILE_SEASONS ?? "")
		.split(",")
		.filter(Boolean)
		.map(Number),
);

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

test.skipIf(!OUT)(
	"college-pro integrity probe",
	{ timeout: 24 * 3600 * 1000 },
	async () => {
		const fs = await importNode("node:fs");
		const write = (line: object) =>
			fs.appendFileSync(OUT, JSON.stringify(line) + "\n");
		await createLeague(9900 + SEED, true);
		const { g } = await import("../../worker/util/index.ts");
		const first = g.get("season");
		let session: any;
		await runSeasons({
			seasons: SEASONS,
			college: true,
			write: (line: any) =>
				write({
					kind: "snapshot",
					season: line.season,
					secs: line.secs,
					phaseSecs: line.phaseSecs,
					draft: line.draft,
					sizes: line.sizes,
					heapMB: line.heapMB,
				}),
			heapMB: () =>
				Math.round((globalThis as any).process.memoryUsage().heapUsed / 1e6),
			sizes: async () => {
				const out: Record<string, unknown> = {};
				for (const store of Array.from(
					(idb.league as any).objectStoreNames as string[],
				)) {
					const rows = await (idb.league as any).getAll(store);
					const size = JSON.stringify(rows).length;
					if (size > 50000) {
						out[store] = [rows.length, Math.round(size / 1e5) / 10];
					}
				}
				return out;
			},
			atPreseason: async (season) => {
				write(await integrityCheck("preseason"));
				if (PROFILE_DIR && PROFILE_AT.has(season - first)) {
					const inspector = await importNode("node:inspector/promises");
					session = new inspector.Session();
					session.connect();
					await session.post("Profiler.enable");
					await session.post("Profiler.setSamplingInterval", {
						interval: 1000,
					});
					await session.post("Profiler.start");
				}
			},
			afterPhase: async (ph, season) => {
				if (ph === PHASE.DRAFT) {
					// The draft is done (AFTER_DRAFT): who went, from where.
					const drafted = (
						await idb.cache.players.indexGetAll("playersByTid", [-1, Infinity])
					).filter((p) => p.draft.year === season && p.draft.round > 0);
					const fromCollege = drafted.filter((p) => p.school?.exit === "draft");
					write({
						kind: "drafted",
						season,
						n: drafted.length,
						college: fromCollege.length,
						byYear: [1, 2, 3, 4, 5].map(
							(y) =>
								fromCollege.filter((p) => season - p.school!.year0 + 1 === y)
									.length,
						),
						round1College: fromCollege.filter((p) => p.draft.round === 1)
							.length,
						ovrTop30:
							Math.round(
								(drafted
									.filter((p) => p.draft.round === 1)
									.reduce((a, p) => a + p.ratings.at(-1)!.ovr, 0) /
									Math.max(
										1,
										drafted.filter((p) => p.draft.round === 1).length,
									)) *
									10,
							) / 10,
					});
				}
				if (session && ph === PHASE.PRESEASON) {
					const { profile } = await session.post("Profiler.stop");
					fs.writeFileSync(
						`${PROFILE_DIR}/phase0-${season}.cpuprofile`,
						JSON.stringify(profile),
					);
					session.disconnect();
					session = undefined;
				}
			},
			// The draft itself, as the Play menu's "Until end of draft".
			atDraft: async () => {
				await draft.runPicks({ type: "untilEnd" }, conditions);
			},
			atDraftLottery: async () => {
				const res: any = await integrityCheck("lottery");
				write(res);
				for (const ex of res.examples?.dupStatsRow ?? []) {
					const p = await idb.getCopy.players({ pid: ex.pid });
					const evs = (await idb.getCopies.events()).filter((e: any) =>
						e.pids?.includes(ex.pid),
					);
					write({
						kind: "dupDetail",
						pid: ex.pid,
						name: `${p?.firstName} ${p?.lastName}`,
						tid: p?.tid,
						stats: p?.stats.map((r: any) => [
							r.season,
							r.tid,
							r.playoffs,
							r.gp,
							r.min,
						]),
						events: evs.map((e: any) => [
							e.season,
							e.type,
							e.tids,
							(e.text ?? "").replace(/<[^>]+>/g, "").slice(0, 140),
						]),
						injuries: p?.injuries,
					});
				}
			},
		});
		write(await integrityCheck("end"));
	},
);
