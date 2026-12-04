import { test } from "vitest";
import { loadLeagueFile } from "./loadLeague.ts";

// Smart CPU under COLA / the tiered lottery, version against version: half the
// teams with the lottery thinking (tiered bonus in pick prices, the draft in a
// win's worth, the COLA opt-out), half without, over several seasons - each
// season's records, playoff runs, own picks and where every top 7 pick went,
// a line of JSON in LA_OUT.
//   LA_LEAGUE=arena:401 LA_NEW=even|odd|all|none LA_SEASONS=4 LA_OUT=<file>
//   ARENA_LEAGUE='{"draftType":"tiered"}' [LA_ONLY=stakes: only the draft in a
//   win's worth differs] [LA_SAVE=<file> LA_RESUME=<file>: carry a league on
//   in chunks, a run dies at 2 hours; LA_FIRST=<season> top picks from then]
// About 25 min a season on a test machine; at most 2 at once (each grows to
// 3-4 GB).
const env: Record<string, string | undefined> =
	(globalThis as any).process?.env ?? {};
const importNode = (name: string) => import(/* @vite-ignore */ name);

test.skipIf(!env.LA_OUT)(
	"lottery A/B",
	{ timeout: 7_200_000 * 4 },
	async () => {
		await importNode("fake-indexeddb/auto");
		const fs = await importNode("node:fs");
		const out = env.LA_OUT!;
		const write = (x: unknown) =>
			fs.appendFileSync(out, JSON.stringify(x) + "\n");
		await loadLeagueFile(env.LA_LEAGUE ?? "arena:401");
		const { g } = await import("../../worker/util/index.ts");
		const { idb } = await import("../../worker/db/index.ts");
		const { league } = await import("../../worker/core/index.ts");
		const { advanceSeasons, exportArenaLeague, importArenaLeague } =
			await import("../arena/runLeague.ts");
		const fsSync = await importNode("node:fs");
		if (env.LA_RESUME && fsSync.existsSync(env.LA_RESUME)) {
			await importArenaLeague(env.LA_RESUME);
		}
		await league.setGameAttributes({ spectator: true, smartCpu: true } as any);
		const { outlookSettings, teamOutlookSettings } =
			await import("../../worker/core/realisticFrontOffice/outlook.ts");
		const { draftStakeSettings } =
			await import("../../worker/core/smartCpu/draftStakes.ts");
		const { colaOptOutSettings } =
			await import("../../worker/core/smartCpu/colaOptOut.ts");
		const { smartClock } = await import("../../worker/core/smartCpu/clock.ts");
		const mode = env.LA_NEW ?? "even";
		const teams = await idb.cache.teams.getAll();
		const isNew = (tid: number) =>
			mode === "all"
				? true
				: mode === "none"
					? false
					: mode === "even"
						? tid % 2 === 0
						: tid % 2 === 1;
		const newSet = new Set(teams.map((t) => t.tid).filter(isNew));
		if (mode === "none") {
			draftStakeSettings.on = false;
			colaOptOutSettings.on = false;
			outlookSettings.tieredBonus = false;
		} else if (mode !== "all" && env.LA_ONLY === "stakes") {
			draftStakeSettings.teams = newSet;
		} else if (mode !== "all") {
			draftStakeSettings.teams = newSet;
			colaOptOutSettings.teams = newSet;
			for (const t of teams) {
				if (!isNew(t.tid)) {
					teamOutlookSettings.set(t.tid, { tieredBonus: false });
				}
			}
		}
		write({
			start: true,
			mode,
			draftType: g.get("draftType"),
			season: g.get("season"),
			newTids: [...newSet],
		});
		const seasons = Number(env.LA_SEASONS ?? 5);
		const first = g.get("season");
		const started = performance.now();
		for (let s = 0; s < seasons; s++) {
			const t0 = performance.now();
			await advanceSeasons(1);
			const season = g.get("season") - 1;
			const rows: any[] = [];
			const numRounds = g.get("numGamesPlayoffSeries", season).length;
			const drafted = (
				await idb.merged.players.getAll({ draftYear: season })
			).filter((p: any) => p.draft.round === 1);
			const events = (await idb.merged.events.getAll({ season })) as any[];
			for (const row of await idb.merged.teamSeasons.getAll({ season })) {
				const ts = { tid: row.tid, seasonAttrs: row };
				const own = drafted.find((p: any) => p.draft.originalTid === ts.tid);
				const t = await idb.cache.teams.get(ts.tid);
				rows.push({
					tid: ts.tid,
					isNew: isNew(ts.tid),
					won: ts.seasonAttrs.won,
					lost: ts.seasonAttrs.lost,
					rounds: ts.seasonAttrs.playoffRoundsWon,
					title: ts.seasonAttrs.playoffRoundsWon === numRounds,
					ownPick: own?.draft.pick ?? null,
					ownPickBy: own?.draft.tid ?? null,
					lottery: t?.draftLottery ?? null,
					optedOut: events.some(
						(e) =>
							e.type === "draftLottery" &&
							e.tids?.includes(ts.tid) &&
							/opted out/.test(e.text ?? ""),
					),
				});
			}
			// Where every top 7 pick since the start is now, and how good he is.
			const tops: any[] = [];
			for (let year = Number(env.LA_FIRST ?? first); year <= season; year++) {
				for (const p of await idb.merged.players.getAll({ draftYear: year })) {
					const pp = p as any;
					if (pp.draft.round === 1 && pp.draft.pick <= 7) {
						const r = pp.ratings.at(-1);
						tops.push({
							pid: pp.pid,
							year: pp.draft.year,
							pick: pp.draft.pick,
							by: pp.draft.tid,
							of: pp.draft.originalTid,
							tid: pp.tid,
							ovr: r?.ovr,
							pot: r?.pot,
							age: g.get("season") - pp.born.year,
							value: Math.round(pp.value),
						});
					}
				}
			}
			// Each team's best five by ovr.
			const cores: Record<number, number[]> = {};
			for (const p of await idb.cache.players.indexGetAll("playersByTid", [
				0,
				Infinity,
			])) {
				(cores[p.tid] ??= []).push(p.ratings.at(-1)!.ovr);
			}
			for (const k of Object.keys(cores)) {
				cores[Number(k)] = cores[Number(k)]!.sort((a, b) => b - a).slice(0, 8);
			}
			const clock: Record<string, number> = {};
			for (const [k, v] of Object.entries(smartClock)) {
				clock[k] = Math.round((v as any).ms / 1000);
			}
			if (env.LA_SAVE) {
				await exportArenaLeague(env.LA_SAVE);
			}
			write({
				season,
				minutes: (performance.now() - t0) / 60000,
				heapMB: Math.round(
					(globalThis as any).process.memoryUsage().heapUsed / 1e6,
				),
				rows,
				clock,
				tops,
				cores,
			});
		}
		write({
			done: true,
			seasons: g.get("season") - first,
			minutes: (performance.now() - started) / 60000,
		});
	},
);
