import { test } from "vitest";
import { loadLeagueFile } from "./loadLeague.ts";

// The seasons a team builds toward (outlookSettings.buildToward), version
// against version: half the teams counting them, half not, from a saved
// arena league over several seasons - each season's records and playoff runs,
// and every re-signing the smart CPU decided, a line of JSON in BT_OUT; the
// league saved at the end (BT_SAVE) for what became of each team's young
// players (docs/smart-cpu.md, "The seasons a team builds toward").
//   BT_LEAGUE=<arena save> BT_NEW=even|odd BT_SEASONS=4 BT_OUT=<file>
//   [BT_SAVE=<file>]
// About 25 min a season; at most 3 at once (each grows to 4-5 GB).
const env: Record<string, string | undefined> =
	(globalThis as any).process?.env ?? {};
const importNode = (name: string) => import(/* @vite-ignore */ name);

test.skipIf(!env.BT_OUT)(
	"build toward A/B",
	{ timeout: 7_200_000 * 4 },
	async () => {
		await importNode("fake-indexeddb/auto");
		const fs = await importNode("node:fs");
		const out = env.BT_OUT!;
		const write = (x: unknown) =>
			fs.appendFileSync(out, JSON.stringify(x) + "\n");
		await loadLeagueFile("arena:401");
		const { advanceSeasons, exportArenaLeague, importArenaLeague } =
			await import("../arena/runLeague.ts");
		await importArenaLeague(env.BT_LEAGUE!);
		const { g } = await import("../../worker/util/index.ts");
		const { idb } = await import("../../worker/db/index.ts");
		const { league } = await import("../../worker/core/index.ts");
		await league.setGameAttributes({ spectator: true, smartCpu: true } as any);
		const { teamOutlookSettings } =
			await import("../../worker/core/realisticFrontOffice/outlook.ts");
		const { reSignWatchers } =
			await import("../../worker/core/smartCpu/vanilla.ts");
		const mode = env.BT_NEW ?? "even";
		const isNew = (tid: number) =>
			mode === "even" ? tid % 2 === 0 : tid % 2 === 1;
		const teams = await idb.cache.teams.getAll();
		for (const t of teams) {
			if (!isNew(t.tid)) {
				teamOutlookSettings.set(t.tid, { buildToward: false });
			}
		}
		write({ start: true, mode, season: g.get("season") });
		reSignWatchers.push(({ p, ...x }) => {
			write({
				reSign: true,
				season: g.get("season"),
				...x,
				isNew: isNew(x.tid),
				ovr: p.ratings.at(-1)!.ovr,
				age: g.get("season") - p.born.year,
			});
		});
		const seasons = Number(env.BT_SEASONS ?? 4);
		for (let s = 0; s < seasons; s++) {
			const t0 = performance.now();
			await advanceSeasons(1);
			const season = g.get("season") - 1;
			const numRounds = g.get("numGamesPlayoffSeries", season).length;
			const rows: any[] = [];
			for (const row of await idb.merged.teamSeasons.getAll({ season })) {
				rows.push({
					tid: row.tid,
					isNew: isNew(row.tid),
					won: row.won,
					lost: row.lost,
					rounds: row.playoffRoundsWon,
					title: row.playoffRoundsWon === numRounds,
				});
			}
			write({
				season,
				minutes: Math.round((performance.now() - t0) / 60000),
				rows,
			});
		}
		if (env.BT_SAVE) {
			await exportArenaLeague(env.BT_SAVE);
		}
	},
);
