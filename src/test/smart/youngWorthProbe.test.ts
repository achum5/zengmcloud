import { test } from "vitest";
import { loadLeagueFile } from "./loadLeague.ts";

// Young good players' worth to their own teams, bad and good: each team's
// strength and title chances season by season, its title curves, and for
// each of its players 27 or younger rated 56+ his use to it, his market
// price, his chance of staying, what he adds each season, and - his deal
// ending this season - what re-signing him nets (docs/smart-cpu.md, "The
// seasons a team builds toward").
//   SP_LEAGUE=<arena save> SP_OUT=<file> [OUTLOOK_SET='{"buildToward":false}']
// About 30 s.
const env: Record<string, string | undefined> =
	(globalThis as any).process?.env ?? {};
const importNode = (name: string) => import(/* @vite-ignore */ name);

test.skipIf(!env.SP_LEAGUE)(
	"young worth probe",
	{ timeout: 7_200_000 },
	async () => {
		await importNode("fake-indexeddb/auto");
		const fs = await importNode("node:fs");
		const out = env.SP_OUT!;
		const write = (s: string) => fs.appendFileSync(out, s + "\n");
		await loadLeagueFile("arena:401");
		const { importArenaLeague } = await import("../arena/runLeague.ts");
		await importArenaLeague(env.SP_LEAGUE!);
		const { g } = await import("../../worker/util/index.ts");
		const { idb } = await import("../../worker/db/index.ts");
		const { league } = await import("../../worker/core/index.ts");
		await league.setGameAttributes({ spectator: true, smartCpu: true } as any);
		const { currentOutlook } =
			await import("../../worker/core/realisticFrontOffice/market.ts");
		const { viewFor, smartSigningPrice } =
			await import("../../worker/core/smartCpu/signing.ts");
		const O = await import("../../worker/core/realisticFrontOffice/outlook.ts");
		const { getContractDemand } =
			await import("../../worker/core/contract/index.ts");
		const { contractOf } =
			await import("../../worker/core/realisticFrontOffice/contractOf.ts");
		const t0 = performance.now();
		const outlook: any = await currentOutlook();
		const view: any = viewFor(outlook);
		await view.prime();
		const secs = Math.round((performance.now() - t0) / 1000);
		write(
			`outlook+prime ${secs}s season ${g.get("season")} phase ${g.get("phase")}`,
		);
		const season = g.get("season");
		const all = await idb.cache.players.indexGetAll("playersByTid", [
			0,
			Infinity,
		]);
		const fmt = (xs: number[], k: number, d: number) =>
			xs.map((x) => (k * x).toFixed(d)).join(" ");
		for (let tid = 0; tid < g.get("numTeams"); tid++) {
			const h = await view.holdingsOf(tid);
			const sAll: number[] = O.teamStrengths(outlook, tid, h.players, h.picks);
			const title = sAll.map(
				(s, y) => O.seasonValue(outlook, y, s, tid) / O.PATIENCE ** y,
			);
			write(
				`\n== tid ${tid} value ${view.value(tid, h).toFixed(3)} strength ${fmt(sAll, 1, 1)}\n   title/yr% ${fmt(title, 100, 1)}`,
			);
			const cv = O.curvesFor(outlook, tid);
			write(
				`   curves ${JSON.stringify({ t: cv.title, p: cv.playoff, w: outlook.ambition ?? 0.01 })}`,
			);
			const young = all.filter(
				(p: any) =>
					p.tid === tid &&
					season - p.born.year <= 27 &&
					p.ratings.at(-1).ovr >= 56,
			);
			await O.ensureRetention(outlook, young, tid);
			for (const p of young as any[]) {
				const one = { players: [p], picks: [] };
				const use = view.useOfNow(tid, one, h);
				const price = view.priceNow(one, [tid]);
				const rest = h.players.filter((x: any) => x !== p);
				const sO: number[] = O.teamStrengths(outlook, tid, rest, h.picks);
				const diffs = sAll.map(
					(s, y) =>
						O.seasonValue(outlook, y, s, tid) -
						O.seasonValue(outlook, y, sO[y]!, tid),
				);
				const c = contractOf(p);
				let resign = "";
				if (c.exp <= season) {
					let d: { amount: number; exp: number };
					try {
						d = getContractDemand(p);
					} catch {
						d = {
							amount: Math.min(
								g.get("maxContract"),
								Math.max(g.get("minContract"), Math.round(c.amount * 1.5)),
							),
							exp: season + 4,
						};
					}
					const r = smartSigningPrice(
						outlook,
						{ tid, players: h.players, picks: h.picks },
						p,
						{ amount: d.amount, exp: d.exp },
					);
					resign = ` RESIGN@${d.amount}/${d.exp} net ${r.net.toFixed(4)}`;
				}
				const dStr = sAll.map((s, y) => s - sO[y]!);
				write(
					` pid ${p.pid} age ${season - p.born.year} ovr ${p.ratings.at(-1).ovr}/${p.ratings.at(-1).pot} $${c.amount}->${c.exp} ret ${O.retentionOf(outlook, p.pid, tid)} use ${use.toFixed(4)} price ${price.toFixed(4)}${resign}\n   dStr ${fmt(dStr, 1, 2)}\n   dVal(1e-3) ${fmt(diffs, 1000, 1)}`,
				);
			}
		}
	},
);
