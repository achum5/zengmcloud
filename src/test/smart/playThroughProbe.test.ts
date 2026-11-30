import { test } from "vitest";
import { makeSeededRandom } from "../../common/random.ts";
import { loadLeagueFile } from "./loadLeague.ts";

// The smart CPU's Play Through Injuries calls through a season, on an owner's
// league with every team the CPU's: each night, every hurt man's days and
// the limit his team plays him to, what that gains (titles), and the time it
// takes - PT_LEAGUE=<league.json> PT_OUT=<file> [PT_SEED=77]
// [PT_NIGHTS=400].
const env: Record<string, string | undefined> =
	(globalThis as any).process?.env ?? {};
const importNode = (name: string) => import(/* @vite-ignore */ name);

test.skipIf(!env.PT_LEAGUE)(
	"play through probe",
	{ timeout: 7_200_000 },
	async () => {
		await importNode("fake-indexeddb/auto");
		const fs = await importNode("node:fs");
		const lines: string[] = [];
		const log = (x: string) => {
			lines.push(x);
			fs.writeFileSync(env.PT_OUT!, lines.join("\n") + "\n");
		};
		await loadLeagueFile(env.PT_LEAGUE!);
		Math.random = makeSeededRandom(Number(env.PT_SEED ?? 77));
		const { g } = await import("../../worker/util/index.ts");
		const { idb } = await import("../../worker/db/index.ts");
		const { phase, league, game } = await import("../../worker/core/index.ts");
		const { PHASE } = await import("../../common/constants.ts");
		const { smartHumans } =
			await import("../../worker/core/smartCpu/signing.ts");
		const { smartClock } = await import("../../worker/core/smartCpu/clock.ts");
		const { playThroughWatch } =
			await import("../../worker/core/smartCpu/playThrough.ts");
		smartHumans.tids = [...g.get("userTids")];
		await league.setGameAttributes({ spectator: true });
		await phase.newPhase(PHASE.REGULAR_SEASON, {});
		const season = g.get("season");
		const abbrev = new Map(
			(await idb.cache.teams.getAll()).map((t) => [t.tid, t.abbrev]),
		);

		type Call = {
			tid: number;
			pid: number;
			days: number;
			limit: number;
			gain: number;
			player: { gain: readonly number[]; hazard: readonly number[] };
		};
		let calls: Call[] = [];
		playThroughWatch.onCall = (c) => calls.push(c);
		// What a win is worth, each time it's worked out: millititles a win,
		// the season's worth and the playoff chance, strongest first.
		const worthLines: string[] = [];
		playThroughWatch.onWorth = (worth, strengths) => {
			worthLines.push(
				[...strengths.entries()]
					.sort((a, b) => b[1] - a[1])
					.map(([tid, s]) => {
						const w = worth.get(tid);
						if (!w) {
							return `${abbrev.get(tid)} -`;
						}
						// The game it most wants: against its rival for a place.
						const [rival, most] = [...w.over.entries()].sort(
							(a, b) => b[1] - a[1],
						)[0] ?? [-1, 0];
						return `${abbrev.get(tid)} ${s.toFixed(1)}: ${(w.win * 1000).toFixed(2)} mT a win, ${(most * 1000).toFixed(2)} over ${abbrev.get(rival)}, season ${(w.season * 1000).toFixed(0)} mT, playoffs ${(w.playoffs * 100).toFixed(0)}%`;
					})
					.join("\n    "),
			);
		};
		// By phase: [days][limit] counts.
		const tally = new Map<string, number[][]>();
		const clock = (k: string) => smartClock[k]?.ms ?? 0;
		const start = performance.now();
		let slowest = 0;
		log(`season ${season}, all teams CPU`);
		for (let night = 1; night <= Number(env.PT_NIGHTS ?? 400); night++) {
			const ph = g.get("phase");
			if (ph > PHASE.PLAYOFFS) {
				break;
			}
			calls = [];
			const before = clock("play through");
			const worthBefore = clock("play through: win worth");
			const t = performance.now();
			await game.play(1, {});
			const ms = clock("play through") - before;
			slowest = Math.max(slowest, ms);
			const label = ph === PHASE.PLAYOFFS ? "playoffs" : "regular";
			const table =
				tally.get(label) ??
				Array.from({ length: 11 }, () => new Array(11).fill(0));
			tally.set(label, table);
			// The calls for the night ahead (the last made, after the night's
			// games), each man once.
			const last = new Map<number, Call>();
			for (const c of calls) {
				last.set(c.pid, c);
			}
			const shown: string[] = worthLines
				.splice(0)
				.map((x) => `worth:\n    ${x}`);
			for (const c of last.values()) {
				if (c.days <= 10) {
					table[c.days]![c.limit]! += 1;
				}
				if (c.days <= 10 && (c.limit > 0 || c.gain > 0)) {
					const p = await idb.cache.players.get(c.pid);
					shown.push(
						`${abbrev.get(c.tid)} ${p ? `${p.firstName} ${p.lastName}` : c.pid} ${c.days}d -> ${c.limit} (+${(c.gain * 1000).toFixed(2)} mT; pts healthy ${c.player.gain[0]!.toFixed(2)}, now ${c.player.gain[Math.min(10, c.days)]!.toFixed(2)}, hurt ${(c.player.hazard[Math.min(10, c.days)]! * 100).toFixed(1)}%)`,
					);
				}
			}
			log(
				`night ${night} ${label}: plan ${ms.toFixed(0)} ms (worth ${(clock("play through: win worth") - worthBefore).toFixed(0)}), night ${((performance.now() - t) / 1000).toFixed(1)} s, ${last.size} hurt${shown.length ? `\n  ${shown.join("\n  ")}` : ""}`,
			);
		}
		log("");
		log(
			`all ${((performance.now() - start) / 60000).toFixed(1)} min, play through ${(clock("play through") / 1000).toFixed(1)} s (worth ${(clock("play through: win worth") / 1000).toFixed(1)} s), slowest night ${slowest.toFixed(0)} ms`,
		);
		for (const [label, table] of tally) {
			log("");
			log(`${label}: men-nights by days left (rows) and limit (columns 0-10)`);
			for (let d = 1; d <= 10; d++) {
				log(`${String(d).padStart(2)}d | ${table[d]!.join(" ")}`);
			}
		}
	},
);
