import { test } from "vitest";
import { PHASE } from "../../common/constants.ts";
import { makeSeededRandom } from "../../common/random.ts";
import type { Player } from "../../common/types.ts";
import { processTeam } from "../../worker/core/game/loadTeams.ts";
import { createGameSim } from "../../worker/core/GameSim.ts";
import { idb } from "../../worker/db/index.ts";
import { g, helpers } from "../../worker/util/index.ts";
import { loadLeagueFile } from "../smart/loadLeague.ts";
import { inGameOrder, type SimTeam } from "./simTools.ts";

// PLAYING HURT, IN THE GAME'S OWN SIM: one player of a team's healthy best 15
// at a time - healthy, playing through an injury with so many classic days
// left (composite ratings times 1 - 0.025 a day, as loadTeams plays him), or
// out - against the other teams in turn, each way on the same random numbers.
// What he keeps of his worth to the team at each count of days, his minutes,
// and with PH_INJURIES the chance he is hurt in the game.
//   PH_LEAGUE=<league.json | arena:<lid>> [PH_GAMES=60] [PH_RANKS=1,2,3,5,7]
//   [PH_DAYS=0,1,2,4,6,8,10] [PH_MODE=reg|po] [PH_INJURIES=1] PH_OUT=<file>
//   [PH_JSON=<file>]
//   npx vitest --run --project basketball src/test/impact/playHurtLab.test.ts
const env: Record<string, string | undefined> =
	(globalThis as any).process?.env ?? {};
const importNode = (name: string) => import(/* @vite-ignore */ name);

const OUT = -1;

test.skipIf(!env.PH_LEAGUE)(
	"play hurt lab",
	{ timeout: 7_200_000 },
	async () => {
		await importNode("fake-indexeddb/auto");
		const fs = await importNode("node:fs");
		const lines: string[] = [];
		const log = (x: string) => {
			lines.push(x);
			fs.writeFileSync(env.PH_OUT ?? "/dev/stdout", lines.join("\n") + "\n");
		};
		await loadLeagueFile(env.PH_LEAGUE!);
		const { playerLine, rosterPoints } =
			await import("../../worker/core/realisticFrontOffice/strength.ts");
		const games = Number(env.PH_GAMES ?? 60);
		const ranks = (env.PH_RANKS ?? "1,2,3,5,7").split(",").map(Number);
		const days = (env.PH_DAYS ?? "0,1,2,4,6,8,10").split(",").map(Number);
		const playoffs = env.PH_MODE === "po";
		const injuries = !!env.PH_INJURIES;
		g.setWithoutSavingToDB(
			"phase",
			playoffs ? PHASE.PLAYOFFS : PHASE.REGULAR_SEASON,
		);
		const teams = (await idb.cache.teams.getAll()).filter((t) => !t.disabled);
		// Each team's own setting (10 classic days), as a user's would be.
		g.setWithoutSavingToDB("spectator", false);
		g.setWithoutSavingToDB(
			"userTids",
			teams.map((t) => t.tid),
		);
		const season = g.get("season");
		const healthy = (ps: Player[]) =>
			ps.map((p) => ({
				...p,
				injury: { type: "Healthy", gamesRemaining: 0 },
			}));
		const rosters = new Map<number, Player[]>();
		const base = new Map<number, SimTeam>();
		const toSim = (tid: number, roster: Player[]) =>
			processTeam(
				{
					tid,
					playThroughInjuries: [10, 10],
					depth: undefined,
				} as any,
				{ won: 0, lost: 0, tied: 0, otl: 0, cid: 0, did: 0 },
				roster,
			);
		for (const t of teams) {
			const roster = inGameOrder(
				healthy(await idb.cache.players.indexGetAll("playersByTid", t.tid))
					.sort((a, b) => b.valueNoPot - a.valueNoPot)
					.slice(0, 15),
			);
			rosters.set(t.tid, roster);
			base.set(t.tid, await toSim(t.tid, roster));
		}
		const { default: ovrOf } =
			await import("../../worker/core/player/ovr.basketball.ts");
		const { RATINGS } = await import("../../common/constants.basketball.ts");
		const lineOf = (p: Player, factor = 1, keepPlace = false) => {
			const r = p.ratings.at(-1)! as any;
			// Hurt, as the model would see him: every rating (and so every
			// composite) times the factor, rated again.
			const ratings =
				factor === 1
					? r
					: (() => {
							const scaled: any = { ...r };
							for (const key of RATINGS) {
								scaled[key] = r[key] * factor;
							}
							scaled.ovr = ovrOf(scaled);
							return scaled;
						})();
			return {
				...playerLine(ratings, r.pos),
				valueNoPot: p.valueNoPot * (keepPlace ? 1 : factor),
				age: season - p.born.year,
			};
		};
		// PH_MODELS=<file>: no games, the model's prices of each case - the
		// hurt man's place in the pecking order by his value as hurt (A) or as
		// healthy (B, where the sim's roster order keeps him) - to set beside a
		// run's PH_JSON.
		if (env.PH_MODELS) {
			const out: any[] = [];
			for (const t of teams) {
				const roster = rosters.get(t.tid)!;
				const byValue = [...roster].sort((a, b) => b.valueNoPot - a.valueNoPot);
				for (const rank of ranks) {
					const target = byValue[rank - 1];
					if (!target) {
						continue;
					}
					const modelOut = rosterPoints(
						roster.filter((p) => p !== target).map((p) => lineOf(p)),
					);
					for (const d of days) {
						const f = 1 - 0.025 * d;
						const price = (keepPlace: boolean) =>
							rosterPoints(
								roster.map((p) =>
									lineOf(p, p === target ? f : 1, p === target && keepPlace),
								),
							) - modelOut;
						out.push({
							team: t.abbrev,
							rank,
							days: d,
							A: price(false),
							B: price(true),
						});
					}
				}
			}
			fs.writeFileSync(env.PH_MODELS, JSON.stringify(out));
			log(`${out.length} model rows`);
			return;
		}
		let gid = 0;
		const play = (t0: SimTeam, t1: SimTeam) =>
			createGameSim({
				gid: gid++,
				day: 1,
				teams: [t0, t1] as any,
				doPlayByPlay: false,
				homeCourtFactor: 1,
				neutralSite: false,
				allStarGame: false,
				baseInjuryRate: injuries ? g.get("injuryRate") : 0,
			} as any).run() as any;

		const started = Date.now();
		const rows: any[] = [];
		log(
			`mode ${playoffs ? "playoffs" : "regular"}, ${games} games a case, ranks ${ranks.join(",")}, days ${days.join(",")}${injuries ? ", injuries on" : ""}`,
		);
		log(
			"team | rank | player | ovr | value | model in-out | case | margin vs out | model hurt vs out | share kept | min | hurt/game",
		);
		for (const [ti, t] of teams.entries()) {
			const roster = rosters.get(t.tid)!;
			const byValue = [...roster].sort((a, b) => b.valueNoPot - a.valueNoPot);
			for (const rank of ranks) {
				const target = byValue[rank - 1];
				if (!target) {
					continue;
				}
				const modelIn = rosterPoints(roster.map((p) => lineOf(p)));
				const modelOut = rosterPoints(
					roster.filter((p) => p !== target).map((p) => lineOf(p)),
				);
				const results = new Map<
					number,
					{ margin: number; wins: number; min: number; hurt: number }
				>();
				for (const d of [OUT, ...days]) {
					const changed = roster.map((p) =>
						p === target
							? {
									...p,
									injury: {
										type: d === 0 ? "Healthy" : "Sprained Ankle",
										gamesRemaining: d === OUT ? 50 : d,
									},
								}
							: p,
					);
					const sim = await toSim(t.tid, changed);
					const r = { margin: 0, wins: 0, min: 0, hurt: 0 };
					for (let i = 0; i < games; i++) {
						let oi = (ti + 1 + i) % teams.length;
						if (oi === ti) {
							oi = (oi + 1) % teams.length;
						}
						const opp = base.get(teams[oi]!.tid)!;
						const home = i % 2 === 0;
						Math.random = makeSeededRandom(
							t.tid * 1_000_003 + rank * 100_003 + i * 1009 + 7,
						);
						const result = home
							? play(helpers.deepCopy(sim), helpers.deepCopy(opp))
							: play(helpers.deepCopy(opp), helpers.deepCopy(sim));
						const us = result.team[home ? 0 : 1];
						const them = result.team[home ? 1 : 0];
						const m = us.stat.pts - them.stat.pts;
						r.margin += m;
						r.wins += m > 0 ? 1 : 0;
						const me = us.player.find((p: any) => p.id === target.pid);
						r.min += me?.stat.min ?? 0;
						r.hurt += me?.injured && me?.newInjury ? 1 : 0;
					}
					r.margin /= games;
					r.wins /= games;
					r.min /= games;
					r.hurt /= games;
					results.set(d, r);
				}
				const out = results.get(OUT)!;
				const full = results.get(0);
				const rating = target.ratings.at(-1)!;
				for (const d of days) {
					const r = results.get(d)!;
					const kept =
						full && full.margin - out.margin !== 0
							? (r.margin - out.margin) / (full.margin - out.margin)
							: Number.NaN;
					const row = {
						team: t.abbrev,
						rank,
						pid: target.pid,
						name: `${target.firstName} ${target.lastName}`,
						ovr: rating.ovr,
						value: target.valueNoPot,
						age: season - target.born.year,
						model: modelIn - modelOut,
						modelHurt:
							rosterPoints(
								roster.map((p) => lineOf(p, p === target ? 1 - 0.025 * d : 1)),
							) - modelOut,
						days: d,
						margin: r.margin - out.margin,
						kept,
						min: r.min,
						outMin: out.min,
						hurt: r.hurt,
						wins: r.wins - out.wins,
					};
					rows.push(row);
					log(
						`${t.abbrev.padEnd(4)} | ${rank} | ${row.name.slice(0, 18).padEnd(18)} | ${rating.ovr} | ${target.valueNoPot.toFixed(1)} | ${row.model.toFixed(2)} | ${d} | ${row.margin.toFixed(2)} | ${row.modelHurt.toFixed(2)} | ${Number.isNaN(kept) ? "-" : kept.toFixed(2)} | ${r.min.toFixed(1)} | ${r.hurt.toFixed(3)}`,
					);
				}
			}
			log(
				`  (${ti + 1}/${teams.length} teams, ${((Date.now() - started) / 1000).toFixed(0)} s)`,
			);
		}
		// Pooled: margin over out at each count of days, by rank, against the
		// healthy margin over out.
		log("");
		log(
			"rank | days | margin vs out (mean) | share of healthy | model | min | hurt/game",
		);
		for (const rank of ranks) {
			const healthyRows = rows.filter((r) => r.rank === rank && r.days === 0);
			const healthyMargin =
				healthyRows.reduce((s, r) => s + r.margin, 0) /
				Math.max(1, healthyRows.length);
			for (const d of days) {
				const rs = rows.filter((r) => r.rank === rank && r.days === d);
				const mean = (k: string) =>
					rs.reduce((s, r) => s + r[k], 0) / Math.max(1, rs.length);
				log(
					`${rank} | ${d} | ${mean("margin").toFixed(3)} | ${(mean("margin") / healthyMargin).toFixed(3)} | ${mean("modelHurt").toFixed(3)} | ${mean("min").toFixed(1)} | ${mean("hurt").toFixed(4)}`,
				);
			}
		}
		if (env.PH_JSON) {
			fs.writeFileSync(env.PH_JSON, JSON.stringify(rows));
		}
	},
);
