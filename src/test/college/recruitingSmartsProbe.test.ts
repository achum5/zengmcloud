import { afterAll, beforeAll, test } from "vitest";
import { PHASE } from "../../common/constants.ts";
import { makeSeededRandom } from "../../common/random.ts";
import type { Player } from "../../common/types.ts";
import { draft } from "../../worker/core/index.ts";
import {
	getRecruits,
	interestIn,
	LAST_WEEK,
	loadSchoolCtxs,
	type SchoolCtx,
} from "../../worker/core/collegeLevel/recruiting.ts";
import {
	getPortal,
	PORTAL_LAST_WEEK,
	PORTAL_ROUNDS,
	portalTick,
} from "../../worker/core/collegeLevel/portal.ts";
import { collegeLevelPlayers } from "../../worker/core/collegeLevel/players.ts";
import { idb } from "../../worker/db/index.ts";
import { g } from "../../worker/util/index.ts";
import { conditions, createLeague, runSeasons } from "./proCollegeRun.ts";

// How smart computer schools are about who they spend scholarships on
// (Alex, 2026-12-08): a played pro league with college, every school run
// by the computer. Each season, when recruiting ends and when the portal's
// last round is done, every school's commits against the players who'd
// have come (who liked it at least as much as where they went, or found no
// spot): a "worse signee" is a commit that one of them would have beaten.
// Plus rosters by conference tier, positions, and the usual balance lines.
// One JSON line a season to RS_PROBE_OUT. Skipped unless it's set.

const env = (globalThis as any).process?.env ?? {};
const OUT = env.RS_PROBE_OUT as string | undefined;
const SEASONS = Number(env.RS_PROBE_SEASONS ?? 6);
const SEED = Number(env.RS_PROBE_SEED ?? 1);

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

const r1 = (x: number) => Math.round(10 * x) / 10;
const mean = (xs: number[]) =>
	xs.length > 0 ? r1(xs.reduce((a, b) => a + b, 0) / xs.length) : 0;

// Each school's commits on a board against the players it could have had.
const boardRegret = (
	board: Player[],
	ctxs: Map<number, SchoolCtx>,
	week: number,
	tierOf: Map<number, number>,
) => {
	const interest = (p: Player, sid: number) => {
		const x = p.recruit!.suitors.find((y) => y.sid === sid);
		return x ? interestIn(p.recruit!, x, week, ctxs.get(sid)) : -Infinity;
	};
	const bySchool = new Map<number, Player[]>();
	for (const p of board) {
		const sid = p.recruit!.committed;
		if (sid !== undefined) {
			bySchool.set(sid, [...(bySchool.get(sid) ?? []), p]);
		}
	}
	let signees = 0;
	let worse = 0;
	let regret = 0;
	const worseByTier = [0, 0, 0, 0];
	const signeesByTier = [0, 0, 0, 0];
	const valueByTier: number[][] = [[], [], [], []];
	let open = 0;
	for (const [sid, ctx] of ctxs) {
		const mine = bySchool.get(sid) ?? [];
		open += Math.max(0, ctx.open - mine.length);
		if (mine.length === 0) {
			continue;
		}
		const tier = (tierOf.get(sid) ?? 4) - 1;
		const could = board.filter((p) => {
			const rec = p.recruit!;
			if (rec.committed === sid) {
				return false;
			}
			const own = interest(p, sid);
			if (own === -Infinity) {
				return false;
			}
			return rec.committed === undefined || own >= interest(p, rec.committed);
		});
		const best = [...mine, ...could]
			.sort((a, b) => b.value - a.value)
			.slice(0, mine.length);
		const bestSet = new Set(best);
		signees += mine.length;
		signeesByTier[tier]! += mine.length;
		for (const p of mine) {
			valueByTier[tier]!.push(p.value);
			if (!bestSet.has(p)) {
				worse += 1;
				worseByTier[tier]! += 1;
			}
		}
		regret +=
			best.reduce((a, p) => a + p.value, 0) -
			mine.reduce((a, p) => a + p.value, 0);
	}
	const uncommitted = board
		.filter((p) => p.recruit!.committed === undefined)
		.map((p) => p.value)
		.sort((a, b) => b - a);
	return {
		board: board.length,
		signees,
		worseShare: r1((100 * worse) / Math.max(1, signees)),
		worseShareByTier: worseByTier.map((w, i) =>
			r1((100 * w) / Math.max(1, signeesByTier[i]!)),
		),
		regretPerSignee: r1(regret / Math.max(1, signees)),
		signeeValueByTier: valueByTier.map(mean),
		openUnfilled: open,
		uncommitted: uncommitted.length,
		uncommittedTop5: uncommitted.slice(0, 5).map(r1),
	};
};

const GROUP: Record<string, number> = {
	PG: 0,
	SG: 0,
	G: 0,
	GF: 1,
	SF: 1,
	F: 1,
	PF: 2,
	FC: 2,
	C: 2,
};

test.skipIf(!OUT)(
	"recruiting smarts probe",
	{ timeout: 24 * 3600 * 1000 },
	async () => {
		const fs = await importNode("node:fs");
		const write = (line: object) =>
			fs.appendFileSync(OUT, JSON.stringify(line) + "\n");
		await createLeague(8900 + SEED, true);
		const tierOfNow = () => {
			const confTier = new Map(
				(g.get("collegeConfs") ?? []).map((c) => [c.cid, c.tier]),
			);
			return idb.cache.schools
				.getAll()
				.then(
					(schools) =>
						new Map(schools.map((s) => [s.sid, confTier.get(s.cid) ?? 4])),
				);
		};
		let hsDone = -1;
		let portalDone = -1;
		const t0 = performance.now();
		await runSeasons({
			seasons: SEASONS,
			college: true,
			write: (line: any) => {
				const c = line.college ?? {};
				write({
					kind: "season",
					season: line.season,
					tierTop8: c.tierTop8,
					tierWinPct: c.tierWinPct,
					prestigeByTier: c.prestigeByTier,
					prestigeMoved10: c.prestigeMoved10,
					bigBeatsSmall: c.bigBeatsSmall,
					fourFiveStarFreshmenByTier: c.fourFiveStarFreshmenByTier,
					ratingSD: c.strengthFit?.ratingSD,
					ratingByTier: c.strengthFit?.ratingByTier,
					champ: c.postseason?.champ,
					portal: c.portal,
					proTop8: line.pro?.top8,
					draftOvrTop30: line.draft?.ovrTop30,
					draftPotTop30: line.draft?.potTop30,
					secs: line.secs,
				});
			},
			heapMB: () => undefined,
			sizes: async () => ({}),
			atDraft: async () => {
				await draft.runPicks({ type: "untilEnd" }, conditions);
			},
			atPreseason: async (season) => {
				// Rosters as the season starts: positions, sizes.
				const players = (await collegeLevelPlayers()).filter(
					(p) => p.school && p.school.year0 <= season && !p.recruit,
				);
				const bySchool = Map.groupBy(players, (p) => p.school!.sid);
				let thin = 0;
				const sizes: number[] = [];
				const groups = [0, 0, 0];
				for (const list of bySchool.values()) {
					sizes.push(list.length);
					const n = [0, 0, 0];
					for (const p of list) {
						n[GROUP[p.ratings.at(-1)!.pos] ?? 1]! += 1;
					}
					for (let i = 0; i < 3; i++) {
						groups[i]! += n[i]!;
					}
					if (n.some((x) => x < 3)) {
						thin += 1;
					}
				}
				sizes.sort((a, b) => a - b);
				// Newcomers by conference tier: freshmen and transfers.
				const tierOf = await tierOfNow();
				const fresh: number[][] = [[], [], [], []];
				const moved: number[][] = [[], [], [], []];
				for (const p of players) {
					const t = (tierOf.get(p.school!.sid) ?? 4) - 1;
					if (p.school!.year0 === season && !p.school!.from?.length) {
						fresh[t]!.push(p.value);
					} else if (p.school!.joined === season) {
						moved[t]!.push(p.value);
					}
				}
				// The 100 best newcomers (by value): how many at each tier.
				const best100 = [0, 0, 0, 0];
				for (const p of players
					.filter(
						(q) =>
							(q.school!.year0 === season && !q.school!.from?.length) ||
							q.school!.joined === season,
					)
					.sort((a, b) => b.value - a.value)
					.slice(0, 100)) {
					best100[(tierOf.get(p.school!.sid) ?? 4) - 1]! += 1;
				}
				write({
					kind: "newcomers",
					season,
					freshmen: fresh.map((x) => x.length),
					freshmenValue: fresh.map(mean),
					transfers: moved.map((x) => x.length),
					transfersValue: moved.map(mean),
					best100ByTier: best100,
					// Each tier's whole roster value, top 8.
					top8Value: [0, 1, 2, 3].map((t) =>
						mean(
							[...bySchool.entries()]
								.filter(([sid]) => (tierOf.get(sid) ?? 4) - 1 === t)
								.map(([, list]) =>
									mean(
										list
											.map((p) => p.value)
											.sort((a, b) => b - a)
											.slice(0, 8),
									),
								),
						),
					),
				});
				write({
					kind: "preseason",
					season,
					schools: bySchool.size,
					thinAtAPosition: thin,
					groupShare: groups.map((x) => r1((100 * x) / players.length)),
					rosterSize: [
						sizes[0],
						sizes[Math.floor(sizes.length / 2)],
						sizes.at(-1),
					],
					secs: Math.round((performance.now() - t0) / 1000),
				});
			},
			afterPhase: async (ph, season) => {
				const now = g.get("phase");
				if (
					now === PHASE.PLAYOFFS &&
					ph !== PHASE.PLAYOFFS &&
					hsDone !== season
				) {
					hsDone = season;
					const board = await getRecruits(season);
					const { ctxs } = await loadSchoolCtxs();
					write({
						kind: "hs",
						season,
						week: g.get("collegeRecruitWeek"),
						...boardRegret(board, ctxs, LAST_WEEK, await tierOfNow()),
					});
				}
				if (ph === PHASE.RESIGN_PLAYERS && portalDone !== season) {
					portalDone = season;
					// Its last round now (closePortal would play it first thing in
					// the preseason), so the board is as it closes.
					while (
						(g.get("collegePortalRound") ?? PORTAL_ROUNDS) < PORTAL_ROUNDS
					) {
						await portalTick();
					}
					const board = await getPortal();
					const { ctxs } = await loadSchoolCtxs(true);
					// Transfers committed: would they start (top 5) or play (top
					// 8) at their new school, by ovr.
					const ovrsOf = new Map<number, number[]>();
					for (const [sid, ctx] of ctxs) {
						ovrsOf.set(sid, ctx.returningOvrs);
					}
					let top5 = 0;
					let top8 = 0;
					let n = 0;
					for (const p of board) {
						const sid = p.recruit!.committed;
						if (sid === undefined) {
							continue;
						}
						const ovr = p.ratings.at(-1)!.ovr;
						const ahead = (ovrsOf.get(sid) ?? []).filter((x) => x > ovr).length;
						n += 1;
						if (ahead < 5) {
							top5 += 1;
						}
						if (ahead < 8) {
							top8 += 1;
						}
					}
					if (env.RS_PROBE_DEBUG) {
						const commitsBy = new Map<number, number>();
						for (const p of board) {
							const c = p.recruit!.committed;
							if (c !== undefined) {
								commitsBy.set(c, (commitsBy.get(c) ?? 0) + 1);
							}
						}
						write({
							kind: "portalDebug",
							round: g.get("collegePortalRound"),
							sample: board.slice(0, 25).map((p) => ({
								value: r1(p.value),
								ready: p.recruit!.ready,
								committed: p.recruit!.committed,
								suitors: p.recruit!.suitors.map((x) => ({
									sid: x.sid,
									i: r1(interestIn(p.recruit!, x, 9, ctxs.get(x.sid))),
									open: ctxs.get(x.sid)?.open,
									commits: commitsBy.get(x.sid) ?? 0,
								})),
							})),
						});
					}
					write({
						kind: "portal",
						season,
						...boardRegret(board, ctxs, PORTAL_LAST_WEEK, await tierOfNow()),
						// Players their schools released for a better transfer.
						released: board.filter((p) => p.recruit!.transfer!.released).length,
						committedStartShare: r1((100 * top5) / Math.max(1, n)),
						committedTop8Share: r1((100 * top8) / Math.max(1, n)),
					});
				}
			},
		});
	},
);
