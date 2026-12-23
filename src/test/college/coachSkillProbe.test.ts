import { afterAll, beforeAll, test } from "vitest";
import { PHASE } from "../../common/constants.ts";
import { makeSeededRandom } from "../../common/random.ts";
import { last } from "../../common/utils.ts";
import { collegeBoardAction } from "../../worker/core/collegeLevel/actions.ts";
import { collegeLevelPlayers } from "../../worker/core/collegeLevel/players.ts";
import { schoolSeasonNow } from "../../worker/core/collegeLevel/read.ts";
import { recruitingBoard } from "../../worker/core/collegeLevel/recruitingBoard.ts";
import { collegeStayAction } from "../../worker/core/collegeLevel/stay.ts";
import { postseasonScore } from "../../worker/core/collegeLevel/athleticDirector.ts";
import { idb } from "../../worker/db/index.ts";
import { g } from "../../worker/util/index.ts";
import { createLeague, runSeasons } from "./proCollegeRun.ts";

// What a coach's work is worth: schools at every level coached by a plan,
// next to the computer's at the same prestige. "sharp" works its board every
// week the way a good player would (the best players it has a real shot at,
// offers at their ask, High on the best); "casual" makes offers to the list
// it's handed and pays everyone. One JSON line a season to SKILL_OUT, every
// school's prestige, record, tournament, class and roster. Skipped unless
// it's set.

const env = (globalThis as any).process?.env ?? {};
const OUT = env.SKILL_OUT as string | undefined;
const SEASONS = Number(env.SKILL_SEASONS ?? 4);
const SEED = Number(env.SKILL_SEED ?? 1);
const LEVELS = [90, 70, 50, 30, 15];
const EACH = Number(env.SKILL_EACH ?? 1);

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

type Plan = "sharp" | "casual";

const act = async (action: Parameters<typeof collegeBoardAction>[0]) =>
	(await collegeBoardAction(action)).error;

// One coach's moves on the board that's open (the class or the portal).
const workBoard = async (sid: number, plan: Plan) => {
	g.setWithoutSavingToDB("userSid", sid);
	const board = await recruitingBoard();
	const school = board.school;
	if (!school || board.week === undefined) {
		return;
	}
	const rows = board.recruits;
	const mine = rows.filter((r) => r.committedToYou);
	const onList = rows.filter((r) => r.priority !== undefined);
	let spots = school.open - mine.length;
	let nilLeft = school.nilBudget - school.nilPledged;
	if (plan === "casual") {
		for (const r of onList) {
			if (!r.committed && r.offer === undefined && r.ask <= nilLeft) {
				if (!(await act({ type: "offer", pid: r.pid, nil: r.ask }))) {
					nilLeft -= r.ask;
				}
			} else if (r.committed && !r.committedToYou && r.offer !== undefined) {
				await act({ type: "pull", pid: r.pid });
				nilLeft += r.offer;
			}
		}
		return;
	}
	// Off the list: gone elsewhere.
	let listed = onList.length;
	for (const r of onList) {
		if (r.committed && !r.committedToYou) {
			if (r.offer !== undefined) {
				await act({ type: "pull", pid: r.pid });
				nilLeft += r.offer;
			}
			await act({ type: "remove", pid: r.pid });
			listed -= 1;
		}
	}
	if (spots <= 0) {
		return;
	}
	const out = onList.filter((r) => !r.committed && r.offer !== undefined);
	spots -= out.length;
	// The best he has a real shot at that his NIL covers.
	const targets = rows
		.filter((r) => !r.committed && r.offer === undefined && (r.shot ?? 0) >= 50)
		.sort(
			(a, b) => b.ratings.pot + b.ratings.ovr - a.ratings.pot - a.ratings.ovr,
		);
	for (const r of targets) {
		if (spots <= 0) {
			break;
		}
		if (r.ask > nilLeft) {
			continue;
		}
		if (r.priority === undefined) {
			if (listed >= board.maxTargets) {
				const drop = onList.find((x) => !x.committed && x.offer === undefined);
				if (!drop) {
					break;
				}
				await act({ type: "remove", pid: drop.pid });
				onList.splice(onList.indexOf(drop), 1);
				listed -= 1;
			}
			if (await act({ type: "add", pid: r.pid, priority: 3 })) {
				continue;
			}
			listed += 1;
		} else {
			await act({ type: "priority", pid: r.pid, priority: 3 });
		}
		if (!(await act({ type: "offer", pid: r.pid, nil: r.ask }))) {
			nilLeft -= r.ask;
			spots -= 1;
			await act({ type: "visit", pid: r.pid });
		}
	}
};

test.skipIf(!OUT)(
	"coach skill probe",
	{ timeout: 24 * 3600 * 1000 },
	async () => {
		const fs = await importNode("node:fs");
		await createLeague(9700 + SEED, true);
		const { league } = await import("../../worker/core/index.ts");
		if (env.SKILL_ATTRS) {
			await league.setGameAttributes(JSON.parse(env.SKILL_ATTRS));
		}
		const all = (await idb.cache.schools.getAll()).sort(
			(a, b) => b.prestige - a.prestige,
		);
		const coaches = new Map<number, Plan>();
		for (const level of LEVELS) {
			const near = [...all]
				.filter((s) => !coaches.has(s.sid))
				.sort(
					(a, b) => Math.abs(a.prestige - level) - Math.abs(b.prestige - level),
				);
			for (let i = 0; i < 2 * EACH; i++) {
				coaches.set(near[i]!.sid, i % 2 === 0 ? "sharp" : "casual");
			}
		}
		await league.setGameAttributes({ collegeUserSids: [...coaches.keys()] });
		const workAll = async () => {
			for (const [sid, plan] of coaches) {
				await workBoard(sid, plan);
			}
		};
		let week = 0;
		const classes = new Map<number, number[]>();
		await runSeasons({
			seasons: SEASONS,
			college: true,
			heapMB: () => 0,
			sizes: async () => ({}),
			beforeWeek: async () => {
				week += 1;
				if (week % 2 === 1) {
					await workAll();
				}
			},
			atDraftLottery: async () => {
				for (const [sid, plan] of coaches) {
					g.setWithoutSavingToDB("userSid", sid);
					await collegeStayAction({ type: "payAll" });
					if (plan === "sharp") {
						// More to the best who said no.
						const no = (await collegeLevelPlayers())
							.filter((p) => p.school?.sid === sid && p.stay?.answer === "no")
							.sort((a, b) => b.value - a.value)
							.slice(0, 3);
						for (const p of no) {
							await collegeStayAction({
								type: "pay",
								pid: p.pid,
								nil: Math.round(p.stay!.ask * 1.4),
							});
						}
					}
				}
			},
			afterPhase: async (ph) => {
				if (
					ph === PHASE.DRAFT_LOTTERY ||
					ph === PHASE.DRAFT ||
					ph === PHASE.AFTER_DRAFT ||
					ph === PHASE.RESIGN_PLAYERS
				) {
					await workAll();
				}
			},
			atPreseason: async () => {
				week = 0;
			},
			write: async (snap: any) => {
				const season = snap.season as number;
				classes.clear();
				const tops = new Map<number, number[]>();
				for (const p of await collegeLevelPlayers()) {
					const s = p.school;
					if (p.recruit?.committed !== undefined && !p.recruit.transfer) {
						const list = classes.get(p.recruit.committed) ?? [];
						list.push(p.recruit.stars);
						classes.set(p.recruit.committed, list);
					} else if (
						s &&
						!p.recruit &&
						s.exit === undefined &&
						s.year0 <= season
					) {
						const list = tops.get(s.sid) ?? [];
						list.push(last(p.ratings).ovr);
						tops.set(s.sid, list);
					} else if (s && !p.recruit && s.year0 === season + 1) {
						const list = classes.get(s.sid) ?? [];
						list.push(s.stars ?? 0);
						classes.set(s.sid, list);
					}
				}
				const schools = [];
				for (const s of await idb.cache.schools.getAll()) {
					const ss = await schoolSeasonNow(s.sid, season);
					if (!ss) {
						continue;
					}
					schools.push({
						sid: s.sid,
						plan: coaches.get(s.sid),
						p0: Math.round(
							all.find((x) => x.sid === s.sid)!.prestigeHistory ?? s.prestige,
						),
						p: Math.round(10 * ss.prestige) / 10,
						won: ss.won,
						lost: ss.lost,
						post: Math.round(10 * postseasonScore(ss)) / 10,
						r: ss.playoffRoundsWon,
						stars: (classes.get(s.sid) ?? []).sort((a, b) => b - a),
						top8:
							Math.round(
								(10 *
									(tops.get(s.sid) ?? [])
										.sort((a, b) => b - a)
										.slice(0, 8)
										.reduce((a, b) => a + b, 0)) /
									8,
							) / 10,
					});
				}
				fs.appendFileSync(
					OUT,
					JSON.stringify({
						season,
						secs: snap.secs,
						schools,
						college: {
							tierWinPct: snap.college?.tierWinPct,
							tierTop8: snap.college?.tierTop8,
							prestigeByTier: snap.college?.prestigeByTier,
							stars: snap.college?.fourFiveStarFreshmenByTier,
							champ: snap.college?.postseason?.champ,
						},
					}) + "\n",
				);
			},
		});
	},
);
