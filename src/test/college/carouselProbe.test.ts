import { afterAll, beforeAll, test } from "vitest";
import { makeSeededRandom } from "../../common/random.ts";
import { idb } from "../../worker/db/index.ts";
import { g } from "../../worker/util/index.ts";
import { createLeague, runSeasons } from "./proCollegeRun.ts";
import { schoolTid } from "../../common/college.ts";
import { PHASE } from "../../common/constants.ts";

// Coaching carousel probe: every school's athletic director grades and every
// pro team's season, one JSON line a season to CAROUSEL_OUT, to set the
// coach's mood scales beside BBGM's owner mood. CAROUSEL_COACH=sid coaches
// that school from the start (letters, firing, offers played out).
// Skipped unless CAROUSEL_OUT is set.

const env = (globalThis as any).process?.env ?? {};
const OUT = env.CAROUSEL_OUT as string | undefined;
const SEASONS = Number(env.CAROUSEL_SEASONS ?? 2);
const SEED = Number(env.CAROUSEL_SEED ?? 1);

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
	"coaching carousel probe",
	{ timeout: 24 * 3600 * 1000 },
	async () => {
		const fs = await importNode("node:fs");
		await createLeague(9900 + SEED, true);
		const { league } = await import("../../worker/core/index.ts");
		if (env.CAROUSEL_ATTRS) {
			await league.setGameAttributes(JSON.parse(env.CAROUSEL_ATTRS));
		}
		if (env.CAROUSEL_COACH !== undefined) {
			const { collegeBoardAction } =
				await import("../../worker/core/collegeLevel/actions.ts");
			await collegeBoardAction({
				type: "coach",
				sid: Number(env.CAROUSEL_COACH),
			});
			await collegeBoardAction({ type: "auto", auto: true });
		}
		// The coach applies for the best jobs with a real chance, then takes the
		// biggest school that wants him if it's a step up (or he's been fired).
		let moved: number | undefined;
		let applied: { sid: number; interest: number }[] | undefined;
		const prestigeOf = async (sid: number) =>
			(await idb.cache.schools.get(sid))!.prestige;
		await runSeasons({
			seasons: SEASONS,
			college: true,
			heapMB: () => 0,
			sizes: async () => ({}),
			afterPhase: async () => {
				const phase = g.get("phase");
				if (env.CAROUSEL_COACH === undefined) {
					return;
				}
				const { collegeBoardAction } =
					await import("../../worker/core/collegeLevel/actions.ts");
				const { applyForJob, MAX_APPLICATIONS } =
					await import("../../worker/core/collegeLevel/carousel.ts");
				const { collegeStayAction } =
					await import("../../worker/core/collegeLevel/stay.ts");
				const carousel = g.get("collegeCarousel");
				const mine = g.get("userSid")!;
				if (
					phase === PHASE.PLAYOFFS &&
					carousel?.openings &&
					!carousel.applied
				) {
					moved = undefined;
					applied = [];
					const own = await prestigeOf(mine);
					for (const row of [...(carousel?.openings ?? [])].sort(
						(a, b) => b.interest - a.interest,
					)) {
						if (
							applied.length < MAX_APPLICATIONS &&
							(await prestigeOf(row.sid)) > own + 5
						) {
							await applyForJob(row.sid);
							applied.push(row);
						}
					}
				} else if (phase === PHASE.DRAFT_LOTTERY) {
					let best: number | undefined;
					for (const sid of carousel?.offers ?? []) {
						if (
							best === undefined ||
							(await prestigeOf(sid)) > (await prestigeOf(best))
						) {
							best = sid;
						}
					}
					if (
						best !== undefined &&
						(carousel!.fired ||
							(await prestigeOf(best)) > (await prestigeOf(mine)))
					) {
						const result = await collegeBoardAction({
							type: "coach",
							sid: best,
						});
						moved = result.error ? undefined : best;
						await collegeBoardAction({ type: "auto", auto: true });
					}
					await collegeStayAction({ type: "payAll" });
				}
			},
			write: async (snap: any) => {
				const season = snap.season as number;
				const schools = [];
				for (const s of await idb.cache.schools.getAll()) {
					const grade = s.adGrades?.find((row) => row.season === season);
					const ts = await idb.cache.teamSeasons.indexGet(
						"teamSeasonsByTidSeason",
						[schoolTid(s.sid), season],
					);
					if (!grade || !ts) {
						continue;
					}
					schools.push({
						sid: s.sid,
						p: Math.round((ts as any).prestige ?? s.prestige),
						won: ts.won,
						lost: ts.lost,
						r: ts.playoffRoundsWon,
						w: grade.wins,
						ps: grade.postseason,
						m: grade.money,
						mood: ts.ownerMood,
					});
				}
				const pros = [];
				for (const ts of await idb.cache.teamSeasons.getAll()) {
					if (ts.season !== season || ts.tid >= 100000) {
						continue;
					}
					const rev = Object.values(ts.revenues).reduce((a, b) => a + b, 0);
					const exp = Object.values(ts.expenses).reduce((a, b) => a + b, 0);
					pros.push({
						tid: ts.tid,
						won: ts.won,
						lost: ts.lost,
						r: ts.playoffRoundsWon,
						profit: Math.round((rev - exp) / 100) / 10,
					});
				}
				const carousel = g.get("collegeCarousel");
				const messages = (await idb.cache.messages.getAll()).filter(
					(m) => m.year === season,
				);
				const coachSid = g.get("userSid");
				const coached =
					coachSid === undefined
						? undefined
						: schools.find((x) => x.sid === carousel?.sid);
				fs.appendFileSync(
					OUT,
					JSON.stringify({
						season,
						userSid: g.get("userSid"),
						carousel,
						applied,
						coached,
						moved,
						movedPrestige:
							moved === undefined
								? undefined
								: (await idb.cache.schools.get(moved))!.prestige,
						letters: messages.map((m) => ({
							from: m.from,
							tid: m.tid,
							text: m.text,
						})),
						secs: snap.secs,
						schools,
						pros,
					}) + "\n",
				);
			},
		});
	},
);
