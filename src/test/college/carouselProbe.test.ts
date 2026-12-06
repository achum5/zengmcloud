import { afterAll, beforeAll, test } from "vitest";
import { makeSeededRandom } from "../../common/random.ts";
import { idb } from "../../worker/db/index.ts";
import { g } from "../../worker/util/index.ts";
import { createLeague, runSeasons } from "./proCollegeRun.ts";
import { schoolTid } from "../../common/college.ts";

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
		}
		await runSeasons({
			seasons: SEASONS,
			college: true,
			heapMB: () => 0,
			sizes: async () => ({}),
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
				// The coach takes a job when offered one (the best known), or
				// picks one when fired.
				let moved: number | undefined;
				if (
					env.CAROUSEL_COACH !== undefined &&
					carousel &&
					carousel.season === season &&
					carousel.offers.length > 0
				) {
					const { collegeBoardAction } =
						await import("../../worker/core/collegeLevel/actions.ts");
					let best = carousel.offers[0]!;
					for (const sid of carousel.offers) {
						if (
							(await idb.cache.schools.get(sid))!.prestige >
							(await idb.cache.schools.get(best))!.prestige
						) {
							best = sid;
						}
					}
					const result = await collegeBoardAction({ type: "coach", sid: best });
					moved = result.error ? undefined : best;
				}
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
