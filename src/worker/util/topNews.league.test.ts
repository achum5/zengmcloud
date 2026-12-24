import { afterAll, assert, beforeAll, test } from "vitest";
import { PHASE } from "../../common/constants.ts";
import { makeSeededRandom } from "../../common/random.ts";
import { createArenaLeague } from "../../test/arena/runLeague.ts";
import { draft, freeAgents, game, phase } from "../core/index.ts";
import { idb } from "../db/index.ts";
import { latestHeadlines } from "../views/news.ts";
import { g } from "./index.ts";
import { topNews } from "./topNews.ts";

// A LEAGUE'S HEADLINES DAY BY DAY, as its Daily Schedule and Dashboard would
// have had them.
//
// A few weeks are checked here. To read whole seasons:
//
//   NEWS_LOG=/tmp/news.txt NEWS_SEASONS=2 npx vitest --run \
//     --project basketball src/worker/util/topNews.league.test.ts
const nodeEnv: Record<string, string | undefined> =
	(globalThis as any).process?.env ?? {};
const LOG = nodeEnv.NEWS_LOG;
const SEASONS = Number(nodeEnv.NEWS_SEASONS ?? 1);
const SEED = Number(nodeEnv.NEWS_SEED ?? 12);
const DAYS = LOG ? 400 : 25;
const MOST = 9;

const importNode = (name: string) => import(/* @vite-ignore */ name);
const realRandom = Math.random;
const conditions = {} as any;

type Told = {
	when: string;
	played: number;
	news: Awaited<ReturnType<typeof topNews>>;
};
const told: Told[] = [];
const dashboards: string[] = [];

const dashboard = async (when: string) => {
	const list = await latestHeadlines({
		college: false,
		userTid: g.get("userTid"),
	});
	dashboards.push(
		`\n[Dashboard, ${when}]\n${list.map((x) => `  ${x.headline} | ${x.detail ?? ""}`).join("\n")}`,
	);
};

beforeAll(async () => {
	await importNode("fake-indexeddb/auto");
	Math.random = makeSeededRandom(SEED);
	(idb as any).league = undefined;
	await createArenaLeague(9430 + SEED);
	const log: string[] = [];
	for (let n = 0; n < SEASONS; n++) {
		// (Whole seasons: only the last one's days are read.)
		const read = n === SEASONS - 1;
		await phase.newPhase(PHASE.REGULAR_SEASON, conditions);
		const season = g.get("season");
		let last: number | undefined;
		for (let i = 0; i < DAYS && g.get("phase") <= PHASE.PLAYOFFS; i++) {
			const schedule = await idb.cache.schedule.getAll();
			const next = schedule[0];
			if (next && read && next.day !== last) {
				last = next.day;
				const now = {
					day: next.day,
					...(next.date === undefined ? {} : { date: next.date }),
				};
				const t0 = performance.now();
				const news = await topNews({
					college: false,
					most: MOST,
					now,
					season,
					upToDate: true,
				});
				const ms = performance.now() - t0;
				const when = `${next.date ?? ""} day ${next.day}`;
				told.push({ when, played: i, news });
				log.push(
					`\n${when}  ${ms.toFixed(0)} ms`,
					...news.map(
						(x) =>
							`${x.weight.toFixed(0).padStart(4)} ${x.kind.padEnd(9)} ${x.headline} | ${x.detail ?? ""} | ${x.date ?? ""}`,
					),
				);
				if (LOG && i % 20 === 0) {
					await dashboard(when);
					log.push(dashboards.at(-1)!);
				}
			}
			await game.play(read ? 1 : 30, conditions);
		}
		if (LOG) {
			while (g.get("phase") !== PHASE.PRESEASON) {
				await dashboard(`phase ${g.get("phase")}`);
				log.push(dashboards.at(-1)!);
				if (g.get("phase") === PHASE.DRAFT) {
					await draft.runPicks({ type: "untilEnd" }, conditions);
				}
				if (g.get("phase") === PHASE.FREE_AGENCY) {
					// (Goes on to the preseason by itself.)
					await freeAgents.play(30, conditions);
				} else {
					await phase.newPhase((g.get("phase") + 1) as any, conditions);
				}
			}
			await dashboard("preseason");
			log.push(dashboards.at(-1)!);
		}
	}
	if (LOG) {
		const { writeFileSync } = await importNode("node:fs");
		writeFileSync(LOG, log.join("\n"));
	}
}, 1_800_000);

afterAll(() => {
	Math.random = realRandom;
});

test("every one reads as written", () => {
	const all = told.flatMap((x) => x.news);
	assert.isAbove(all.length, 20);
	for (const { headline, detail } of all) {
		for (const text of [headline, detail ?? ""]) {
			assert.notMatch(text, /undefined|NaN|Infinity|\[object| {2}/);
		}
		assert.isAtMost(headline.length, 90, headline);
	}
});

test("no race, and no first place, off a handful of games", () => {
	for (const { played, news } of told) {
		if (played <= 7) {
			assert.deepStrictEqual(
				news.filter((x) => x.kind === "race" || x.topic === "first"),
				[],
			);
		}
	}
});

test("nothing told twice on a night", () => {
	for (const { news } of told) {
		const twice = (said: (number | string)[]) =>
			said.filter((x, i) => said.indexOf(x) !== i);
		assert.deepStrictEqual(twice(news.map((x) => x.key)), []);
		assert.deepStrictEqual(twice(news.map((x) => x.headline)), []);
		assert.deepStrictEqual(twice(news.flatMap((x) => x.man?.pid ?? [])), []);
	}
});
