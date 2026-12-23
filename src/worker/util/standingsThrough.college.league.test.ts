import { afterAll, assert, beforeAll, test } from "vitest";
import { PHASE } from "../../common/constants.ts";
import { makeSeededRandom } from "../../common/random.ts";
import { createLeague } from "../../test/college/proCollegeRun.ts";
import { diff, norm, readPages } from "../../test/livePages.ts";
import { game, phase } from "../core/index.ts";
import setGameAttributes from "../core/league/setGameAttributes.ts";
import { idb } from "../db/index.ts";
import type standings from "../views/standings.ts";
import { g } from "./index.ts";
import { standingsThrough } from "./standingsThrough.ts";

// THE COLLEGE SIDE OF standingsThrough.league.test.ts: each of the season's
// first nights, asked for at the end, reads as each conference's page did
// that night.

type Page = Exclude<Awaited<ReturnType<(typeof standings)["load"]>>, void>;

const importNode = (name: string) => import(/* @vite-ignore */ name);
const realRandom = Math.random;
const conditions = {} as any;

// (STANDINGS_DAYS: more of the season, through the conference tournaments
// from about 150.)
const DAYS = Number((globalThis as any).process?.env?.STANDINGS_DAYS ?? 30);

const readStandings = async () =>
	(
		await readPages({
			standings: {
				id: "standings",
				params: { season: String(g.get("season")), type: "college" },
			},
		})
	).standings as Page;

// (All but the games left: an event's next round is drawn up from its first,
// so the page that night didn't have it to come yet.)
const rowsOf = (rows: object[] | undefined) =>
	norm(rows?.map((row) => ({ ...row, sos: undefined })));

beforeAll(async () => {
	await importNode("fake-indexeddb/auto");
	Math.random = makeSeededRandom(37);
	(idb as any).league = undefined;
	await createLeague(9422, true);
	await phase.newPhase(PHASE.REGULAR_SEASON, conditions);
	await setGameAttributes({ aiTradesFactor: 0 });
}, 1_200_000);

afterAll(() => {
	Math.random = realRandom;
});

test("every night reads as each conference's page did that night", async () => {
	const pages: Page[] = [];
	for (let i = 0; i < DAYS && g.get("phase") < PHASE.PLAYOFFS; i++) {
		await game.play(1, conditions);
		const page = await readStandings();
		const night = page.nights!.at(-1);
		if (night && night.through !== pages.at(-1)?.nights!.at(-1)!.through) {
			pages.push(page);
		}
	}
	const now = await readStandings();
	assert.isAbove(pages.length, 5);

	const wrong: string[] = [];
	for (const [i, page] of pages.entries()) {
		// (A few conferences a night, all of them in turn.)
		for (const k of [0, 11, 22]) {
			const j = (i + k) % page.confs.length;
			const asOf = await standingsThrough({
				season: now.season,
				through: page.nights!.at(-1)!.through,
				college: true,
				cid: page.confs[j]!.cid,
			});
			diff(
				rowsOf(page.rankingGroups.conf[j]),
				rowsOf(asOf.rankingGroups.conf[j]),
				`night ${i} ${page.confs[j]!.abbrev}`,
				wrong,
			);
		}
	}
	assert.deepEqual(wrong.slice(0, 40), []);
}, 3_600_000);
