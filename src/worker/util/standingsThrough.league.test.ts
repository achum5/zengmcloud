import { afterAll, assert, beforeAll, test } from "vitest";
import { PHASE } from "../../common/constants.ts";
import { makeSeededRandom } from "../../common/random.ts";
import { createArenaLeague } from "../../test/arena/runLeague.ts";
import { diff, norm, readPages } from "../../test/livePages.ts";
import { game, phase } from "../core/index.ts";
import setGameAttributes from "../core/league/setGameAttributes.ts";
import { idb } from "../db/index.ts";
import type standings from "../views/standings.ts";
import { g } from "./index.ts";
import { standingsThrough } from "./standingsThrough.ts";

// THE STANDINGS PAGE'S SLIDER: a real season is played a day at a time, the
// page read after each, and at the end every one of those nights asked for
// must be what the page said that night - records, order, tiebreakers, clinch
// marks, all of it.

type Page = Exclude<Awaited<ReturnType<(typeof standings)["load"]>>, void>;

const importNode = (name: string) => import(/* @vite-ignore */ name);
const realRandom = Math.random;
const conditions = {} as any;

const readStandings = async (season: number, type = "conf") =>
	(
		await readPages({
			standings: {
				id: "standings",
				params: { season: String(season), type },
			},
		})
	).standings as Page;

const tables = (page: Pick<Page, "rankingGroups" | "showTiebreakers">) =>
	norm({
		rankingGroups: page.rankingGroups,
		showTiebreakers: page.showTiebreakers,
	});

beforeAll(async () => {
	await importNode("fake-indexeddb/auto");
	Math.random = makeSeededRandom(31);
	(idb as any).league = undefined;
	await createArenaLeague(9421);
	await setGameAttributes({ numGames: 24, aiTradesFactor: 0 });
	await phase.newPhase(PHASE.REGULAR_SEASON, conditions);
}, 600_000);

afterAll(() => {
	Math.random = realRandom;
});

test("every night reads as the page did that night", async () => {
	const season = g.get("season");
	const pages: Page[] = [];
	while (g.get("phase") < PHASE.PLAYOFFS) {
		await game.play(1, conditions);
		const page = await readStandings(season);
		// (A day without games, like the All-Star break's, is no night of its
		// own.)
		if ((page.nights?.length ?? 0) > pages.length) {
			pages.push(page);
		}
	}
	const now = await readStandings(season);
	assert.isAbove(pages.length, 20);
	assert.lengthOf(now.nights!, pages.length);
	assert.isTrue(
		pages.some((page) =>
			page.rankingGroups.league[0]!.some(
				(t) => t.seasonAttrs.clinchedPlayoffs !== undefined,
			),
		),
	);

	const wrong = async ({ nights }: Page) => {
		const out: string[] = [];
		// (The last night's marks are the playoffs', once they're drawn up.)
		for (const [i, page] of pages.slice(0, -1).entries()) {
			const asOf = await standingsThrough({
				season,
				through: nights![i]!.through,
				college: false,
			});
			diff(tables(page), tables(asOf), `night ${i}`, out);
		}
		return out.slice(0, 40);
	};
	assert.deepEqual(await wrong(now), []);

	// And a year on, the season read back from the disk.
	await phase.newPhase(PHASE.DRAFT_LOTTERY, conditions);
	await phase.newPhase(PHASE.PRESEASON, conditions);
	await phase.newPhase(PHASE.REGULAR_SEASON, conditions);
	assert.strictEqual(g.get("season"), season + 1);
	assert.isUndefined((await readStandings(season + 1)).nights?.[0]);
	const later = await readStandings(season);
	assert.deepEqual(later.nights, now.nights);
	assert.deepEqual(await wrong(later), []);
}, 1_200_000);

test("no nights once some of a season's games are gone", async () => {
	const season = g.get("season");
	await game.play(1, conditions);
	const [first] = await idb.cache.games.getAll();
	await idb.cache.games.delete(first!.gid);
	assert.isUndefined((await readStandings(season)).nights);
	await idb.cache.games.add(first!);
	assert.isDefined((await readStandings(season)).nights);
});
