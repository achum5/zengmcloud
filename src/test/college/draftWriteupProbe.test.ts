import { afterAll, beforeAll, test } from "vitest";
import { makeSeededRandom } from "../../common/random.ts";
import { idb } from "../../worker/db/index.ts";
import { g } from "../../worker/util/index.ts";
import { createLeague, runSeasons } from "./proCollegeRun.ts";
import { getPlayerRecapData } from "../../worker/util/getPlayerRecapData.ts";
import { buildPlayerRecapPrompt } from "../../ui/util/playerRecap.ts";

// The AI Draft Class Writeups' prompt in a played pro league with its college
// level (Alex, 2026-12-08: the draft write-up has all of a prospect's college
// info): DRAFT_WRITEUP_SEASONS seasons, then each finished draft's first
// batch of prompts, and a season-recap batch, to DRAFT_WRITEUP_OUT (a folder).
// Skipped unless DRAFT_WRITEUP_OUT is set.

const env = (globalThis as any).process?.env ?? {};
const OUT = env.DRAFT_WRITEUP_OUT as string | undefined;
const SEASONS = Number(env.DRAFT_WRITEUP_SEASONS ?? 3);

const importNode = (name: string) => import(/* @vite-ignore */ name);
const realRandom = Math.random;

beforeAll(async () => {
	await importNode("fake-indexeddb/auto");
	Math.random = makeSeededRandom(Number(env.DRAFT_WRITEUP_SEED ?? 1));
	(idb as any).league = undefined;
});
afterAll(() => {
	Math.random = realRandom;
});

test.skipIf(!OUT)(
	"draft write-up prompt with college",
	{ timeout: 24 * 3600 * 1000 },
	async () => {
		const fs = await importNode("node:fs");
		await createLeague(8900, true);
		await runSeasons({
			seasons: SEASONS,
			college: true,
			write: () => {},
			heapMB: () => undefined,
			sizes: async () => ({}),
		});
		for (
			let season = g.get("startingSeason");
			season < g.get("season");
			season += 1
		) {
			const draft = await getPlayerRecapData({ season, filter: "draftPicks" });
			if (draft) {
				fs.writeFileSync(
					`${OUT}/draft-${season}.txt`,
					buildPlayerRecapPrompt(draft),
				);
			}
		}
		const recap = await getPlayerRecapData({
			season: g.get("season") - 1,
			filter: "players",
		});
		if (recap) {
			fs.writeFileSync(
				`${OUT}/players-${g.get("season") - 1}.txt`,
				buildPlayerRecapPrompt(recap),
			);
		}
	},
);
