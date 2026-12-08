import { afterAll, beforeAll, test } from "vitest";
import { makeSeededRandom } from "../../common/random.ts";
import { PLAYER } from "../../common/constants.ts";
import { idb } from "../../worker/db/index.ts";
import { g } from "../../worker/util/index.ts";
import { createLeague, runSeasons } from "./proCollegeRun.ts";
import { collegeLevelPlayers } from "../../worker/core/collegeLevel/players.ts";
import { tierOf } from "../../worker/util/realisticFaces.ts";

// College faces by age (Realistic Faces + Face Aging): a seeded pro league
// with its college level, played FACES_SEASONS seasons. At creation, each
// preseason and each draft lottery, every college player, high school
// senior, prospect and pro as one JSON line to FACES_OUT (his age, class
// year, facial hair and face). Skipped unless FACES_OUT is set. About 3.5
// minutes for two seasons.

const env = (globalThis as any).process?.env ?? {};
const OUT = env.FACES_OUT as string | undefined;
const SEASONS = Number(env.FACES_SEASONS ?? 2);
const SEED = Number(env.FACES_SEED ?? 1);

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
	"college faces probe",
	{ timeout: 4 * 3600 * 1000 },
	async () => {
		const fs = await importNode("node:fs");
		const lines: string[] = [];
		const dump = async (when: string) => {
			const season = g.get("season");
			const college = await collegeLevelPlayers();
			const prospects = await idb.cache.players.indexGetAll(
				"playersByTid",
				PLAYER.UNDRAFTED,
			);
			const pros = await idb.cache.players.indexGetAll("playersByTid", [
				0,
				Infinity,
			]);
			const rows = [
				...college.map((p) => ({
					p,
					kind:
						p.recruit && !p.school
							? "hs"
							: p.school && p.school.year0 > season
								? "hs"
								: "college",
				})),
				...prospects.map((p) => ({
					p,
					kind: p.school ? "committed" : "prospect",
				})),
				...pros.map((p) => ({ p, kind: "pro" })),
			];
			for (const { p, kind } of rows) {
				lines.push(
					JSON.stringify({
						when,
						season,
						pid: p.pid,
						kind,
						age: season - p.born.year,
						year: p.school ? season - p.school.year0 + 1 : undefined,
						real: !!p.real,
						hair: p.face?.facialHair?.id,
						tier: tierOf(p.face?.facialHair?.id ?? "none") ?? "none",
						face:
							kind === "pro" && season - p.born.year > 24 ? undefined : p.face,
					}),
				);
			}
			console.log(when, season, rows.length);
		};
		await createLeague(1, true, {
			realisticFaces: true,
			faceAging: true,
			faceAgingPlayers: "all",
		});
		await dump("created");
		await runSeasons({
			seasons: SEASONS,
			college: true,
			write: () => {},
			heapMB: () => undefined,
			sizes: async () => ({}),
			atPreseason: async () => {
				await dump("preseason");
			},
			atDraftLottery: async () => {
				await dump("lottery");
			},
		});
		await dump("end");
		fs.writeFileSync(OUT, lines.join("\n"));
	},
);
