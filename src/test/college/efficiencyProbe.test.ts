import { afterAll, beforeAll, test } from "vitest";
import { makeSeededRandom } from "../../common/random.ts";
import { idb } from "../../worker/db/index.ts";
import { g } from "../../worker/util/index.ts";
import { team } from "../../worker/core/index.ts";
import { createLeague, runSeasons } from "./proCollegeRun.ts";
import { collegeLevelPlayers } from "../../worker/core/collegeLevel/players.ts";

// Efficiency ratings probe: plays a pro + college league for
// EFF_PROBE_SEASONS seasons and writes each college season's games (team
// box score lines), the schools and their rosters' team ovr at the start of
// the season to EFF_PROBE_OUT/season-<season>.json, to fit the efficiency
// ratings' numbers (collegeLevel/efficiency.ts) to the sim's games.
// Skipped unless EFF_PROBE_OUT is set.

const env = (globalThis as any).process?.env ?? {};
const OUT = env.EFF_PROBE_OUT as string | undefined;
const SEASONS = Number(env.EFF_PROBE_SEASONS ?? 3);
const SEED = Number(env.EFF_PROBE_SEED ?? 1);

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

const rosterOvrs = async () => {
	const rosters = new Map<number, any[]>();
	for (const p of await collegeLevelPlayers()) {
		if (!p.school || p.school.exit !== undefined) {
			continue;
		}
		const r = p.ratings.at(-1)!;
		const list = rosters.get(p.school.sid) ?? [];
		list.push({ ratings: { ovr: r.ovr, ovrs: r.ovrs, pos: r.pos } });
		rosters.set(p.school.sid, list);
	}
	const out: Record<number, number> = {};
	for (const [sid, players] of rosters) {
		out[sid] = team.ovr(players, { rating: undefined }) as number;
	}
	return out;
};

test.skipIf(!OUT)(
	"efficiency ratings probe",
	{ timeout: 24 * 3600 * 1000 },
	async () => {
		const fs = await importNode("node:fs");
		fs.mkdirSync(OUT, { recursive: true });
		await createLeague(9900 + SEED, true);
		let ovrs: Record<number, number> = {};
		await runSeasons({
			seasons: SEASONS,
			college: true,
			write: async () => {
				const season = g.get("season");
				const games = await idb.merged.games.getAll(
					{ collegeSeason: season },
					{
						map: (game: any) => ({
							gid: game.gid,
							day: game.day,
							kind: game.kind,
							neutral: game.neutralSite ? 1 : 0,
							teams: game.teams.map((t: any) => ({
								tid: t.tid,
								pts: t.pts,
								fga: t.fga,
								fg: t.fg,
								tpa: t.tpa,
								tp: t.tp,
								fta: t.fta,
								ft: t.ft,
								orb: t.orb,
								drb: t.drb,
								tov: t.tov,
								min: t.min,
							})),
						}),
					},
				);
				const schools = (await idb.cache.schools.getAll()).map((s) => ({
					sid: s.sid,
					cid: s.cid,
					prestige: s.prestige,
				}));
				fs.writeFileSync(
					`${OUT}/season-${season}.json`,
					JSON.stringify({
						season,
						games,
						schools,
						ovrs,
						confs: g.get("collegeConfs"),
					}),
				);
				console.log(`season ${season}: ${games.length} games`);
			},
			heapMB: () => undefined,
			sizes: async () => ({}),
			atPreseason: async () => {
				ovrs = await rosterOvrs();
			},
		});
	},
);
