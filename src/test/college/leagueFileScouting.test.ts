import { test } from "vitest";
import { makeSeededRandom } from "../../common/random.ts";
import { isCollegeGid, isSchoolTid } from "../../common/college.ts";
import { league } from "../../worker/core/index.ts";
import { idb } from "../../worker/db/index.ts";
import { g, helpers } from "../../worker/util/index.ts";
import { conditions } from "./proCollegeRun.ts";
import draftScouting from "../../worker/views/draftScouting.ts";

// Temporary: Draft Scouting of a league file (LF_FILE), as JSON to LF_OUT.
const env = (globalThis as any).process?.env ?? {};
const FILE = env.LF_FILE as string | undefined;
const importNode = (name: string) => import(/* @vite-ignore */ name);

test.skipIf(!FILE)(
	"league file draft scouting",
	{ timeout: 3600_000 },
	async () => {
		await importNode("fake-indexeddb/auto");
		Math.random = makeSeededRandom(1);
		(idb as any).league = undefined;
		const fs = await importNode("node:fs");
		const zlib = await importNode("node:zlib");
		const data = JSON.parse(zlib.gunzipSync(fs.readFileSync(FILE)).toString());
		const ga: Record<string, unknown> = {};
		if (Array.isArray(data.gameAttributes)) {
			for (const { key, value } of data.gameAttributes) ga[key] = value;
		} else {
			Object.assign(ga, data.gameAttributes);
		}
		let maxGid = -1;
		for (const game of data.games ?? []) {
			if (!isCollegeGid(game.gid)) maxGid = Math.max(maxGid, game.gid);
		}
		const proTeams = data.teams.filter((t: any) => !isSchoolTid(t.tid));
		idb.cache.stopAutoFlush();
		const userTid = (ga.userTid as any)?.at?.(-1)?.value ?? ga.userTid ?? 0;
		await league.createStream(data, {
			conditions,
			confs: ga.confs,
			divs: ga.divs,
			fromFile: {
				gameAttributes: ga,
				hasRookieContracts: true,
				maxGid,
				startingSeason: data.startingSeason,
				teams: proTeams,
				version: data.version,
			},
			getLeagueOptions: undefined,
			keptKeys: new Set(Object.keys(data)),
			lid: 9951,
			name: "LF",
			setLeagueCreationStatus: () => {},
			settings: helpers.deepCopy(ga),
			shuffleRosters: false,
			startingSeasonFromInput: undefined,
			teamsFromInput: proTeams,
			tid: userTid,
		} as any);
		await league.loadGameAttributes();
		// (Importing tops classes up with made-up prospects, addDraftProspects:
		// not in the league as it is.)
		const inFile = new Set(data.players.map((p: any) => p.pid));
		let removed = 0;
		for (const p of await idb.cache.players.getAll()) {
			if (!inFile.has(p.pid)) {
				await idb.cache.players.delete(p.pid);
				removed += 1;
			}
		}
		(globalThis as any).removedCount = removed;
		const out = await draftScouting.load({
			inputs: { focusSeason: undefined },
			prevInputs: undefined,
			updateEvents: new Set(["firstRun"]),
		} as any);
		const detail: Record<number, unknown> = {};
		for (const s of (out as any).seasons) {
			for (const row of s.players.slice(0, 40)) {
				const p = await idb.cache.players.get(row.pid);
				if (p) {
					detail[row.pid] = {
						name: `${p.firstName} ${p.lastName}`,
						tid: p.tid,
						real: !!p.real,
						dy: p.draft.year,
						year0: p.school?.year0,
						recruit: p.recruit
							? {
									season: p.recruit.season,
									transfer: !!p.recruit.transfer,
									stars: p.recruit.stars,
								}
							: undefined,
						rowSeason: p.ratings.at(-1)!.season,
					};
				}
			}
		}
		fs.writeFileSync(
			env.LF_OUT,
			JSON.stringify({
				season: g.get("season"),
				phase: g.get("phase"),
				removed: (globalThis as any).removedCount,
				out,
				detail,
			}),
		);
	},
);
