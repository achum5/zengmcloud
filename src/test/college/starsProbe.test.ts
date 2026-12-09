import { test } from "vitest";
import { makeSeededRandom } from "../../common/random.ts";
import { isCollegeGid, isSchoolTid } from "../../common/college.ts";
import { league } from "../../worker/core/index.ts";
import { idb } from "../../worker/db/index.ts";
import { g, helpers } from "../../worker/util/index.ts";
import { conditions } from "./proCollegeRun.ts";
import draftScouting from "../../worker/views/draftScouting.ts";
import { giveArrivalStars } from "../../worker/core/collegeLevel/setup.ts";

// Probe: high school stars by class in a league file (STARS_FILE, .json or
// .json.gz) before and after giveArrivalStars, to STARS_OUT; or in a new
// college league (STARS_NEW_OUT, STARS_SEED). Each with Draft Scouting's
// coming class. Skipped without them.
const env = (globalThis as any).process?.env ?? {};
const FILE = env.STARS_FILE as string | undefined;
const importNode = (name: string) => import(/* @vite-ignore */ name);

const tally = async () => {
	const byYear0: Record<string, Record<string, number>> = {};
	for (const p of await idb.cache.players.getAllWithSchools()) {
		if (!p.school) {
			continue;
		}
		const k = `${p.school.year0}${p.school.recruited ? "r" : ""}${p.real ? " real" : ""}`;
		byYear0[k] ??= {};
		byYear0[k][p.school.stars ?? "none"] =
			(byYear0[k][p.school.stars ?? "none"] ?? 0) + 1;
	}
	return byYear0;
};

const scouting = async () => {
	const out: any = await draftScouting.load({
		inputs: { focusSeason: undefined },
		prevInputs: undefined,
		updateEvents: new Set(["firstRun"]),
	} as any);
	const stars: Record<string, number> = {};
	const top: any[] = [];
	for (const [i, row] of out.players.entries()) {
		const p = await idb.cache.players.get(row.pid);
		const s = p?.school?.stars ?? "none";
		stars[s] = (stars[s] ?? 0) + 1;
		if (i < 30) {
			top.push(
				`${row.rank}. ${p?.firstName} ${p?.lastName} ${p?.real ? "R" : "M"} y0=${p?.school?.year0} ${s}*`,
			);
		}
	}
	return { season: out.season, n: out.players.length, stars, top };
};

test.skipIf(!FILE)(
	"stars in a league file",
	{ timeout: 3600_000 },
	async () => {
		await importNode("fake-indexeddb/auto");
		Math.random = makeSeededRandom(1);
		(idb as any).league = undefined;
		const fs = await importNode("node:fs");
		const zlib = await importNode("node:zlib");
		const raw = fs.readFileSync(FILE);
		const data = JSON.parse(
			(FILE!.endsWith(".gz") ? zlib.gunzipSync(raw) : raw).toString(),
		);
		const ga: Record<string, unknown> = {};
		if (Array.isArray(data.gameAttributes)) {
			for (const { key, value } of data.gameAttributes) {
				ga[key] = value;
			}
		} else {
			Object.assign(ga, data.gameAttributes);
		}
		let maxGid = -1;
		for (const game of data.games ?? []) {
			if (!isCollegeGid(game.gid)) {
				maxGid = Math.max(maxGid, game.gid);
			}
		}
		const proTeams = data.teams.filter((t: any) => !isSchoolTid(t.tid));
		idb.cache.stopAutoFlush();
		g.setWithoutSavingToDB("nextPhase", undefined as any);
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
			lid: 9952,
			name: "LF",
			setLeagueCreationStatus: () => {},
			settings: Object.fromEntries(
				Object.entries(helpers.deepCopy(ga)).map(([k, v]) => {
					if (
						Array.isArray(v) &&
						v.length > 0 &&
						v.every(
							(x: any) =>
								x && typeof x === "object" && "start" in x && "value" in x,
						) &&
						k !== "userSidHistory"
					) {
						const season = ga.season as number;
						const row =
							(v as any[]).findLast(
								(x) => x.start === null || season >= x.start,
							) ?? v[0];
						return [k, row.value];
					}
					return [k, v];
				}),
			),
			shuffleRosters: false,
			startingSeasonFromInput: undefined,
			teamsFromInput: proTeams,
			tid: userTid,
		} as any);
		await league.loadGameAttributes();
		const inFile = new Set(data.players.map((p: any) => p.pid));
		for (const p of await idb.cache.players.getAll()) {
			if (!inFile.has(p.pid)) {
				await idb.cache.players.delete(p.pid);
			}
		}
		const before = { tally: await tally(), scouting: await scouting() };
		await giveArrivalStars();
		const after = { tally: await tally(), scouting: await scouting() };
		fs.writeFileSync(
			env.STARS_OUT,
			JSON.stringify(
				{
					season: g.get("season"),
					from: g.get("collegeDraftFrom"),
					before,
					after,
				},
				null,
				1,
			),
		);
	},
);

test.skipIf(!env.STARS_NEW_OUT)(
	"stars in a new college league",
	{ timeout: 3600_000 },
	async () => {
		await importNode("fake-indexeddb/auto");
		Math.random = makeSeededRandom(Number(env.STARS_SEED ?? 1));
		(idb as any).league = undefined;
		const fs = await importNode("node:fs");
		const { createLeague } = await import("./proCollegeRun.ts");
		await createLeague(9953, true);
		fs.writeFileSync(
			env.STARS_NEW_OUT,
			JSON.stringify(
				{
					season: g.get("season"),
					from: g.get("collegeDraftFrom"),
					tally: await tally(),
					scouting: await scouting(),
				},
				null,
				1,
			),
		);
	},
);
