import { afterAll, beforeAll, test } from "vitest";
import { makeSeededRandom } from "../../common/random.ts";
import { PHASE, PLAYER } from "../../common/constants.ts";
import {
	league,
	phase,
	game,
	season as seasonCore,
	freeAgents,
} from "../../worker/core/index.ts";
import { idb } from "../../worker/db/index.ts";
import { g, helpers } from "../../worker/util/index.ts";
import { getDefaultSettings } from "../../worker/views/newLeague.ts";
import { defaultGameAttributes } from "../../common/defaultGameAttributes.ts";
import { last } from "../../common/utils.ts";
import { enableCollegeLevel } from "../../worker/core/collegeLevel/index.ts";
import type { Conditions } from "../../common/types.ts";

// Pro + college probe: a random-players pro league with its college level
// on (PRO_COLLEGE_LEVEL=0 for the same league without it), played for
// PRO_COLLEGE_SEASONS seasons. One JSON line a season to PRO_COLLEGE_OUT:
// time, memory, database size by store, and a look at the college season.
// Skipped unless PRO_COLLEGE_OUT is set.

const env = (globalThis as any).process?.env ?? {};
const OUT = env.PRO_COLLEGE_OUT as string | undefined;
const SEASONS = Number(env.PRO_COLLEGE_SEASONS ?? 2);
const SEED = Number(env.PRO_COLLEGE_SEED ?? 1);
const COLLEGE = env.PRO_COLLEGE_LEVEL !== "0";

const conditions = {} as Conditions;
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

const createLeague = async (lid: number) => {
	idb.cache.stopAutoFlush();
	const settings: Record<string, unknown> =
		helpers.deepCopy(getDefaultSettings());
	await league.createStream({}, {
		confs: last(defaultGameAttributes.confs).value,
		divs: last(defaultGameAttributes.divs).value,
		fromFile: {
			gameAttributes: undefined,
			hasRookieContracts: true,
			maxGid: undefined,
			startingSeason: undefined,
			teams: undefined,
			version: undefined,
		},
		getLeagueOptions: undefined,
		keptKeys: new Set(),
		lid,
		name: "Pro college probe",
		setLeagueCreationStatus: () => {},
		settings,
		shuffleRosters: false,
		startingSeasonFromInput: undefined,
		teamsFromInput: helpers.addPopRank(helpers.getTeamsDefault()),
		tid: 0,
	} as any);
	await league.loadGameAttributes();
	await league.setGameAttributes({
		spectator: true,
		realisticFaces: false,
		collegeLevel: COLLEGE,
	} as any);
	if (COLLEGE) {
		await enableCollegeLevel();
	}
};

const pct = (sorted: number[], q: number) =>
	sorted[Math.min(sorted.length - 1, Math.floor(sorted.length * q))];

const snapshot = async (seasonNum: number) => {
	const out: Record<string, unknown> = { season: seasonNum };
	if (!COLLEGE) {
		return out;
	}
	const schoolSeasons = (await idb.cache.schoolSeasons.getAll()).filter(
		(ss) => ss.season === seasonNum,
	);
	const gp = schoolSeasons.map((ss) => ss.gp).sort((a, b) => a - b);
	const winPct = schoolSeasons
		.map((ss) => (ss.gp > 0 ? ss.won / ss.gp : 0))
		.sort((a, b) => a - b);
	let pts = 0;
	let games = 0;
	for (const ss of schoolSeasons) {
		pts += ss.pts;
		games += ss.gp;
	}
	const players = await idb.cache.players.indexGetAll(
		"playersByTid",
		PLAYER.COLLEGE,
	);
	const ovrs = players.map((p) => p.ratings.at(-1)!.ovr).sort((a, b) => b - a);
	const statsRows = (await idb.cache.collegeStats.getAll()).filter(
		(row) => row.season === seasonNum,
	);
	const tot = { fga: 0, tpa: 0, ft: 0, fta: 0, pts: 0 };
	for (const row of statsRows) {
		for (const key of Object.keys(tot) as (keyof typeof tot)[]) {
			tot[key] += row[key];
		}
	}
	const injured = players.filter((p) => p.injury.gamesRemaining > 0).length;
	out.college = {
		schools: schoolSeasons.length,
		gp: [gp[0], gp.at(-1)],
		winPct: [pct(winPct, 0.1), pct(winPct, 0.5), pct(winPct, 0.9)],
		ptsPerTeamGame: games > 0 ? Math.round((10 * pts) / games) / 10 : 0,
		threeShare: tot.fga > 0 ? Math.round((1000 * tot.tpa) / tot.fga) / 10 : 0,
		ftPct: tot.fta > 0 ? Math.round((1000 * tot.ft) / tot.fta) / 10 : 0,
		players: players.length,
		ovr: [ovrs[0], pct(ovrs, 0.01), pct(ovrs, 0.1), pct(ovrs, 0.5)],
		injured,
		scheduleLeft: (await idb.cache.collegeSchedule.getAll()).length,
	};
	return out;
};

test.skipIf(!OUT)(
	"pro + college probe",
	{ timeout: 24 * 3600 * 1000 },
	async () => {
		const fs = await importNode("node:fs");
		const t0 = performance.now();
		await createLeague(8800 + SEED);
		fs.appendFileSync(
			OUT,
			JSON.stringify({
				created: true,
				secs: Math.round((performance.now() - t0) / 100) / 10,
				college: COLLEGE,
			}) + "\n",
		);
		const target = g.get("season") + SEASONS;
		let started = performance.now();
		const phaseSecs: Record<string, number> = {};
		let guard = 0;
		let profiling: any;
		while (
			!(g.get("season") === target && g.get("phase") === PHASE.PRESEASON)
		) {
			guard += 1;
			if (guard > SEASONS * 60) {
				throw new Error(`stuck ${g.get("season")} ${g.get("phase")}`);
			}
			const ph = g.get("phase");
			// PRO_COLLEGE_PROFILE=<file>: a CPU profile of the last season.
			if (
				env.PRO_COLLEGE_PROFILE &&
				!profiling &&
				ph === PHASE.PRESEASON &&
				g.get("season") === target - 1
			) {
				const inspector = await importNode("node:inspector/promises");
				profiling = new inspector.Session();
				profiling.connect();
				await profiling.post("Profiler.enable");
				await profiling.post("Profiler.setSamplingInterval", {
					interval: 2000,
				});
				await profiling.post("Profiler.start");
			}
			const phaseStart = performance.now();
			if (ph === PHASE.PRESEASON) {
				await phase.newPhase(PHASE.REGULAR_SEASON, conditions);
			} else if (
				ph === PHASE.REGULAR_SEASON ||
				ph === PHASE.AFTER_TRADE_DEADLINE
			) {
				await game.play(
					(await seasonCore.getDaysLeftSchedule()) + 10,
					conditions,
				);
			} else if (ph === PHASE.PLAYOFFS) {
				await game.play(100, conditions);
			} else if (ph === PHASE.DRAFT_LOTTERY) {
				const s = g.get("season");
				const snap: any = await snapshot(s);
				snap.secs = Math.round((performance.now() - started) / 100) / 10;
				snap.phaseSecs = { ...phaseSecs };
				snap.heapMB = Math.round(
					(globalThis as any).process.memoryUsage().heapUsed / 1e6,
				);
				await idb.cache.flush();
				snap.sizes = {};
				for (const store of Array.from(
					(idb.league as any).objectStoreNames as string[],
				)) {
					const rows = await (idb.league as any).getAll(store);
					const size = JSON.stringify(rows).length;
					if (size > 50000) {
						snap.sizes[store] = [rows.length, Math.round(size / 1e5) / 10];
					}
				}
				fs.appendFileSync(OUT, JSON.stringify(snap) + "\n");
				console.log(`season ${s} ${snap.secs}s`);
				started = performance.now();
				for (const key of Object.keys(phaseSecs)) {
					delete phaseSecs[key];
				}
				await phase.newPhase(PHASE.DRAFT, conditions);
			} else if (ph === PHASE.DRAFT) {
				await phase.newPhase(PHASE.AFTER_DRAFT, conditions);
			} else if (ph === PHASE.AFTER_DRAFT) {
				await phase.newPhase(PHASE.RESIGN_PLAYERS, conditions);
			} else if (ph === PHASE.RESIGN_PLAYERS) {
				await phase.newPhase(PHASE.FREE_AGENCY, conditions);
			} else if (ph === PHASE.FREE_AGENCY) {
				await freeAgents.play(g.get("daysLeft"), conditions);
			} else {
				throw new Error(`phase ${ph}`);
			}
			phaseSecs[ph] =
				(phaseSecs[ph] ?? 0) +
				Math.round((performance.now() - phaseStart) / 100) / 10;
		}
		if (profiling) {
			const { profile } = await profiling.post("Profiler.stop");
			fs.writeFileSync(env.PRO_COLLEGE_PROFILE, JSON.stringify(profile));
		}
	},
);
