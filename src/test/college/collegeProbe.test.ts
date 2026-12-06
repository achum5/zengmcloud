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
import { testDefaultSettings } from "../../worker/views/newLeague.ts";
import {
	COLLEGE_SETTINGS,
	getCollegeTeams,
} from "../../worker/core/college/setup.ts";
import { COLLEGE_CONFERENCES } from "../../common/collegeSchools.ts";
import type { Conditions } from "../../common/types.ts";
import { installIdbTrace, takeIdbTrace } from "./idbTrace.ts";

// College probe: plays a college league for COLLEGE_PROBE_SEASONS seasons
// (every school run by the CPU) and writes one JSON line a season to
// COLLEGE_PROBE_OUT, for tools/collegeProbe.py to grade against real D1.
// Skipped unless COLLEGE_PROBE_OUT is set.

const env = (globalThis as any).process?.env ?? {};
const OUT = env.COLLEGE_PROBE_OUT as string | undefined;
const SEASONS = Number(env.COLLEGE_PROBE_SEASONS ?? 3);
const SEED = Number(env.COLLEGE_PROBE_SEED ?? 1);

const conditions = {} as Conditions;
const importNode = (name: string) => import(/* @vite-ignore */ name);
const realRandom = Math.random;

beforeAll(async () => {
	await importNode("fake-indexeddb/auto");
	// COLLEGE_PROBE_IDBTRACE=1: each season's line carries the database reads
	// that handed back the most rows, by the game code that asked.
	if (env.COLLEGE_PROBE_IDBTRACE) {
		await installIdbTrace();
	}
	Math.random = makeSeededRandom(SEED);
	(idb as any).league = undefined;
});
afterAll(() => {
	Math.random = realRandom;
});

const tierOfCid = COLLEGE_CONFERENCES.map((c) => c.tier);

const createCollege = async (lid: number) => {
	idb.cache.stopAutoFlush();
	const { confs, divs, teams } = getCollegeTeams();
	const settings: Record<string, unknown> = {
		...helpers.deepCopy(testDefaultSettings()),
		...COLLEGE_SETTINGS,
	};
	await league.createStream({}, {
		confs,
		divs,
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
		name: "College probe",
		setLeagueCreationStatus: () => {},
		settings,
		shuffleRosters: false,
		startingSeasonFromInput: undefined,
		teamsFromInput: teams,
		tid: 0,
	} as any);
	await league.loadGameAttributes();
	await league.setGameAttributes({
		spectator: true,
		realisticFaces: false,
	} as any);
};

const snapshot = async (seasonNum: number, secs: number) => {
	const teams = (await idb.cache.teams.getAll()).filter((t) => !t.disabled);
	const rows = [];
	for (const t of teams) {
		const ts = await idb.cache.teamSeasons.indexGet("teamSeasonsByTidSeason", [
			t.tid,
			seasonNum,
		]);
		const players = await idb.cache.players.indexGetAll("playersByTid", t.tid);
		const ovrs = players
			.map((p) => p.ratings.at(-1)!.ovr)
			.sort((a, b) => b - a);
		const top8 = ovrs.slice(0, 8);
		rows.push({
			tid: t.tid,
			cid: t.cid,
			tier: tierOfCid[t.cid],
			prestige: t.prestige,
			fac: t.collegeFacilities,
			won: ts?.won ?? 0,
			lost: ts?.lost ?? 0,
			wonConf: ts?.wonConf ?? 0,
			lostConf: ts?.lostConf ?? 0,
			rounds: ts?.playoffRoundsWon ?? -1,
			roster: players.length,
			top8: top8.length ? top8.reduce((a, b) => a + b, 0) / top8.length : 0,
			best: ovrs[0] ?? 0,
			// Players by class year as of now.
			years: players.map((p) =>
				p.collegeYear0 !== undefined ? seasonNum - p.collegeYear0 : -9,
			),
		});
	}

	// Bracket: every first-round pairing's seeds and who won, and later rounds.
	const ps = await idb.cache.playoffSeries.get(seasonNum);
	const bracket: {
		round: number;
		hs: number;
		as: number;
		hw: boolean;
		htid: number;
		atid: number;
	}[] = [];
	if (ps) {
		for (const [round, series] of ps.series.entries()) {
			for (const s of series) {
				if (s.away) {
					bracket.push({
						round,
						hs: s.home.seed,
						as: s.away.seed,
						htid: s.home.tid,
						atid: s.away.tid,
						hw: s.home.won > s.away.won,
					});
				}
			}
		}
	}

	// Team box score totals over the regular season.
	const totals = {
		gp: 0,
		pts: 0,
		fga: 0,
		tpa: 0,
		fta: 0,
		ft: 0,
		tp: 0,
		fg: 0,
		orb: 0,
		drb: 0,
		tov: 0,
		ast: 0,
		pf: 0,
		poss: 0,
	};
	const teamStats = await idb.cache.teamStats.indexGetAll(
		"teamStatsByPlayoffsTid",
		[[false], [false, "Z"]],
	);
	for (const st of teamStats) {
		if (st.season !== seasonNum) {
			continue;
		}
		totals.gp += st.gp;
		for (const k of [
			"pts",
			"fga",
			"tpa",
			"fta",
			"ft",
			"tp",
			"fg",
			"orb",
			"drb",
			"tov",
			"ast",
			"pf",
		] as const) {
			(totals as any)[k] += (st as any)[k] ?? 0;
		}
	}

	// Everyone in college right now, and the departures this offseason.
	const all = await idb.cache.players.indexGetAll("playersByTid", [
		0,
		Infinity,
	]);
	const allOvr = all.map((p) => p.ratings.at(-1)!.ovr).sort((a, b) => b - a);
	const left = await idb.merged.players.getAll({ retiredYear: seasonNum });
	const exits = {
		draft: 0,
		graduated: 0,
		other: 0,
		draftOvr: [] as number[],
		draftYears: [] as number[],
	};
	for (const p of left) {
		if (p.collegeExit === "draft") {
			exits.draft += 1;
			exits.draftOvr.push(p.ratings.at(-1)!.ovr);
			exits.draftYears.push(
				p.collegeYear0 !== undefined ? seasonNum - p.collegeYear0 + 1 : -9,
			);
		} else if (p.collegeExit === "graduated") {
			exits.graduated += 1;
		} else {
			exits.other += 1;
		}
	}
	const fa = await idb.cache.players.indexGetAll(
		"playersByTid",
		PLAYER.FREE_AGENT,
	);

	return {
		season: seasonNum,
		secs,
		teams: rows,
		bracket,
		totals,
		allOvr: {
			n: allOvr.length,
			p1: allOvr[Math.floor(allOvr.length * 0.01)],
			p10: allOvr[Math.floor(allOvr.length * 0.1)],
			p50: allOvr[Math.floor(allOvr.length * 0.5)],
			top: allOvr[0],
		},
		exits,
		freeAgents: fa.length,
	};
};

test.skipIf(!OUT)("college probe", { timeout: 24 * 3600 * 1000 }, async () => {
	const fs = await importNode("node:fs");
	await createCollege(7700 + SEED);
	const target = g.get("season") + SEASONS;
	let started = performance.now();
	let guard = 0;
	let profiling: any;
	while (!(g.get("season") === target && g.get("phase") === PHASE.PRESEASON)) {
		guard += 1;
		if (guard > SEASONS * 60) {
			throw new Error(`stuck ${g.get("season")} ${g.get("phase")}`);
		}
		const ph = g.get("phase");
		// COLLEGE_PROBE_PROFILE=<file>: a CPU profile of the last season.
		if (
			env.COLLEGE_PROBE_PROFILE &&
			!profiling &&
			ph === PHASE.PRESEASON &&
			g.get("season") === target - 1
		) {
			const inspector = await importNode("node:inspector/promises");
			profiling = new inspector.Session();
			profiling.connect();
			await profiling.post("Profiler.enable");
			await profiling.post("Profiler.setSamplingInterval", { interval: 2000 });
			await profiling.post("Profiler.start");
		}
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
			const secs = (performance.now() - started) / 1000;
			const snap: any = await snapshot(s, secs);
			snap.heapMB = Math.round(
				(globalThis as any).process.memoryUsage().heapUsed / 1e6,
			);
			if (env.COLLEGE_PROBE_SIZES) {
				await idb.cache.flush();
				snap.sizes = {};
				for (const store of Array.from(
					(idb.league as any).objectStoreNames as string[],
				)) {
					const rows = await (idb.league as any).getAll(store);
					snap.sizes[store] = [
						rows.length,
						Math.round(JSON.stringify(rows).length / 1e6),
					];
				}
			}
			if (env.COLLEGE_PROBE_IDBTRACE) {
				snap.idb = takeIdbTrace();
			}
			fs.appendFileSync(OUT, JSON.stringify(snap) + "\n");
			// Box scores are most of the database and the probe never reads
			// old ones: drop them so a long run fits in memory.
			await idb.cache.flush();
			await (idb.league as any).clear("games");
			await idb.cache.games.clear();
			console.log(`season ${s} ${secs.toFixed(0)}s`);
			started = performance.now();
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
	}
	if (profiling) {
		const { profile } = await profiling.post("Profiler.stop");
		fs.writeFileSync(env.COLLEGE_PROBE_PROFILE, JSON.stringify(profile));
	}
});
