import { afterAll, assert, beforeAll, describe, test } from "vitest";
import { resetCache, resetG } from "../../../test/helpers.ts";
import { idb } from "../../db/index.ts";
import { g, helpers } from "../../util/index.ts";
import { PHASE } from "../../../common/constants.ts";
import { player, team } from "../index.ts";
import { createGameSim } from "../GameSim.ts";
import { processTeam } from "../game/loadTeams.ts";
import { createRandomPlayers } from "../league/create/createRandomPlayers.ts";
import { DEFAULT_LEVEL } from "../../../common/budgetLevels.ts";
import {
	plannedMinutes,
	type RotationStint,
	type TeamRotation,
} from "../../../common/rotation.ts";
import { generateRotation } from "../team/generateRotation.ts";

// The worker's process.env type is a closed set; the diagnostic flag reaches
// it the way the other harnesses' do.
const nodeEnv: Record<string, string | undefined> =
	(globalThis as any).process?.env ?? {};

// DOES THE SIM ACTUALLY FOLLOW A PLAN?
//
// Two real teams and a realistic plan - the coach's own rotation, drawn up for
// a roster missing its best player - and the minutes everybody ends up with.
// The plan is a guide, so nothing is exact: foul trouble, blowouts and a close
// finish all hand the floor back to the coach, by design, and dead balls
// decide when a change can happen. But a plan followed puts the best player
// on the bench for most of the night, and lands everybody else within a few
// minutes of what was drawn for them. That is what is asserted.

const NUM_TEAMS = 2;

// EVERYTHING HERE IS DRAWN, SO IT IS DRAWN THE SAME WAY EVERY TIME.
//
// Two rosters generated at random can be so mismatched that most of the games
// between them are decided by the third quarter, and garbage time is exactly
// where a plan stops applying - the coach empties the bench, by design. Left
// to Math.random the same assertions passed or failed depending on the draw.
// A fixed stream keeps the roster and the games themselves fixed, so a failure
// here is a change in the sim rather than a bad night.
const seededRandom = () => {
	let a = 0x9e3779b9;
	return () => {
		a |= 0;
		a = (a + 0x6d2b79f5) | 0;
		let t = Math.imul(a ^ (a >>> 15), 1 | a);
		t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
		return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
	};
};
const realRandom = Math.random;

const stubLeagueDb = () => {
	const store = {
		index: () => store,
		getAll: async () => [],
		get: async () => undefined,
		async *iterate() {},
	};
	(idb as any).league = {
		transaction: () => ({
			store,
			objectStore: () => store,
			done: Promise.resolve(),
		}),
		getAll: async () => [],
		get: async () => undefined,
	};
};

type Side = Awaited<ReturnType<typeof processTeam>>;

let sides: [Side, Side];
let ordered: number[];
let ordered1: number[];
// A plan for the OTHER side, when a test wants both teams playing to one.
let mirror: TeamRotation | undefined;

const fullGame = (pids: number[]): RotationStint[] =>
	pids.flatMap((pid) =>
		[0, 1, 2, 3].map((period) => ({ pid, period, start: 0, end: 1 })),
	);

// One game each, so a caller can throw some of them away.
const playGames = (rotation: TeamRotation | undefined, games: number) => {
	const results = [];
	for (let i = 0; i < games; i++) {
		const teams = helpers.deepCopy(sides) as any;
		teams[0].rotation = rotation;
		teams[1].rotation = mirror;
		const result: any = createGameSim({
			gid: i,
			day: 1,
			teams,
			doPlayByPlay: false,
			homeCourtFactor: 1,
			neutralSite: false,
			allStarGame: false,
			baseInjuryRate: 0,
		} as any).run();

		const minutes = new Map<number, number>();
		for (const p of result.team[0].player) {
			minutes.set(p.id, p.stat.min);
		}
		const margin = Math.abs(result.team[0].stat.pts - result.team[1].stat.pts);
		results.push({ minutes, margin });

		if (nodeEnv.ROTATION_DIAG) {
			console.log(
				`game ${i} ot=${result.overtimes} margin=${margin} ` +
					result.team[0].player
						.map((p: any) => `${p.id}:${p.stat.min.toFixed(0)}m/${p.stat.pf}pf`)
						.join(" "),
			);
		}
	}
	return results;
};

const average = (results: { minutes: Map<number, number> }[]) => {
	const minutes = new Map<number, number>();
	for (const result of results) {
		for (const [pid, min] of result.minutes) {
			minutes.set(pid, (minutes.get(pid) ?? 0) + min / results.length);
		}
	}
	return minutes;
};

const play = (rotation: TeamRotation | undefined, games = 6) =>
	average(playGames(rotation, games));

afterAll(() => {
	Math.random = realRandom;
});

beforeAll(async () => {
	Math.random = seededRandom();
	resetG();
	g.setWithoutSavingToDB("numActiveTeams", NUM_TEAMS);
	g.setWithoutSavingToDB("numTeams", NUM_TEAMS);
	g.setWithoutSavingToDB("userTids", [0]);
	g.setWithoutSavingToDB("userTid", 0);
	g.setWithoutSavingToDB("phase", PHASE.REGULAR_SEASON);
	g.setWithoutSavingToDB("rotationPlans", true);

	const teams: any[] = [];
	for (let tid = 0; tid < NUM_TEAMS; tid++) {
		teams.push(
			team.generate({
				tid,
				cid: 0,
				did: 0,
				region: `Region${tid}`,
				name: `Name${tid}`,
				abbrev: `T${tid}`,
				pop: 1,
				imgURL: "",
			} as any),
		);
	}
	const players = await createRandomPlayers({
		activeTids: teams.map((t) => t.tid),
		onlyFreeAgents: false,
		scoutingLevel: DEFAULT_LEVEL,
		teams,
	});
	await resetCache({ players, teams, draftPicks: [] });
	stubLeagueDb();
	for (let tid = 0; tid < NUM_TEAMS; tid++) {
		const t = (await idb.cache.teams.get(tid))!;
		await idb.cache.teamSeasons.add(team.genSeasonRow(t) as any);
	}
	const drawn = await idb.cache.players.indexGetAll("playersByTid", [
		0,
		Infinity,
	]);
	for (const p of drawn) {
		await player.updateValues(p);
		p.injury = { type: "Healthy", gamesRemaining: 0 };
	}
	// TWO SIDES THAT CAN PLAY EACH OTHER. The fixed random stream keeps the
	// draw the same from run to run, but not from change to change: anything
	// that consumes a random number while a player is generated - a face, say
	// - shifts every roster after it, and a draw that happened to be lopsided
	// turns most of the games into garbage time, which is exactly where a plan
	// stops applying. So the two rosters are dealt from one pool, best to
	// worst in a snake, and stay evenly matched whatever the draw.
	drawn.sort((a, b) => b.valueNoPot - a.valueNoPot);
	for (const [i, p] of drawn.entries()) {
		p.tid = Math.floor(i / 2) % 2 === 0 ? i % 2 : 1 - (i % 2);
		await idb.cache.players.put(p);
	}

	const load = async (tid: number) => {
		const [t, teamSeason, ps] = await Promise.all([
			idb.cache.teams.get(tid),
			idb.cache.teamSeasons.indexGet("teamSeasonsBySeasonTid", [
				g.get("season"),
				tid,
			]),
			idb.merged.players.getAll({ tid }),
		]);
		return processTeam(t!, teamSeason!, ps);
	};
	sides = [await load(0), await load(1)];

	// Best to worst, the way the coach sees them.
	ordered = [...sides[0].player]
		.sort((a: any, b: any) => b.valueNoPot - a.valueNoPot)
		.map((p: any) => p.id);
	ordered1 = [...sides[1].player]
		.sort((a: any, b: any) => b.valueNoPot - a.valueNoPot)
		.map((p: any) => p.id);
});

describe("a rotation plan in the sim", () => {
	// The coach's rotation for the roster without its best player, which is
	// the shape a real plan has: starters, a bench, nobody all night.
	const planWithoutStar = (): TeamRotation => {
		const star = ordered[0]!;
		const candidates = sides[0].player
			.filter((p: any) => p.id !== star)
			.map((p: any) => ({
				pid: p.id,
				value: p.valueNoPot,
				ptModifier: 1,
				injured: false,
			}));
		return {
			auto: false,
			stints: generateRotation(candidates, {
				numPeriods: 4,
				periodLength: 12,
				numPlayersOnCourt: 5,
			}),
		};
	};

	test("a plan is followed", () => {
		const star = ordered[0]!;
		const plan = planWithoutStar();

		const withPlan = play(plan, 10);
		const without = play(undefined, 10);

		// The best player is not in the plan, so he only sees the floor when
		// the coach takes over: foul trouble, a blowout, a close finish. (Over
		// 100 games: 14 minutes.)
		assert.isBelow(withPlan.get(star)!, 18, "star with plan");
		assert.isAbove(without.get(star)!, 25, "star without plan");

		// Everybody else lands near what was drawn for him. This is the
		// fidelity a planner cares about, and it is the number to watch if the
		// substitution rules ever change.
		let totalError = 0;
		let n = 0;
		for (const p of sides[0].player as any[]) {
			if (p.id === star) {
				continue;
			}
			const planned = plannedMinutes(plan.stints, p.id, 12);
			totalError += Math.abs(withPlan.get(p.id)! - planned);
			n += 1;
		}
		assert.isBelow(totalError / n, 4, "mean minutes off plan");
	});

	test("a team on auto is left to the coach", () => {
		const star = ordered[0]!;
		const minutes = play({ ...planWithoutStar(), auto: true });
		assert.isAbove(minutes.get(star)!, 25);
	});

	test("nothing changes while the league setting is off", () => {
		g.setWithoutSavingToDB("rotationPlans", false);
		try {
			const star = ordered[0]!;
			const minutes = play(planWithoutStar());
			assert.isAbove(minutes.get(star)!, 25);
		} finally {
			g.setWithoutSavingToDB("rotationPlans", true);
		}
	});

	// Fidelity at the level a planner cares about: a six minute stint in the
	// plan is a stint of about six minutes on the floor, not two and not
	// twelve. Dead balls and the late-game window keep it from being exact.
	test("a planned stint lands close to its length", () => {
		const tenthMan = ordered[9]!;
		const starters = ordered.slice(0, 5);
		const stints: RotationStint[] = fullGame(starters.slice(0, 4));
		// The fifth starter sits for the second half of the first quarter, and
		// the tenth man takes exactly that stretch.
		const fifth = starters[4]!;
		stints.push(
			{ pid: fifth, period: 0, start: 0, end: 0.5 },
			{ pid: tenthMan, period: 0, start: 0.5, end: 1 },
			...[1, 2, 3].map((period) => ({ pid: fifth, period, start: 0, end: 1 })),
		);

		// The other side plays to the same kind of plan - four starters all
		// night - or its coach rests his and the planned side runs away with
		// most of the forty, which is garbage time, which is where a plan
		// stops applying. Two teams playing the same way is a game.
		const [a1, b1, c1, d1, e1] = ordered1 as [
			number,
			number,
			number,
			number,
			number,
		];
		mirror = {
			auto: false,
			stints: [...fullGame([a1, b1, c1, d1]), ...fullGame([e1])],
		};
		let competitive;
		try {
			competitive = playGames({ auto: false, stints }, 40).filter(
				(result) => result.margin < 15,
			);
		} finally {
			mirror = undefined;
		}
		assert.isAtLeast(competitive.length, 8, "close enough games to measure");
		assert.closeTo(
			average(competitive).get(tenthMan)!,
			6,
			3,
			"tenth man's six minutes",
		);
	});

	test("a player who cannot play is not forced on", () => {
		const tenthMan = ordered[9]!;
		const teams = helpers.deepCopy(sides) as any;
		teams[0].rotation = {
			auto: false,
			stints: fullGame([
				ordered[1]!,
				ordered[2]!,
				ordered[3]!,
				ordered[4]!,
				tenthMan,
			]),
		};
		const injured = teams[0].player.find((p: any) => p.id === tenthMan);
		injured.injured = true;
		const result: any = createGameSim({
			gid: 0,
			day: 1,
			teams,
			doPlayByPlay: false,
			homeCourtFactor: 1,
			neutralSite: false,
			allStarGame: false,
			baseInjuryRate: 0,
		} as any).run();
		const line = result.team[0].player.find((p: any) => p.id === tenthMan);
		assert.strictEqual(line.stat.min, 0);
	});
});
