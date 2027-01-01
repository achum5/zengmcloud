import { afterEach, assert, test } from "vitest";
import { COMPOSITE_WEIGHTS, PHASE } from "../../../common/constants.ts";
import type { GameAttributesLeague } from "../../../common/types.ts";
import { resetG } from "../../../test/helpers.ts";
import { g } from "../../util/index.ts";
import { createGameSim } from "../GameSim.ts";
import { simRealGame } from "./realGameForTests.ts";
import OriginalGameSim from "./index.ts";

// THE ORIGINAL ENGINE IS BBGM'S, play for play. What is expected here was played
// by BBGM's own file (ours from before any change of ours, commit e10d30bf3,
// with the changes made there since merged in), on these teams and seeds: the
// score, and a hash of every play and box score. When BBGM's sim changes, play
// them on its new file, not on ours.

const realRandom = Math.random;
afterEach(() => {
	Math.random = realRandom;
});

const seeded = (seed: number) => {
	let a = seed;
	return () => {
		a = (a + 0x6d2b79f5) | 0;
		let t = Math.imul(a ^ (a >>> 15), 1 | a);
		t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
		return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
	};
};

const STATS = (
	"min fg fga fgAtRim fgaAtRim fgLowPost fgaLowPost fgMidRange fgaMidRange " +
	"tp tpa ft fta pm orb drb ast tov stl blk ba pf pts"
).split(" ");

// Made by hand, so nothing but the sim can change what they do
const makeTeam = (tid: number) => {
	const stat = Object.fromEntries(STATS.map((key) => [key, 0]));
	const ratings = Object.keys(COMPOSITE_WEIGHTS);
	return {
		id: tid,
		pace: 100,
		won: 0,
		lost: 0,
		cid: 0,
		did: 0,
		ovr: 50,
		restInGarbageTime: true,
		stat: { ...stat, ptsQtrs: [0] },
		synergy: { off: 0, def: 0, reb: 0 },
		compositeRating: Object.fromEntries(ratings.map((key) => [key, 0])),
		player: Array.from({ length: 13 }, (_, i) => ({
			id: tid * 100 + i,
			name: `Player ${i}`,
			age: 22 + i,
			pos: ["PG", "SG", "SF", "PF", "C"][i % 5]!,
			valueNoPot: 75 - 3 * i,
			stat: { ...stat, gp: 0, gs: 0 },
			compositeRating: Object.fromEntries(
				ratings.map((key, j) => [
					key,
					0.68 - 0.022 * i + 0.16 * Math.sin(1 + tid + 2.3 * i + 1.7 * j),
				]),
			),
			skills: [],
			injury: { type: "Healthy", gamesRemaining: 0, playingThrough: false },
			injured: false,
			newInjury: false,
			ptModifier: 1,
			energy: 1,
			courtTime: -3,
			benchTime: 0,
			jerseyNumber: String(i),
		})),
	};
};

const play = (
	seed: number,
	rules: Partial<GameAttributesLeague> = {},
	options: object = {},
) => {
	resetG();
	for (const [key, value] of Object.entries(rules)) {
		g.setWithoutSavingToDB(key as "pace", value as number);
	}
	Math.random = seeded(seed);
	const { team, overtimes, playByPlay } = new OriginalGameSim({
		gid: seed,
		day: 1,
		teams: [makeTeam(0), makeTeam(1)] as any,
		doPlayByPlay: true,
		homeCourtFactor: 1,
		neutralSite: false,
		allStarGame: false,
		baseInjuryRate: 1 / 2000,
		...options,
	}).run() as any;

	const line = (stat: any) => STATS.map((key) => Number(stat[key].toFixed(2)));
	const all = JSON.stringify([
		team.map((t: any) => [
			line(t.stat),
			t.stat.ptsQtrs,
			t.player.map((p: any) => [p.id, line(p.stat), p.newInjury]),
		]),
		playByPlay
			.filter((event: any) => event.type !== "init" && event.type !== "stat")
			.map((event: any) => [
				event.type,
				event.t,
				event.pid,
				event.pidAst,
				event.clock?.toFixed(2),
			]),
	]);
	let hash = 2166136261;
	for (let i = 0; i < all.length; i++) {
		hash = Math.imul(hash ^ all.charCodeAt(i), 16777619);
	}
	return `${team[0].stat.pts}-${team[1].stat.pts}${overtimes ? ` ${overtimes} OT` : ""} ${(hash >>> 0).toString(16)}`;
};

const many = (...args: [Partial<GameAttributesLeague>?, object?]) =>
	[1, 2, 3, 4, 5, 6].map((seed) => play(seed, ...args));

test("plays as BBGM does", () => {
	assert.deepStrictEqual(many(), [
		"116-118 ce555f9",
		"116-112 69aa7482",
		"131-123 de55d86b",
		"126-129 32852cff",
		"125-120 42a31dc6",
		"85-115 49bd4314",
	]);
});

test("in the playoffs", () => {
	assert.deepStrictEqual(many({ phase: PHASE.PLAYOFFS }), [
		"137-116 393895c5",
		"95-94 2cbddfd9",
		"118-122 a9bfc587",
		"132-117 6caf9942",
		"107-103 22d11550",
		"122-110 5f27d3da",
	]);
});

test("in short games, often over time", () => {
	assert.deepStrictEqual(
		many({ numPeriods: 1, quarterLength: 0.5, overtimeLength: 0.5 }),
		[
			"2-4 1 OT 8b96ff54",
			"4-0 56294f02",
			"2-6 1 OT 9fceabcb",
			"2-0 bd349ffc",
			"2-0 a99fb951",
			"3-0 d04046ae",
		],
	);
});

test("with the Elam Ending", () => {
	assert.deepStrictEqual(many({ elam: true, elamMinutes: 4 }), [
		"116-114 1c8edad2",
		"116-110 bc041e81",
		"123-119 673c3041",
		"123-120 c4b2a555",
		"120-114 fcdfe402",
		"81-117 ee5b56d6",
	]);
});

test("by other rules", () => {
	assert.deepStrictEqual(
		many({
			pace: 112,
			numPeriods: 2,
			quarterLength: 20,
			numPlayersOnCourt: 4,
			foulRateFactor: 1.4,
			threePointTendencyFactor: 1.5,
			homeCourtAdvantage: 10,
		}),
		[
			"133-110 8b15198c",
			"132-97 32962841",
			"128-109 c3701908",
			"124-94 627fd138",
			"130-105 6896b295",
			"118-111 120f26ed",
		],
	);
});

test("in an All-Star Game", () => {
	assert.deepStrictEqual(many({}, { allStarGame: true }), [
		"104-99 449f0d41",
		"109-101 461c96d0",
		"106-92 410ebc8f",
		"120-101 3b563394",
		"130-126 38ca767",
		"113-110 5778701f",
	]);
});

test("the league picks the engine, but never for college", async () => {
	resetG();
	const engineOf = (college?: object) =>
		createGameSim({
			gid: 1,
			day: 1,
			teams: [makeTeam(0), makeTeam(1)] as any,
			doPlayByPlay: false,
			homeCourtFactor: 1,
			neutralSite: false,
			allStarGame: false,
			baseInjuryRate: 0,
			...college,
		}).constructor;

	assert.notStrictEqual(engineOf(), OriginalGameSim);
	g.setWithoutSavingToDB("gameSimEngine", "original");
	assert.strictEqual(engineOf(), OriginalGameSim);
	assert.strictEqual(
		engineOf({ college: [undefined, undefined] }),
		OriginalGameSim,
	);
	const { COLLEGE_TUNING } = await import("../collegeLevel/simGame.ts");
	assert.notStrictEqual(
		engineOf({ college: [undefined, COLLEGE_TUNING] }),
		OriginalGameSim,
	);

	const score = ({ result }: any) =>
		result.team.map((t: any) => t.stat.ptsQtrs);
	assert.notDeepEqual(
		score(await simRealGame(3)),
		score(await simRealGame(3, { engine: "original" })),
	);
});
