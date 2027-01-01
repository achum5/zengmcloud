import { createGameSim } from "../GameSim.ts";
import { idb } from "../../db/index.ts";
import { g, helpers } from "../../util/index.ts";
import teamOvr from "../team/ovr.ts";
import { player } from "../index.ts";
import { PHASE, RATINGS } from "../../../common/constants.ts";
import { isSchoolTid } from "../../../common/college.ts";
import {
	BASKETBALL_PLAYOFF_HCA_FACTOR,
	BASKETBALL_PLAYOFF_OVR_SLOPE,
	BASKETBALL_PLAYOFF_SYNERGY_COEF,
	BASKETBALL_PLAYOFF_SYNERGY_OVR_SLOPE,
	gameLengthFactor,
	homeCourtAdvantagePoints,
} from "../../../common/getGameSpread.ts";
import {
	BASKETBALL_MARGIN_KEY_SIGMA,
	mulberry32,
} from "../../../common/sportsbookOdds.ts";
import { pregameLineupSynergyFromPlayers } from "../GameSim.basketball/synergy.ts";
import { rosterAtTipoff } from "../team/rosterAtTipoff.ts";
import { healedForward } from "./healInjuriesForward.ts";
import { processTeam } from "../game/loadTeams.ts";
import type { TeamSeason } from "../../../common/types.ts";

// EACH TEAM'S PLAYOFF STRENGTH, MEASURED ON THE GAME ENGINE ITSELF.
//
// The engine plays the postseason under its own rules - fatigue cut nearly in
// half, lineup synergy two and a half times as strong - so the stars play
// more and a roster's fit counts for more. The book's formula for a playoff
// game (getGameSpread's playoff coefficients) reads that off a team's
// overall and synergy at two numbers fitted on two leagues, and what it
// cannot see it gets wrong by a few points a team: on a real league at the
// 2026 play-in it had star-led Portland five points weaker than the engine
// plays it, and priced its title at a third of what 150 replays of those
// playoffs gave it.
//
// So the book plays the games. Every sim day, a handful of playoff games
// between real rosters - each team as it will be in the playoffs, under the
// playoffs' rules, home and away - are played by the real engine, and how far
// each margin ran from the formula's number is kept on both teams' seasons
// (TeamSeason.playoffEngine). A team's playoff strength is then the formula
// plus what the engine has shown about it: a least-squares fit over every
// pairing played, starting from the formula and trusting the games as they
// pile up (the formula is worth PRIOR_GAMES of them, from its own measured
// error). By the playoffs a team has a few hundred games behind its number,
// and the playoffs themselves add more each night between the teams still in
// them.
//
// The formula stays for what it is good at: how a roster changes from one
// night to the next as men get hurt and come back. What the engine measures
// is the rest - how this roster plays in May that its overall and synergy do
// not say - and it rides with the team until its rotation changes: a trade or
// a long injury that reshapes the top of it keeps only the part of the
// evidence its old rotation still accounts for.
//
// Deterministic: the batch swaps in a seeded generator for the engine's
// Math.random, keyed to the league state, and restores the real one. It runs
// on the device that sims the day, and the numbers it keeps go to every
// device in the league with the rest of the team season.

// How many top-of-rotation men describe a team, and the weight of each spot
// (the starters count most).
const ROTATION = 8;
const SPOT_WEIGHT = Array.from({ length: ROTATION }, (_, i) => ROTATION - i);
const SPOT_TOTAL = SPOT_WEIGHT.reduce((s, w) => s + w, 0);

// What the formula is worth, in games of evidence: the per-game margin noise
// over the formula's own measured per-team error in a playoff game (2.2
// points - spreadCalibration.test.ts in playoff mode), squared. (13.1 / 2.2)^2.
export const PLAYOFF_FORMULA_ERROR = 2.2;
const PRIOR_GAMES = (BASKETBALL_MARGIN_KEY_SIGMA / PLAYOFF_FORMULA_ERROR) ** 2;

// Games a sim day. In the regular season every team, a few a day (about two
// hundred a team by the playoffs, at a few hundredths of a second a day). In
// the playoffs, the teams still in them, more while any has little behind
// it - a league that arrives at the playoffs with nothing measured (made
// before this, or started there) catches up in its first nights.
const REGULAR_SEASON_GAMES = 12;
const PLAYOFF_GAMES = 60;
const PLAYOFF_CATCH_UP_GAMES = 240;
const PLAYOFF_ENOUGH = 300;

// A team's spread inputs on the playoff formula, as the futures read them.
type Strength = { ovr: number; synergy: number | undefined };
const ZERO_STRENGTH: Strength = { ovr: 0, synergy: 0 };

export const playoffFormulaMargin = (
	home: Strength,
	away: Strength,
	lengthFactor: number,
) => {
	const withSynergy = home.synergy !== undefined && away.synergy !== undefined;
	const rate = (s: Strength) =>
		withSynergy
			? BASKETBALL_PLAYOFF_SYNERGY_OVR_SLOPE * s.ovr +
				BASKETBALL_PLAYOFF_SYNERGY_COEF * s.synergy!
			: BASKETBALL_PLAYOFF_OVR_SLOPE * s.ovr;
	return (rate(home) - rate(away)) * lengthFactor;
};

// The days ahead that a team is played as of: the start of the finals, as
// near as the schedule tells - the rounds a title is decided in. A man back
// before then is in, one out past them is out. (Measured on a roster with
// its star still out for the first round, the engine's number for it is
// right for that roster only; carried into the rounds he is back for, it
// stood in for the formula's own miss on him and counted it twice.)
const horizonDays = async () => {
	const phase = g.get("phase");
	const schedule = await idb.cache.schedule.getAll();
	const regularDays =
		phase === PHASE.REGULAR_SEASON
			? new Set(schedule.map((game) => game.day)).size + 1
			: 0;
	const series = g.get("numGamesPlayoffSeries");
	const playoffSeries =
		phase === PHASE.PLAYOFFS
			? await idb.cache.playoffSeries.get(g.get("season"))
			: undefined;
	const round = Math.max(0, playoffSeries?.currentRound ?? 0);
	const playIn =
		g.get("playIn") && (playoffSeries?.currentRound ?? -1) === -1 ? 2 : 0;
	const beforeFinals = series
		.slice(round, -1)
		.reduce((sum, games) => sum + games, 0);
	return Math.max(1, regularDays + playIn + beforeFinals);
};

type Side = {
	tid: number;
	strength: Strength;
	// The engine's input for the team (processTeam), copied per game.
	sim: any;
	rotation: number[];
};

const loadTeam = async (
	tid: number,
	days: number,
): Promise<Side | undefined> => {
	const [t, teamSeason, players] = await Promise.all([
		idb.cache.teams.get(tid),
		idb.cache.teamSeasons.indexGet("teamSeasonsByTidSeason", [
			tid,
			g.get("season"),
		]),
		idb.merged.players.getAll({ tid }),
	]);
	if (!t || !teamSeason || players.length === 0) {
		return undefined;
	}
	// Copies, never the live rows (see healInjuriesForward.ts).
	const roster = await rosterAtTipoff(
		tid,
		healedForward(players, days, days),
		true,
	);
	const formatted = (await player.formatAll(roster, {
		attrs: ["pid", "tid", "injury", "value"],
		ratings: ["ovr", "pos", "ovrs", ...RATINGS],
		season: g.get("season"),
		showNoStats: true,
		showRookies: true,
		fuzz: false,
		coarsenRatings: false,
		tid,
	})) as any[];
	const injured = {
		numDaysInFuture: 0,
		playThroughInjuries: [0, 0] as [number, number],
	};
	return {
		tid,
		strength: {
			ovr: teamOvr(formatted, {
				accountForInjuredPlayers: injured,
				playoffs: true,
			}),
			synergy: pregameLineupSynergyFromPlayers(roster, {
				...injured,
				playoffs: true,
			}),
		},
		sim: await processTeam(t, teamSeason, roster, true),
		rotation: roster
			.filter((p) => !p.injury || p.injury.gamesRemaining <= 0)
			.slice(0, ROTATION)
			.map((p) => p.pid),
	};
};

// How much of what was measured with one rotation still describes another:
// the weight of the spots the same men fill, squared (evidence about a team
// is evidence about its men together).
export const keptFraction = (before: number[], now: number[]) => {
	let shared = 0;
	for (const [i, pid] of now.entries()) {
		const j = before.indexOf(pid);
		if (j >= 0) {
			shared += Math.min(SPOT_WEIGHT[i]!, SPOT_WEIGHT[j]!);
		}
	}
	return (shared / SPOT_TOTAL) ** 2;
};

// Which teams the day's games are for: every team in the regular season, the
// teams still alive (or still in the play-in) in the playoffs.
const teamsToMeasure = async (): Promise<number[]> => {
	const season = g.get("season");
	if (g.get("phase") === PHASE.PLAYOFFS) {
		const ps = await idb.cache.playoffSeries.get(season);
		if (!ps) {
			return [];
		}
		const alive = new Set<number>();
		const rnd = Math.max(0, ps.currentRound);
		const need = Math.ceil((g.get("numGamesPlayoffSeries")[rnd] ?? 7) / 2);
		for (const m of ps.series[rnd] ?? []) {
			if (!m.away) {
				alive.add(m.home.tid);
			} else if (m.home.won < need && m.away.won < need) {
				alive.add(m.home.tid);
				alive.add(m.away.tid);
			} else {
				alive.add(m.home.won >= need ? m.home.tid : m.away.tid);
			}
		}
		if (ps.currentRound === -1) {
			for (const playIn of ps.playIns ?? []) {
				for (const game of playIn) {
					alive.add(game.home.tid);
					alive.add(game.away.tid);
				}
			}
		}
		return [...alive].filter((tid) => tid >= 0 && !isSchoolTid(tid));
	}
	const teams = await idb.cache.teams.getAll();
	return teams
		.filter((t) => !t.disabled && !isSchoolTid(t.tid))
		.map((t) => t.tid);
};

const hashString = (value: string) => {
	let h = 2166136261;
	for (let i = 0; i < value.length; i++) {
		h ^= value.charCodeAt(i);
		h = Math.imul(h, 16777619);
	}
	return h >>> 0;
};

// One sim day's games (called once the day is over - see game/play.ts).
export const measurePlayoffStrengths = async () => {
	if (__SPORT !== "basketball") {
		return;
	}
	const phase = g.get("phase");
	if (phase !== PHASE.REGULAR_SEASON && phase !== PHASE.PLAYOFFS) {
		return;
	}
	const season = g.get("season");
	const tids = await teamsToMeasure();
	if (tids.length < 2) {
		return;
	}
	const days = await horizonDays();
	const sides = new Map<number, Side>();
	for (const tid of tids) {
		const side = await loadTeam(tid, days);
		if (side) {
			sides.set(tid, side);
		}
	}
	const teamSeasons = new Map<number, TeamSeason>();
	for (const ts of await idb.cache.teamSeasons.indexGetAll(
		"teamSeasonsBySeasonTid",
		[[season], [season, "Z"]],
	)) {
		teamSeasons.set(ts.tid, ts);
	}

	// A rotation that has changed keeps only what still describes it - on its
	// own season and on every opponent's record of it.
	const changed = new Map<number, number>();
	for (const side of sides.values()) {
		const ts = teamSeasons.get(side.tid);
		if (!ts?.playoffEngine) {
			continue;
		}
		const keep = keptFraction(ts.playoffEngine.rotation, side.rotation);
		if (keep < 1) {
			changed.set(side.tid, keep);
		}
	}
	const dirty = new Set<number>();
	for (const [tid, keep] of changed) {
		for (const ts of teamSeasons.values()) {
			const rows = ts.playoffEngine?.vs;
			if (!rows) {
				continue;
			}
			for (const key of Object.keys(rows)) {
				const opp = Number(key);
				if (ts.tid === tid || opp === tid) {
					const [n, sum] = rows[opp]!;
					rows[opp] = [n * keep, sum * keep];
					dirty.add(ts.tid);
				}
			}
		}
	}
	for (const side of sides.values()) {
		const ts = teamSeasons.get(side.tid);
		if (ts) {
			ts.playoffEngine = {
				rotation: side.rotation,
				vs: ts.playoffEngine?.vs ?? {},
			};
			dirty.add(side.tid);
		}
	}

	const gamesOf = (tid: number) => {
		let n = 0;
		for (const [n1] of Object.values(
			teamSeasons.get(tid)?.playoffEngine?.vs ?? {},
		)) {
			n += n1;
		}
		return n;
	};
	const list = [...sides.keys()];
	let budget = REGULAR_SEASON_GAMES;
	if (phase === PHASE.PLAYOFFS) {
		const short = list.reduce(
			(s, tid) => s + Math.max(0, PLAYOFF_ENOUGH - gamesOf(tid)),
			0,
		);
		budget = Math.max(
			PLAYOFF_GAMES,
			Math.min(PLAYOFF_CATCH_UP_GAMES, Math.ceil(short / 2)),
		);
	}

	// Pairings: the team with the least behind it first, home and away
	// against another drawn by how much the meeting could matter - a series
	// is decided between teams within a few points of each other (its
	// chance moves with the gap over sigma / sqrt(games), about five points
	// in a best of seven), and that is where the book needs the engine's
	// number, so a team is measured mostly against its near rivals rather
	// than whoever is at the bottom of the league.
	const rate = (tid: number) =>
		playoffFormulaMargin(sides.get(tid)!.strength, ZERO_STRENGTH, 1);
	const seriesSigma =
		BASKETBALL_MARGIN_KEY_SIGMA /
		Math.sqrt(Math.max(1, ...g.get("numGamesPlayoffSeries")));
	const schedule = await idb.cache.schedule.getAll();
	const rand = mulberry32(
		hashString(
			`${season},${phase},${schedule.length},${list.join(",")},${list.map(gamesOf).join(",")}`,
		),
	);
	const played = new Map(list.map((tid) => [tid, gamesOf(tid)]));
	const pairs: [number, number][] = [];
	while (pairs.length * 2 < budget) {
		const sorted = [...list].sort(
			(a, b) => played.get(a)! - played.get(b)! || rand() - 0.5,
		);
		const a = sorted[0]!;
		const weights = list.map((tid) =>
			tid === a
				? 0
				: Math.exp(-0.5 * ((rate(tid) - rate(a)) / seriesSigma) ** 2),
		);
		let u = rand() * weights.reduce((sum, w) => sum + w, 0);
		let b = list.find((tid) => tid !== a)!;
		for (const [i, w] of weights.entries()) {
			u -= w;
			if (w > 0 && u <= 0) {
				b = list[i]!;
				break;
			}
		}
		pairs.push([a, b]);
		played.set(a, played.get(a)! + 2);
		played.set(b, played.get(b)! + 2);
	}

	const lengthFactor = gameLengthFactor(
		g.get("numPeriods"),
		g.get("quarterLength"),
	);
	const hca =
		homeCourtAdvantagePoints(g.get("homeCourtAdvantage")) *
		BASKETBALL_PLAYOFF_HCA_FACTOR *
		lengthFactor;
	const record = (tid: number, opp: number, e: number) => {
		const ts = teamSeasons.get(tid);
		if (!ts?.playoffEngine) {
			return;
		}
		const row = ts.playoffEngine.vs[opp] ?? [0, 0];
		ts.playoffEngine.vs[opp] = [row[0] + 1, row[1] + e];
	};

	const realRandom = Math.random;
	Math.random = rand;
	try {
		for (const [a, b] of pairs) {
			for (const [home, away] of [
				[a, b],
				[b, a],
			] as const) {
				const h = sides.get(home)!;
				const w = sides.get(away)!;
				const result = createGameSim({
					gid: -1,
					day: -1,
					teams: helpers.deepCopy([h.sim, w.sim]) as any,
					doPlayByPlay: false,
					homeCourtFactor: 1,
					neutralSite: false,
					allStarGame: false,
					baseInjuryRate: g.get("injuryRate"),
					playoffs: true,
				} as any).run() as any;
				const margin =
					(result.team[0].stat.pts ?? 0) - (result.team[1].stat.pts ?? 0);
				const e =
					margin -
					playoffFormulaMargin(h.strength, w.strength, lengthFactor) -
					hca;
				record(home, away, e);
				record(away, home, -e);
			}
		}
	} finally {
		Math.random = realRandom;
	}

	for (const tid of dirty) {
		await idb.cache.teamSeasons.put(teamSeasons.get(tid)!);
	}
};

// What the engine has shown, team by team: how much better (+) or worse than
// the playoff formula each one plays a playoff game, in points, and how sure
// that is (its standard error - the formula's own error before any games).
// A least-squares fit over every pairing played this season, each team's
// number pulled toward the formula by PRIOR_GAMES games' worth.
export const playoffEngineEdges = (
	teamSeasons: { tid: number; playoffEngine?: TeamSeason["playoffEngine"] }[],
	lengthFactor: number,
): Map<number, { edge: number; sd: number }> => {
	const vs = new Map<number, [number, number, number][]>();
	for (const ts of teamSeasons) {
		const rows: [number, number, number][] = [];
		for (const [key, [n, sum]] of Object.entries(ts.playoffEngine?.vs ?? {})) {
			if (n > 0) {
				rows.push([Number(key), n, sum]);
			}
		}
		vs.set(ts.tid, rows);
	}
	const edge = new Map<number, number>([...vs.keys()].map((tid) => [tid, 0]));
	for (let iter = 0; iter < 100; iter++) {
		let moved = 0;
		for (const [tid, rows] of vs) {
			let num = 0;
			let den = PRIOR_GAMES;
			for (const [opp, n, sum] of rows) {
				num += sum + n * (edge.get(opp) ?? 0);
				den += n;
			}
			const next = num / den;
			moved = Math.max(moved, Math.abs(next - edge.get(tid)!));
			edge.set(tid, next);
		}
		if (moved < 1e-4) {
			break;
		}
	}
	const sigma = BASKETBALL_MARGIN_KEY_SIGMA * Math.sqrt(lengthFactor);
	const out = new Map<number, { edge: number; sd: number }>();
	for (const [tid, rows] of vs) {
		const n = rows.reduce((s, [, n1]) => s + n1, 0);
		out.set(tid, {
			edge: edge.get(tid)!,
			sd: sigma / Math.sqrt(n + PRIOR_GAMES),
		});
	}
	return out;
};
