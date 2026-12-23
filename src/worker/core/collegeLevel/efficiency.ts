import { idb } from "../../db/index.ts";
import { postedSpread } from "../../../common/sportsbookOdds.ts";
import { g } from "../../util/index.ts";
import { schoolTid, sidOfTid } from "../../../common/college.ts";
import type { SchoolEfficiency } from "../../../common/collegeTypes.ts";
import type { Game, LiveShown } from "../../../common/types.ts";
import { collegeCalendar } from "./calendar.ts";
import { rosterStrength } from "./polls.ts";
import { getSchoolSeasons, putSchoolSeason, schoolSeasonsNow } from "./read.ts";
import {
	computeEfficiency,
	predictGame,
	PREDICTION_SD,
	type EffGame,
	type EffLeague,
	type EffPrior,
	type EffRating,
} from "./efficiencyMath.ts";

// EFFICIENCY RATINGS (the math: efficiencyMath.ts): this season's, worked
// out from its games when asked for (and kept until another game is
// played), each school's preseason rating saved on its season row when the
// season starts, and the final ratings saved there when it ends (box
// scores go after a few seasons; the ratings stay).

// The preseason rating, fitted on the sim's own seasons (probe:
// src/test/college/efficiencyProbe.test.ts): points per 100 better than
// average from the roster's team ovr and last season's final margin, how
// much of last season's lean to offense and its pace carry over.
const PRIOR = {
	ovrOnly: 0.3,
	ovr: 0.24,
	last: 0.2,
	lean: 0.3,
	tempo: 0.12,
};

// League averages before a season's first game, when there's no last
// season to go by (the sim's: efficiencyProbe).
const DEFAULT_BASELINE = { avgO: 102, avgT: 69 };

// How many games the preseason rating counts as on a day: about five at
// first, from two weeks in less each day, gone by late January.
const PRIOR_GAMES = 5;
export const priorGamesOn = (season: number, day: number) => {
	const { opener } = collegeCalendar(season);
	const from = opener + 14;
	const to = opener + 80;
	if (day <= from) {
		return PRIOR_GAMES;
	}
	return Math.max(0, (PRIOR_GAMES * (to - day)) / (to - from));
};

const round2 = (x: number) => Math.round(100 * x) / 100;

// Last season's averages (its saved final ratings), for the preseason.
const baselineOf = (lastRows: { eff?: SchoolEfficiency }[]) => {
	const effs = lastRows.flatMap((ss) => (ss.eff ? [ss.eff] : []));
	if (effs.length === 0) {
		return undefined;
	}
	return {
		avgO: effs.reduce((a, e) => a + e.o, 0) / effs.length,
		avgT: effs.reduce((a, e) => a + e.t, 0) / effs.length,
	};
};

// Every school's preseason rating, from its roster now and last season.
const makePriors = async (season: number) => {
	const ovrs = await rosterStrength();
	const lastRows = await getSchoolSeasons(season - 1);
	const last = baselineOf(lastRows);
	const lastBySid = new Map(
		lastRows.flatMap((ss) => (ss.eff ? [[sidOfTid(ss.tid), ss.eff]] : [])),
	);
	const meanOvr =
		[...ovrs.values()].reduce((a, b) => a + b, 0) / Math.max(1, ovrs.size);
	const priors = new Map<number, EffPrior>();
	for (const ss of await schoolSeasonsNow(season)) {
		const sid = sidOfTid(ss.tid);
		const ovr = (ovrs.get(sid) ?? meanOvr) - meanOvr;
		const prev = last ? lastBySid.get(sid) : undefined;
		let em = PRIOR.ovrOnly * ovr;
		let lean = 0;
		let tempo = 1;
		if (prev && last) {
			em = PRIOR.ovr * ovr + PRIOR.last * (prev.o - prev.d);
			lean = (PRIOR.lean * (prev.o - last.avgO + prev.d - last.avgO)) / 2;
			tempo = 1 + PRIOR.tempo * (prev.t / last.avgT - 1);
		}
		priors.set(sid, {
			o: round2(em / 2 + lean),
			d: round2(-em / 2 + lean),
			t: Math.round(10000 * tempo) / 10000,
		});
	}
	return { priors, baseline: last ?? DEFAULT_BASELINE };
};

// When the season starts (after the new players arrive): each school's
// preseason rating on its row, with last season's averages.
export const savePreseasonEfficiency = async () => {
	const season = g.get("season");
	const { priors, baseline } = await makePriors(season);
	for (const ss of await schoolSeasonsNow(season)) {
		const prior = priors.get(sidOfTid(ss.tid));
		if (prior) {
			ss.effPrior = { ...prior, avgO: baseline.avgO, avgT: baseline.avgT };
			await putSchoolSeason(ss);
		}
	}
	forgetEfficiency();
};

export type CollegeEfficiency = {
	season: number;
	league: EffLeague;
	// By school tid.
	ratings: Map<number, EffRating>;
	// Through this college day.
	asOfDay: number;
	numGames: number;
};

// The ratings last worked out, and as a page shows them last.
let cached: { key: string; value: CollegeEfficiency } | undefined;
let cachedShown: typeof cached;

// When the preseason ratings change (a played game changes the key).
export const forgetEfficiency = () => {
	cached = undefined;
	cachedShown = undefined;
	seasonGames = undefined;
	reading = undefined;
};

export const effGameOf = (game: Game): EffGame & { gid: number } => ({
	gid: game.gid,
	day: game.day ?? 0,
	neutral: !!game.neutralSite,
	teams: [0, 1].map((i) => {
		const t = game.teams[i] as any;
		return {
			tid: t.tid,
			pts: t.pts,
			fga: t.fga ?? 0,
			orb: t.orb ?? 0,
			tov: t.tov ?? 0,
			fta: t.fta ?? 0,
			min: t.min ?? 0,
		};
	}) as unknown as EffGame["teams"],
});

// This season's games so far, by day, kept between nights: after a night
// only the new nights are read (a page showing the ratings or lines must
// not slow a sim down).
let seasonGames:
	| {
			lid: number;
			season: number;
			byDay: Map<number, (EffGame & { gid: number })[]>;
			count: number;
	  }
	| undefined;

// Whether this season's games are kept already, so the ratings are quick to
// work out. If not (the league just opened), every box score of the season
// has to come off the disk first: many seconds on a phone, late in a season.
export const efficiencyAtHand = async () => {
	const season = g.get("season");
	return (
		(seasonGames?.lid === g.get("lid") && seasonGames.season === season) ||
		(await schoolSeasonsNow(season)).every((ss) => ss.won + ss.lost === 0)
	);
};

// (A whole season being read is waited for by whoever else wants it, not
// read twice at once: the scores bar and the page, as a league opens.)
let reading:
	| { key: string; games: ReturnType<typeof readGamesNow> }
	| undefined;
const readGames = (season: number, numGames: number) => {
	const key = `${g.get("lid")}:${season}:${numGames}`;
	if (reading?.key === key) {
		return reading.games;
	}
	const games = readGamesNow(season, numGames);
	const now = { key, games };
	reading = now;
	const done = () => {
		if (reading === now) {
			reading = undefined;
		}
	};
	games.then(done, done);
	return games;
};

const readGamesNow = async (season: number, numGames: number) => {
	const kept = seasonGames;
	if (
		kept?.lid === g.get("lid") &&
		kept.season === season &&
		kept.count <= numGames
	) {
		let day = Math.max(0, ...kept.byDay.keys());
		const lastDay = collegeCalendar(season).titleGame + 30;
		while (kept.count < numGames && day <= lastDay) {
			const games = await idb.merged.games.getAll(
				{ collegeDay: day, season },
				{ map: effGameOf },
			);
			kept.count += games.length - (kept.byDay.get(day)?.length ?? 0);
			kept.byDay.set(day, games);
			day += 1;
		}
		if (kept.count === numGames) {
			return [...kept.byDay.values()].flat();
		}
	}
	const lid = g.get("lid");
	const games = await idb.merged.games.getAll(
		{ collegeSeason: season },
		{ map: effGameOf },
	);
	if (season === g.get("season") && lid === g.get("lid")) {
		seasonGames = {
			lid,
			season,
			byDay: Map.groupBy(games, (game) => game.day),
			count: games.length,
		};
	}
	return games;
};

// A season's ratings from its games (this season's: through the last
// night played, with the preseason ratings while they count), or from its
// games through a day.
export const collegeEfficiency = async (
	season: number,
	through: number = Infinity,
	// Pages only: a game still being played live isn't in them yet
	// (util/liveGameShown.ts).
	liveShown?: LiveShown,
	// The season's games to go by, already read (standingsThrough.ts).
	gamesGiven?: (EffGame & { gid: number })[],
): Promise<CollegeEfficiency> => {
	const current = season === g.get("season");
	const rows = current
		? await schoolSeasonsNow(season)
		: await getSchoolSeasons(season);
	// Changes with every game played (and a season's rows).
	const key = `${g.get("lid")}:${season}:${through}:${rows.reduce((a, ss) => a + ss.won + ss.lost, 0)}:${rows.length}:${rows.some((ss) => ss.effPrior)}`;
	if (!liveShown && !gamesGiven && cached?.key === key) {
		return cached.value;
	}
	const cidOf = new Map(rows.map((ss) => [ss.tid, ss.cid]));
	// (Each game has two rows' worth of wins and losses.)
	const numGames = rows.reduce((a, ss) => a + ss.won + ss.lost, 0) / 2;
	const allGames = gamesGiven ?? (await readGames(season, numGames));
	const live = liveShown
		? allGames.filter((game) => liveShown.hides(game.gid))
		: [];
	const shownKey = `${key}:${live.map((game) => game.gid).join(",")}`;
	if (liveShown && cachedShown?.key === shownKey) {
		return cachedShown.value;
	}
	const games = allGames.filter(
		(game) => game.day <= through && !live.includes(game),
	);
	let asOfDay = 0;
	for (const game of games) {
		asOfDay = Math.max(asOfDay, game.day);
	}

	// The preseason ratings: saved, or (a season that started before they
	// were) made from the rosters now.
	let priors = new Map<number, EffPrior>();
	let baseline = DEFAULT_BASELINE;
	if (rows.some((ss) => ss.effPrior)) {
		for (const ss of rows) {
			if (ss.effPrior) {
				priors.set(ss.tid, ss.effPrior);
				baseline = { avgO: ss.effPrior.avgO, avgT: ss.effPrior.avgT };
			}
		}
	} else if (current) {
		const made = await makePriors(season);
		baseline = made.baseline;
		priors = new Map(
			[...made.priors].map(([sid, prior]) => [schoolTid(sid), prior]),
		);
	}

	const { league, ratings } = computeEfficiency({
		games,
		asOfDay,
		priors,
		priorGames: games.length === 0 ? 1 : priorGamesOn(season, asOfDay),
		confOf: (tid) => cidOf.get(tid),
		baseline,
	});
	const value = { season, league, ratings, asOfDay, numGames: games.length };
	if (liveShown) {
		cachedShown = { key: shownKey, value };
	} else if (!gamesGiven) {
		cached = { key, value };
	}
	return value;
};

const RANKED_STATS = [
	"em",
	"o",
	"d",
	"t",
	"luck",
	"sos",
	"oppO",
	"oppD",
	"ncsos",
] as const;
export type EfficiencyStat = (typeof RANKED_STATS)[number];
// Lower is better for these (points allowed).
const LOW_BEST = new Set<EfficiencyStat>(["d", "oppD"]);

// A season's ratings as the Efficiency Ratings page shows them, best first:
// each school's numbers (as saved when a past season ended, else worked out
// from its games), each ranked among all the schools. The roster page shows
// a school's ranks from the same list.
export const rankedEfficiency = async (
	season: number,
	liveShown?: LiveShown,
) => {
	const current = season === g.get("season");
	const rows = current
		? await schoolSeasonsNow(season)
		: await getSchoolSeasons(season);

	const effs = new Map<number, SchoolEfficiency>();
	let preseason = false;
	if (!current && rows.some((ss) => ss.eff)) {
		for (const ss of rows) {
			if (ss.eff) {
				effs.set(ss.tid, ss.eff);
			}
		}
	} else {
		const eff = await collegeEfficiency(season, Infinity, liveShown);
		preseason = eff.numGames === 0;
		for (const [tid, r] of eff.ratings) {
			effs.set(tid, r);
		}
	}

	const teams = rows.flatMap((ss) => {
		const e = effs.get(ss.tid);
		if (!e) {
			return [];
		}
		const stats: Record<EfficiencyStat, number> = {
			em: e.o - e.d,
			o: e.o,
			d: e.d,
			t: e.t,
			luck: e.luck,
			sos: e.sos,
			oppO: e.oppO,
			oppD: e.oppD,
			ncsos: e.ncsos,
		};
		return [{ ss, stats, ranks: {} as Record<EfficiencyStat, number> }];
	});
	for (const stat of RANKED_STATS) {
		const sorted = [...teams].sort((a, b) =>
			LOW_BEST.has(stat)
				? a.stats[stat] - b.stats[stat]
				: b.stats[stat] - a.stats[stat],
		);
		for (const [i, t] of sorted.entries()) {
			t.ranks[stat] = i + 1;
		}
	}
	teams.sort((a, b) => a.ranks.em - b.ranks.em);

	return { preseason, teams };
};

// Each school's efficiency margin (by tid), the college standings' tiebreaker
// after overall record (orderTeams' efficiencyMargin): this season's as it
// stands, a past one's as saved when it ended.
export const efficiencyMargins = async (
	season: number,
	liveShown?: LiveShown,
) => {
	const margins = new Map<number, number>();
	if (season === g.get("season")) {
		for (const [tid, r] of (
			await collegeEfficiency(season, Infinity, liveShown)
		).ratings) {
			margins.set(tid, r.o - r.d);
		}
	} else {
		for (const ss of await getSchoolSeasons(season)) {
			if (ss.eff) {
				margins.set(ss.tid, ss.eff.o - ss.eff.d);
			}
		}
	}
	return margins;
};

// When the season ends: each school's final ratings on its row.
export const saveFinalEfficiency = async (season: number) => {
	const { ratings } = await collegeEfficiency(season);
	for (const ss of await schoolSeasonsNow(season)) {
		const r = ratings.get(ss.tid);
		if (!r || r.gp === 0) {
			continue;
		}
		ss.eff = {
			o: round2(r.o),
			d: round2(r.d),
			t: round2(r.t),
			luck: Math.round(10000 * r.luck) / 10000,
			sos: round2(r.sos),
			oppO: round2(r.oppO),
			oppD: round2(r.oppD),
			ncsos: round2(r.ncsos),
		};
		await putSchoolSeason(ss);
	}
};

// A game to come's prediction (home first): each side's points, the home
// side's chance to win.
export const predictCollegeGame = (
	eff: CollegeEfficiency,
	homeTid: number,
	awayTid: number,
	neutral: boolean,
) => {
	const h = eff.ratings.get(homeTid);
	const a = eff.ratings.get(awayTid);
	if (!h || !a) {
		return;
	}
	return predictGame(eff.league, h, a, neutral);
};

// A prediction as the schedule, the scores bar and the live game's header
// quote it: the home side's spread (positive = home favored) and the total,
// each to the half point (the spread at the line each side covers half the
// time, as the book posts it - postedSpread), and the favorite's chance to win.
export const collegeLineOf = (p: ReturnType<typeof predictGame>) => {
	const half = (x: number) => Math.round(2 * x) / 2;
	return {
		spread: postedSpread(p.pts[0] - p.pts[1], PREDICTION_SD),
		total: half(p.pts[0] + p.pts[1]),
		winProb: Math.round(100 * Math.max(p.winProb, 1 - p.winProb)),
	};
};

// A played college game's line as it was quoted going in: from the ratings
// through the night before its own (the schedule's and the scores bar's
// number for it). This season's only: an old season's games aren't kept,
// and reading them all for one game's line would slow its page down.
export const collegeGameLine = async (game: Game) => {
	if (game.season !== g.get("season") || game.day === undefined) {
		return;
	}
	const p = predictCollegeGame(
		await collegeEfficiency(game.season, game.day - 1),
		game.teams[0].tid,
		game.teams[1].tid,
		!!game.neutralSite,
	);
	return p ? collegeLineOf(p) : undefined;
};
