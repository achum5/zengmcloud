import { PHASE } from "../../../common/constants.ts";
import { RATINGS } from "../../../common/constants.basketball.ts";
import { defaultGameAttributes } from "../../../common/defaultGameAttributes.ts";
import playThroughInjuriesFactor from "../../../common/playThroughInjuriesFactor.ts";
import { betterSeedHome } from "../../../common/sportsbookOdds.ts";
import type {
	Player,
	PlayoffSeries,
	PlayoffSeriesTeam,
	PlayThroughPlan,
} from "../../../common/types.ts";
import { idb } from "../../db/index.ts";
import { g, helpers } from "../../util/index.ts";
import { defaultInjuries } from "../../util/defaultInjuries.ts";
import ovrBasketball from "../player/ovr.basketball.ts";
import { smartVanillaOn } from "../realisticFrontOffice/isOn.ts";
import {
	outlookSettings,
	strengthUncertainty,
} from "../realisticFrontOffice/outlook.ts";
import {
	HOME_COURT_POINTS,
	playerLine,
	rosterPoints,
	SLOT_MINUTES,
	type StrengthPlayer,
	type ValueRatings,
} from "../realisticFrontOffice/strength.ts";
import { timed } from "./clock.ts";
import { smartDecidesHere } from "./decidesHere.ts";
import {
	DMAX,
	type HurtPlayer,
	injuryLengths,
	MAX_LIMIT,
	playoffRunValue,
	regularSeasonWins,
	reinjuryTable,
	type Reinjury,
	type SeriesAhead,
	seriesChance,
	winChance,
} from "./playThroughOdds.ts";
import { regularSeasonWinWorth, type WinWorth } from "./winWorth.ts";
import { draftStakes } from "./draftStakes.ts";

// THE SMART CPU'S PLAY THROUGH INJURIES (owner, 2026-11-30: "set their injury
// slider at all times to what is most beneficial risk/reward to the team at
// the time"). Before every night of games, each hurt player on a CPU team is
// weighed on his own - a star can play at 8 days while a teammate at 7 sits,
// as a user does with the slider at 8 and the other man's minutes at 0 - by
// playing the team's games ahead out with him playing whenever he has so
// many days left or fewer, for each such limit, and keeping the best: how
// much he helps (or hurts) the team at each count of days, against the
// chance he is hurt again and the games that costs, in what the team plays
// for - the title and the series on the way (the smart CPU's own worth).
//
// What playing hurt does, measured in the game's own sim (src/test/impact/
// playHurtLab, 400,000 games in the owner's league and an arena league): a
// team's best player keeps 85-90% of his worth to it at 1 day left, about
// 30-50% at 4 and nothing at 6-8; a fifth or sixth man is worth less than
// the man behind him from about 2 days. Playing hurt, a man is hurt again
// half as often again as a healthy one (0.00096 a minute), and that costs
// him 5-6 more games on average. The model prices a hurt player as the sim
// plays him: every rating down by the factor, his minutes a little down
// (he keeps his place in the lineup, PLACE_KEPT).

// Hurt in a game, a minute played at the default injury rate, playing hurt
// (1.5 x a healthy man's 0.00064; playHurtLab with PH_INJURIES).
const HURT_PER_MINUTE = 0.00096;
// The share of his minutes a hurt man loses a day he has left (playHurtLab:
// a team's best player 35 minutes healthy, 31 at 4 days, 24 at 10).
const MINUTES_LOST_PER_DAY = 0.035;
// The sim keeps a hurt starter in the lineup, so he plays more than his
// worth as hurt would earn him: priced between the two (fit on 4,600 cases:
// 0.3 of the way from his place by his hurt value to his healthy one's).
const PLACE_KEPT = 0.3;
// A man this close to back counts in his team's strength for the games
// ahead; one further out, for the share of them he'll be back for.
const BACK_SOON = 2;
// Playoff games a team's strength is read over: about a series.
const PLAYOFF_GAMES_AHEAD = 7;
// Regular-season games looked ahead.
const HORIZON = 50;
// Titles a regular-season call has to gain to play a man hurt: a team with
// nothing riding on its games doesn't risk anybody.
export const MIN_GAIN = 1e-5;
// A run's share of a title where the smart CPU counts none (as the outlook
// counts making the playoffs: a tiebreak).
const RUN_TIEBREAK = 0.01;
// Seasons played out for what a win is worth, and how often (a team's games
// played, summed over the league) it is worked out again: every 120, or
// every tenth of those left, if fewer - but not more than once a night.
const WORTH_ITERATIONS = 300;
const WORTH_EVERY_GAMES = 120;
const WORTH_SHARE_LEFT = 10;

// Each call as it's made, for a probe to read (src/test/smart/
// playThroughProbe).
export const playThroughWatch: {
	onCall?: (call: {
		tid: number;
		pid: number;
		days: number;
		limit: number;
		gain: number;
		player: HurtPlayer;
	}) => void;
	onWorth?: (
		worth: Map<number, WinWorth>,
		strengths: Map<number, number>,
	) => void;
} = {};

// His line hurt: every rating times the factor (as the sim takes his
// composites), rated again; his place in the pecking order by his value
// either as hurt or as healthy.
export const lineOf = (
	p: Player,
	season: number,
	factor = 1,
	keepPlace = false,
): StrengthPlayer => {
	const r = p.ratings.at(-1)! as unknown as Record<string, number> & {
		pos: string;
	};
	let ratings = r as unknown as ValueRatings;
	if (factor !== 1) {
		const scaled: Record<string, number> = { ...r };
		for (const key of RATINGS) {
			scaled[key] = r[key]! * factor;
		}
		scaled.ovr = ovrBasketball(scaled as any);
		ratings = scaled as unknown as ValueRatings;
	}
	return {
		...playerLine(ratings, r.pos),
		valueNoPot: p.valueNoPot * (keepPlace ? 1 : factor),
		age: season - p.born.year,
	};
};

let reinjuryOf: { table: unknown; reinjury: Reinjury } | undefined;
export const getReinjury = () => {
	const table = g.get("injuries") ?? defaultInjuries;
	if (reinjuryOf?.table !== table) {
		reinjuryOf = { table, reinjury: reinjuryTable(injuryLengths(table)) };
	}
	return reinjuryOf.reinjury;
};

// A hurt player game by game (see HurtPlayer): what he adds at each count
// of days against his teammates as they'll be, and his chance of being hurt
// again in a game he plays. `gameMinutes` and `points`: a college game's
// length, and its points to a pro game's (collegePlayThrough.ts).
export const hurtPlayer = (
	p: Player,
	teammates: readonly StrengthPlayer[],
	season: number,
	{
		gameMinutes = 48,
		points = 1,
	}: { gameMinutes?: number; points?: number } = {},
): HurtPlayer => {
	const base = rosterPoints(teammates);
	const priced = (line: StrengthPlayer) =>
		points * (rosterPoints([...teammates, line]) - base);
	const place = teammates.filter((x) => x.valueNoPot > p.valueNoPot).length;
	const minutes = (SLOT_MINUTES[place] ?? 0) * gameMinutes;
	const rate =
		(g.get("injuryRate") / defaultGameAttributes.injuryRate) *
		1.03 ** (Math.min(50, season - p.born.year) - 26);
	const gain: number[] = [];
	const hazard: number[] = [];
	for (let d = 0; d <= MAX_LIMIT; d++) {
		if (d === 0) {
			gain.push(priced(lineOf(p, season)));
			hazard.push(0);
			continue;
		}
		const factor = playThroughInjuriesFactor(d);
		const asHurt = priced(lineOf(p, season, factor));
		const inPlace = priced(lineOf(p, season, factor, true));
		gain.push(asHurt + PLACE_KEPT * (inPlace - asHurt));
		hazard.push(
			Math.min(
				1,
				HURT_PER_MINUTE *
					rate *
					minutes *
					Math.max(0, 1 - MINUTES_LOST_PER_DAY * d),
			),
		);
	}
	return { gain, hazard };
};

// What the team plays for, beside the title: a run, the share of a
// champion's run its series won make (the outlook's ambition with the smart
// CPU on vanilla's rules; else only a tiebreak).
export const runWeight = () =>
	smartVanillaOn() ? outlookSettings.vanillaAmbition : RUN_TIEBREAK;

// Never playing him hurt.
export const NEVER = { limit: 0, gain: 0 };

// The best limit by its value, and what it gains over never playing him
// hurt; ties go to the lower.
export const bestLimit = (valueOf: (limit: number) => number) => {
	const never = valueOf(0);
	let best = 0;
	let bestValue = never;
	for (let limit = 1; limit <= MAX_LIMIT; limit++) {
		const value = valueOf(limit);
		if (value > bestValue + 1e-12) {
			best = limit;
			bestValue = value;
		}
	}
	return { limit: best, gain: bestValue - never };
};

type LeagueNow = {
	season: number;
	// Games a team's strength is read over.
	over: number;
	strengths: Map<number, number>;
	lines: Map<number, StrengthPlayer>;
	players: Map<number, Player[]>;
	mean: number;
};

// A roster's points over the next `over` games (but for `without`):
// everyone healthy or back soon, less what each man further out adds for
// the share of them he'll miss.
export const pointsOver = (
	roster: readonly Player[],
	lines: ReadonlyMap<number, StrengthPlayer>,
	over: number,
	without?: number,
) => {
	const kept = roster.filter((p) => p.pid !== without);
	const all = kept.map((p) => lines.get(p.pid)!);
	const full = rosterPoints(all);
	let points = full;
	for (const [i, p] of kept.entries()) {
		const days = p.injury.gamesRemaining;
		if (days > BACK_SOON) {
			const missed = Math.min(1, days / Math.max(1, over));
			points -= missed * (full - rosterPoints(all.filter((_, j) => j !== i)));
		}
	}
	return points;
};

// Each team as it will be over the next `over` games, in points over the
// league's average.
const leagueNow = async (over: number): Promise<LeagueNow> => {
	const season = g.get("season");
	const teams = (await idb.cache.teams.getAll()).filter((t) => !t.disabled);
	const lines = new Map<number, StrengthPlayer>();
	const players = new Map<number, Player[]>();
	const raw = new Map<number, number>();
	for (const t of teams) {
		const roster = await idb.cache.players.indexGetAll("playersByTid", t.tid);
		players.set(t.tid, roster);
		for (const p of roster) {
			lines.set(p.pid, lineOf(p, season));
		}
		raw.set(t.tid, pointsOver(roster, lines, over));
	}
	const mean =
		[...raw.values()].reduce((a, b) => a + b, 0) / Math.max(1, raw.size);
	const strengths = new Map(
		[...raw.entries()].map(([tid, x]) => [tid, x - mean]),
	);
	return { season, over, strengths, lines, players, mean };
};

// The team without him over the games ahead, in points over the average.
const baseWithout = (now: LeagueNow, tid: number, pid: number) =>
	pointsOver(now.players.get(tid)!, now.lines, now.over, pid) - now.mean;

// Teammates as they'll be while he is out: the rest of the roster healthy
// or back soon.
const teammatesOf = (now: LeagueNow, tid: number, pid: number) =>
	now.players
		.get(tid)!
		.filter((p) => p.pid !== pid && p.injury.gamesRemaining <= BACK_SOON)
		.map((p) => now.lines.get(p.pid)!);

// REGULAR SEASON: what winning a game is worth to each team, by opponent,
// worked out every so many games (more often as the season runs out and
// places are settled game by game).
let worthCache:
	| { key: string; games: number; worth: Map<number, WinWorth> }
	| undefined;
const winWorths = async (now: LeagueNow) => {
	const season = now.season;
	const teamSeasons = await idb.cache.teamSeasons.indexGetAll(
		"teamSeasonsBySeasonTid",
		[[season], [season, "Z"]],
	);
	const games = teamSeasons.reduce((a, ts) => a + ts.won + ts.lost, 0);
	const remaining = new Map<number, number>();
	let left = 0;
	for (const game of await idb.cache.schedule.getAll()) {
		for (const tid of [game.homeTid, game.awayTid]) {
			if (now.strengths.has(tid)) {
				remaining.set(tid, (remaining.get(tid) ?? 0) + 1);
				left += 1;
			}
		}
	}
	const every = Math.min(
		WORTH_EVERY_GAMES,
		Math.max(now.strengths.size, left / WORTH_SHARE_LEFT),
	);
	const key = `${g.get("lid")}:${season}`;
	if (
		worthCache &&
		worthCache.key === key &&
		games >= worthCache.games &&
		games - worthCache.games < every
	) {
		return worthCache.worth;
	}
	const teams: {
		tid: number;
		cid: number;
		strength: number;
		won: number;
		lost: number;
		gamesRemaining: number;
	}[] = [];
	for (const ts of teamSeasons) {
		const strength = now.strengths.get(ts.tid);
		if (strength === undefined) {
			continue;
		}
		teams.push({
			tid: ts.tid,
			cid: ts.cid,
			strength,
			won: ts.won,
			lost: ts.lost,
			gamesRemaining: remaining.get(ts.tid) ?? 0,
		});
	}
	// What the draft order does to the picks each CPU team holds.
	const userTids = g.get("spectator") ? [] : g.get("userTids");
	const draft = await timed("play through: draft stakes", () =>
		draftStakes(
			teams.map((t) => t.tid).filter((tid) => !userTids.includes(tid)),
		),
	);
	const worth = regularSeasonWinWorth({
		teams,
		numGamesPlayoffSeries: g.get("numGamesPlayoffSeries", "current"),
		playIn: g.get("playIn"),
		byConference: !!(g.get("playoffsByConf", "current") ?? true),
		playoffScale: outlookSettings.playoffScale,
		runWeight: runWeight(),
		doubt: strengthUncertainty(
			0,
			Math.min(1, games / Math.max(1, teams.length * g.get("numGames"))),
		),
		iterations: WORTH_ITERATIONS,
		seed: season * 1009 + games,
		draft,
	});
	worthCache = { key, games, worth };
	playThroughWatch.onWorth?.(worth, now.strengths);
	return worth;
};

// A run from the start of the playoffs, round after round against the kind
// of team still in it then, on a neutral floor.
const runFromStart = (
	now: LeagueNow,
	tid: number,
	base: number,
): SeriesAhead[] => {
	const rounds = g.get("numGamesPlayoffSeries", "current");
	const others = [...now.strengths.entries()]
		.filter(([t]) => t !== tid)
		.map(([, s]) => s)
		.sort((a, b) => b - a);
	return rounds.map((bestOf, r) => {
		// The others left in round r: about the best 2^(rounds - r) - 1.
		const left = others.slice(0, Math.max(1, 2 ** (rounds.length - r) - 1));
		const opponent = left.reduce((a, b) => a + b, 0) / left.length;
		return {
			need: Math.ceil(bestOf / 2),
			won: 0,
			lost: 0,
			winChance: (_k, gain) =>
				winChance(base + gain - opponent, outlookSettings.playoffScale),
			worth: runWeight() / rounds.length + (r === rounds.length - 1 ? 1 : 0),
		};
	});
};

// For a regular-season call whose games ahead reach the playoffs: what
// starting them with each count of days left is worth, him used as well as
// he can be then.
const playoffsFromStart = (
	now: LeagueNow,
	tid: number,
	base: number,
	player: HurtPlayer,
	reinjury: Reinjury,
) => {
	const series = runFromStart(now, tid, base);
	const best = new Float64Array(DMAX + 1).fill(-Infinity);
	for (let limit = 0; limit <= MAX_LIMIT; limit++) {
		const value = playoffRunValue({ limit, player, reinjury, series });
		for (let d = 0; d <= DMAX; d++) {
			best[d] = Math.max(best[d]!, value[d]!);
		}
	}
	return best;
};

const regularSeasonLimit = ({
	now,
	tid,
	p,
	player,
	reinjury,
	worth,
	schedule,
}: {
	now: LeagueNow;
	tid: number;
	p: Player;
	player: HurtPlayer;
	reinjury: Reinjury;
	worth: WinWorth | undefined;
	schedule: readonly { homeTid: number; awayTid: number }[];
}) => {
	if (!worth) {
		return NEVER;
	}
	const base = baseWithout(now, tid, p.pid);
	// The games ahead: each one's margin without him, and what winning it is
	// worth - more against a team racing it for a place.
	const margins: number[] = [];
	const weights: number[] = [];
	let left = 0;
	for (const game of schedule) {
		if (game.homeTid !== tid && game.awayTid !== tid) {
			continue;
		}
		left += 1;
		if (margins.length < HORIZON) {
			const home = game.homeTid === tid;
			const oppTid = home ? game.awayTid : game.homeTid;
			const opp = now.strengths.get(oppTid) ?? 0;
			margins.push(base - opp + (home ? 1 : -1) * HOME_COURT_POINTS);
			weights.push(worth.over.get(oppTid) ?? worth.win);
		}
	}
	if (weights.every((w) => w <= 0)) {
		return NEVER;
	}
	// Reaching the playoffs: what starting them with each count of days left
	// is worth, by the chance of being in them.
	const reachesPlayoffs = left <= HORIZON && worth.playoffs > 0.01;
	return gamesAheadLimit({
		days: p.injury.gamesRemaining,
		player,
		reinjury,
		margins,
		weights,
		after: reachesPlayoffs
			? {
					chance: worth.playoffs,
					value: playoffsFromStart(now, tid, base, player, reinjury),
				}
			: undefined,
	});
};

// The best limit over the games ahead (their margins without him and what
// winning each is worth) and, with `after`, what starting the postseason
// with each count of days left is worth, by the chance of being in it.
// Playing him hurt has to gain MIN_GAIN.
export const gamesAheadLimit = ({
	days,
	player,
	reinjury,
	margins,
	weights,
	gaps,
	after,
}: {
	days: number;
	player: HurtPlayer;
	reinjury: Reinjury;
	margins: readonly number[];
	weights: readonly number[];
	// Classic days after each game (regularSeasonWins).
	gaps?: readonly number[];
	after?: { chance: number; value: Float64Array };
}) => {
	const { limit, gain } = bestLimit((limit) => {
		const { wins, dist } = regularSeasonWins({
			days,
			limit,
			player,
			reinjury,
			margins,
			weights,
			gaps,
		});
		let value = wins;
		if (after) {
			let then = 0;
			for (let d = 0; d <= DMAX; d++) {
				then += dist[d]! * after.value[d]!;
			}
			value += after.chance * then;
		}
		return value;
	});
	return gain >= MIN_GAIN ? { limit, gain } : { limit: 0, gain };
};

// PLAYOFFS. Each team's chance of taking each series slot of the bracket
// from here, round by round (winners of slots 2j and 2j + 1 meet in slot j
// of the next round), the better seed at home for the larger half.
type Slot = Map<number, number>;

const seedOf = (t: PlayoffSeriesTeam) => t.seed;
const recordOf = (t: PlayoffSeriesTeam) =>
	t.regularSeason
		? (t.regularSeason.won + 1) /
			(t.regularSeason.won + t.regularSeason.lost + 2)
		: 0.5;

const playoffPicture = (
	playoffSeries: PlayoffSeries,
	strengths: Map<number, number>,
	byConf: number | false,
) => {
	const rounds = g.get("numGamesPlayoffSeries", "current");
	const r0 = playoffSeries.currentRound;
	const teamsById = new Map<number, PlayoffSeriesTeam>();
	for (const round of playoffSeries.series) {
		for (const s of round) {
			teamsById.set(s.home.tid, s.home);
			if (s.away) {
				teamsById.set(s.away.tid, s.away);
			}
		}
	}
	// Whether a has home court against b in round r.
	const homeFor = (a: number, b: number, r: number) => {
		const ta = teamsById.get(a);
		const tb = teamsById.get(b);
		if (!ta || !tb) {
			return true;
		}
		const teamsInRound = 2 ** (rounds.length - r);
		const acrossConfs = byConf !== false && teamsInRound <= byConf;
		if (!acrossConfs && seedOf(ta) !== seedOf(tb)) {
			return seedOf(ta) < seedOf(tb);
		}
		return recordOf(ta) >= recordOf(tb);
	};
	const gameChance = (a: number, b: number, r: number, k: number, gain = 0) => {
		const aHome = homeFor(a, b, r) === betterSeedHome(rounds[r]!, k);
		return winChance(
			(strengths.get(a) ?? 0) +
				gain -
				(strengths.get(b) ?? 0) +
				(aHome ? 1 : -1) * HOME_COURT_POINTS,
			outlookSettings.playoffScale,
		);
	};
	const slots: Slot[][] = [];
	slots[r0] = playoffSeries.series[r0]!.map((s) => {
		const need = helpers.numGamesToWinRound(r0);
		if (!s.away) {
			return new Map([[s.home.tid, 1]]);
		}
		const p = seriesChance(need, s.home.won, s.away.won, (k) =>
			gameChance(s.home.tid, s.away!.tid, r0, k),
		);
		return new Map([
			[s.home.tid, p],
			[s.away.tid, 1 - p],
		]);
	});
	for (let r = r0 + 1; r < rounds.length; r++) {
		const prev = slots[r - 1]!;
		const need = helpers.numGamesToWinRound(r);
		const out: Slot[] = [];
		for (let j = 0; j < prev.length; j += 2) {
			const a = prev[j]!;
			const b = prev[j + 1];
			if (!b) {
				out.push(a);
				continue;
			}
			const slot: Slot = new Map();
			for (const [x, y] of [
				[a, b],
				[b, a],
			] as const) {
				for (const [i, pi] of x) {
					let take = 0;
					for (const [jj, pj] of y) {
						take +=
							pj * seriesChance(need, 0, 0, (k) => gameChance(i, jj, r, k));
					}
					slot.set(i, (slot.get(i) ?? 0) + pi * take);
				}
			}
			out.push(slot);
		}
		slots[r] = out;
	}
	return { slots, gameChance };
};

const playoffLimit = ({
	now,
	tid,
	p,
	player,
	reinjury,
	playoffSeries,
	byConf,
}: {
	now: LeagueNow;
	tid: number;
	p: Player;
	player: HurtPlayer;
	reinjury: Reinjury;
	playoffSeries: PlayoffSeries;
	byConf: number | false;
}) => {
	const rounds = g.get("numGamesPlayoffSeries", "current");
	const r0 = playoffSeries.currentRound;
	// Him out, the team as it'll be: its strength in the picture.
	const base = baseWithout(now, tid, p.pid);
	const strengths = new Map(now.strengths);
	strengths.set(tid, base);
	const worthOf = (r: number) =>
		runWeight() / rounds.length + (r === rounds.length - 1 ? 1 : 0);

	const days = Math.min(DMAX, p.injury.gamesRemaining);
	const series: SeriesAhead[] = [];
	if (r0 < 0) {
		// The play-in: the game it must win to go on (a 7-8 game's loser gets
		// another, not counted), then a run from the start.
		const mine = (playoffSeries.playIns?.flat() ?? []).find(
			(s) => s.home.tid === tid || s.away.tid === tid,
		);
		if (!mine) {
			return NEVER;
		}
		const atHome = mine.home.tid === tid;
		const opp = strengths.get(atHome ? mine.away.tid : mine.home.tid) ?? 0;
		series.push(
			{
				need: 1,
				lose: 1,
				won: 0,
				lost: 0,
				winChance: (_k, gain) =>
					winChance(
						base + gain - opp + (atHome ? 1 : -1) * HOME_COURT_POINTS,
						outlookSettings.playoffScale,
					),
				worth: 0,
			},
			...runFromStart(now, tid, base),
		);
		return bestLimit(
			(limit) => playoffRunValue({ limit, player, reinjury, series })[days]!,
		);
	}

	const { slots, gameChance } = playoffPicture(
		playoffSeries,
		strengths,
		byConf,
	);
	const current = playoffSeries.series[r0]!;
	const j0 = current.findIndex(
		(s) => s.home.tid === tid || s.away?.tid === tid,
	);
	if (j0 < 0) {
		return NEVER;
	}
	const mine = current[j0]!;
	const need0 = helpers.numGamesToWinRound(r0);
	if (mine.away) {
		const home = mine.home.tid === tid;
		const won = home ? mine.home.won : mine.away.won;
		const lost = home ? mine.away.won : mine.home.won;
		const opp = home ? mine.away.tid : mine.home.tid;
		if (lost >= need0) {
			return NEVER;
		}
		series.push({
			need: need0,
			won,
			lost,
			winChance: (k, gain) => gameChance(tid, opp, r0, k, gain),
			worth: worthOf(r0),
		});
	}
	// Later rounds: against whoever takes the other side of the bracket, by
	// their chances of getting there.
	let j = j0;
	for (let r = r0 + 1; r < rounds.length; r++) {
		const sibling = slots[r - 1]![j ^ 1];
		j = Math.floor(j / 2);
		if (!sibling || sibling.size === 0) {
			// A bye.
			continue;
		}
		const opponents = [...sibling.entries()].filter(([o]) => o !== tid);
		const total = opponents.reduce((a, [, q]) => a + q, 0);
		const need = helpers.numGamesToWinRound(r);
		const round = r;
		series.push({
			need,
			won: 0,
			lost: 0,
			winChance: (k, gain) => {
				let chance = 0;
				for (const [o, q] of opponents) {
					chance += q * gameChance(tid, o, round, k, gain);
				}
				return total > 0 ? chance / total : 0.5;
			},
			worth: worthOf(r),
		});
	}
	if (series.length === 0) {
		return NEVER;
	}
	return bestLimit(
		(limit) => playoffRunValue({ limit, player, reinjury, series })[days]!,
	);
};

// The last plan made, so the same night isn't weighed twice (after its games
// and again before the next night's): the games played, every hurt man's
// team and days, and in the playoffs the bracket as drawn up. Only this
// device's memory - a phone that reloads, or another one that sims the next
// night, plans again - so a plan must already be the one for the games on the
// schedule when they're quoted: planned again from the same league, it comes
// out the same.
let plannedAt: string | undefined;

// What this device has planned, forgotten: as a phone that hasn't planned yet
// sees it (another league mate's, or this one after a reload). For tests.
export const forgetPlannedPlayThrough = () => {
	plannedAt = undefined;
};

// The games ahead change when a round, or the play-in's last games, are
// drawn up - with no game played and nobody hurt since the plan before.
const bracketDrawn = async (season: number) => {
	const playoffSeries = await idb.cache.playoffSeries.get(season);
	if (!playoffSeries) {
		return "";
	}
	const drawn = (s: { home: { tid: number }; away?: { tid: number } }) =>
		`${s.home.tid}-${s.away?.tid ?? ""}`;
	const playIns = (playoffSeries.playIns ?? []).flat().map(drawn).join(",");
	const round = (playoffSeries.series[playoffSeries.currentRound] ?? [])
		.map(drawn)
		.join(",");
	return `${playoffSeries.currentRound}/${playIns}/${round}`;
};

// Each CPU team's call for each of its hurt players, for the games ahead:
// on the device that makes the CPU's moves, saved with the team
// (getPlayThroughLimits reads it). Made as soon as the games are known - the
// season's schedule set, a playoff night drawn up (newPhase/finalize.ts,
// season/newSchedulePlayoffsDay.ts) - and after each night's games (play.ts),
// so the line every page quotes for a game reads the same calls the game is
// played with. Asked again before each night, it plans only what changed.
export const planPlayThrough = async () => {
	if (!smartVanillaOn() || !smartDecidesHere() || g.get("college")) {
		return;
	}
	const phase = g.get("phase");
	const playoffs = phase === PHASE.PLAYOFFS;
	if (
		!playoffs &&
		phase !== PHASE.REGULAR_SEASON &&
		phase !== PHASE.AFTER_TRADE_DEADLINE
	) {
		return;
	}
	const season = g.get("season");
	const playedGames = (await idb.cache.games.getAll()).length;
	const hurt = (
		await idb.cache.players.indexGetAll("playersByTid", [0, Infinity])
	)
		.filter((p) => p.injury.gamesRemaining > 0)
		.map((p) => `${p.pid}.${p.tid}.${p.injury.gamesRemaining}`)
		.join(",");
	const bracket = playoffs ? await bracketDrawn(season) : "";
	const key = `${g.get("lid")}:${season}:${phase}:${playedGames}:${hurt}:${bracket}`;
	if (plannedAt === key) {
		return;
	}
	plannedAt = key;
	await timed("play through", () => planNow(season, playoffs));
};

const planNow = async (season: number, playoffs: boolean) => {
	const teams = (await idb.cache.teams.getAll()).filter((t) => !t.disabled);
	const userTids = g.get("spectator") ? [] : g.get("userTids");
	const cpuTeams = teams.filter((t) => !userTids.includes(t.tid));
	const schedule = playoffs ? [] : await idb.cache.schedule.getAll();
	// Regular season: a team's games left, on average.
	const gamesLeft =
		(2 *
			schedule.filter((game) => game.homeTid >= 0 && game.awayTid >= 0)
				.length) /
		Math.max(1, teams.length);
	const now = await leagueNow(playoffs ? PLAYOFF_GAMES_AHEAD : gamesLeft);
	const reinjury = getReinjury();
	const hurtOn = (tid: number) =>
		now.players.get(tid)!.filter((p) => p.injury.gamesRemaining > 0);
	const anyHurt = cpuTeams.some((t) =>
		hurtOn(t.tid).some((p) => p.injury.gamesRemaining <= DMAX),
	);

	const worth =
		!playoffs && anyHurt
			? await timed("play through: win worth", () => winWorths(now))
			: undefined;
	const playoffSeries = playoffs
		? await idb.cache.playoffSeries.get(season)
		: undefined;
	const byConf: number | false =
		playoffSeries?.byConf ??
		(g.get("playoffsByConf", "current") === false ? false : 2);

	for (const t of cpuTeams) {
		const limits: Record<number, number> = {};
		for (const p of hurtOn(t.tid)) {
			if (p.injury.gamesRemaining > DMAX) {
				limits[p.pid] = 0;
				continue;
			}
			const player = hurtPlayer(p, teammatesOf(now, t.tid, p.pid), season);
			// Never better than the man behind him hurt: no call to make.
			const call = player.gain.slice(1).every((x) => x <= 0)
				? NEVER
				: playoffs
					? playoffSeries
						? playoffLimit({
								now,
								tid: t.tid,
								p,
								player,
								reinjury,
								playoffSeries,
								byConf,
							})
						: NEVER
					: regularSeasonLimit({
							now,
							tid: t.tid,
							p,
							player,
							reinjury,
							worth: worth?.get(t.tid),
							schedule,
						});
			limits[p.pid] = call.limit;
			playThroughWatch.onCall?.({
				tid: t.tid,
				pid: p.pid,
				days: p.injury.gamesRemaining,
				...call,
				player,
			});
		}
		const plan: PlayThroughPlan = { season, playoffs, limits };
		if (JSON.stringify(plan) !== JSON.stringify(t.playThroughPlan)) {
			t.playThroughPlan = plan;
			await idb.cache.teams.put(t);
		}
	}
};
