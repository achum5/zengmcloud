import {
	COLA_ALPHA,
	COLA_NUM_LOTTERY_PICKS,
	COLA_OPT_OUT_PENALTY,
	PHASE,
	PLAYER,
} from "../../../common/constants.ts";
import type {
	DailyProgYear,
	DraftPick,
	MinimalPlayerRatings,
	Player,
	Team,
} from "../../../common/types.ts";
import { MOOD_SLOPE } from "../../../common/tradeMood.ts";
import { last } from "../../../common/utils.ts";
import { idb } from "../../db/index.ts";
import { g, helpers } from "../../util/index.ts";
import { getPayrollSeason } from "../../util/getPayrollSeason.ts";
import { smartVanillaOn } from "./isOn.ts";
import { defaultGameAttributes } from "../../../common/defaultGameAttributes.ts";
import {
	marketSalaries,
	marketSalariesRead,
	pickSalaries,
	shareThatBuys,
	signingsWith,
	winpThatBuys,
	BOUGHT_ONE,
	BOUGHT_TWO,
	boughtAt,
	boughtWithRoom,
} from "./payroll.ts";
import { pickPlayer } from "./pickValue.ts";
import {
	moodShiftFromTrading,
	shiftRetention,
	tradeMoodScale,
	type TradedAway,
} from "./tradePenalty.ts";
import {
	BOOM_SHARE,
	projectRatings,
	type RatingsProjection,
} from "./projection.ts";
import classicDaysLeft from "../game/classicDaysLeft.ts";
import { DAILY_KEYS, projectedAt } from "../player/dailyProgs.ts";
import {
	playoffsMiddleStep,
	regularSeasonEndStep,
} from "../player/dailyProgsLeague.ts";
import getNumPlayoffTeams from "../season/getNumPlayoffTeams.ts";
import {
	GAME_SIGMA,
	normalCdf,
	simulateSeason,
	winProbability,
} from "./seasonSim.ts";
import { fitLogistic } from "./logistic.ts";
import {
	clearMarketView,
	offerSettings,
	stayChance,
	willingChance,
} from "./offers.ts";
import { buildDeadlineView, type DeadlineView } from "./timing.ts";
import {
	moodNow,
	willingnessOn,
	type MoodNow,
	type SeasonsAhead,
} from "./resignForecast.ts";
import {
	PlayedAs,
	PlayedLine,
	PlaysLike,
	pointsOfPlayed,
	HOME_COURT_POINTS,
	lineSynergy,
	SLOT_MINUTES,
	lineMeasures,
	playerLine,
	REPLACEMENT_OVR,
	typicalRatings,
	typicalSynergy,
	TYPICAL_FORWARD,
	TYPICAL_GUARD,
	valueOverReplacement,
	type PlayerLine,
	type StrengthPlayer,
	type ValueRatings,
} from "./strength.ts";
import getRookieContractLength from "../draft/getRookieContractLength.ts";
import { getSlotPickProbsCached } from "../team/pickProbsCache.ts";
import {
	DRAFT_LOTTERY_FACTORS,
	getNumColaLotteryTeams,
	PLAYOFF_FACTORS,
} from "../draft/cola.ts";
import { getNumTieredFinalFour } from "../draft/tiered.ts";
import {
	getTieredChances,
	TIERED_BONUS_PER_DRY_YEAR,
	TIERED_NUM_TO_PICK,
} from "../../../common/tieredLottery.ts";
import { getDraftLotteryProbs } from "../draft/draftLottery.ts";
import { amountOf, contractOf, lastSeasonOf } from "./contractOf.ts";
import { contractToSummary, getOwedContracts } from "../contract/index.ts";

// WHERE EVERY TEAM IS HEADED, season by season: each roster projected forward
// with the game's own development, its draft picks turned into the players
// they are expected to become, everything turned into a strength, and every
// season played out to see what that strength is worth. This is the yardstick
// every decision is measured against - a move is good for a team when it
// raises the chances this says it has.

// How many seasons ahead, after this one: long enough to see a prospect
// through his prime and a pick seven drafts away onto the floor.
export const OUTLOOK_YEARS = 10;

// Each season out counts this much of the one before (owner's call,
// 2026-11-19: a title five years away is worth about 77% of one now, 0.95 a
// season). At 0.9 (59%) a first, which pays off four to eight seasons on, was
// worth half as much to a GM as what it turns into, and contenders spent
// firsts on players who barely moved them: League 30's Lakers two for Sam
// Merrill, a 54, and Houston two for Luke Kennard, a 51. A first is for a
// real step toward a title this season or next.
export const PATIENCE = 0.95;

// A deep run only breaks ties between moves that leave title chances the same
// - unless the league's CPU teams have ambition (outlookSettings.
// vanillaAmbition).
const PLAYOFF_TIEBREAK = 0.01;
const playoffWeightOf = (outlook: Pick<LeagueOutlook, "ambition">) =>
	outlook.ambition ?? PLAYOFF_TIEBREAK;

// Projections: enough simulated careers to average out a player's luck - more
// for a player this young or younger (outlookSettings.youngCareers).
const PROJECTION_SAMPLES = 24;
const YOUNG_AGE = 22;
const samplesFor = (age: number) =>
	age <= YOUNG_AGE
		? Math.max(PROJECTION_SAMPLES, outlookSettings.youngCareers)
		: PROJECTION_SAMPLES;

// Seasons played out per year of the outlook. The far future is a blur
// anyway, so it gets fewer.
const iterationsFor = (y: number, iterations: number) =>
	y <= 2 ? iterations : Math.ceil(iterations / 3);

// The chance a player retires when the season ends, by the game's own rule
// (player.shouldRetire, basketball): nobody under 34 who is on a roster, and
// after that the older and the less valuable, the likelier - his win shares
// that season, or what his value says they should be if more. Win shares are
// not projected, so this reads them off value alone, and a player who beats
// his value retires a little later than this says. `value` and `ovr` are his
// that season, `maxOvr` the best he has been.
export const retireChance = (
	age: number,
	value: number,
	ovr: number,
	maxOvr: number,
) => {
	const forceRetireAge = g.get("forceRetireAge");
	if (forceRetireAge >= g.get("draftAges")[1] && age >= forceRetireAge) {
		return 1;
	}
	if (age < g.get("minRetireAge") || age <= 33) {
		return 0;
	}
	const pot = 1.1 * value;
	const estWS = (Math.max(pot, 37) - 37) ** 2 / 85.017;
	const logit =
		-1.4134 + (Math.max(age, 18) - 18) ** 2 / 175.19 - 0.971 * estWS;
	const byValue = 1 / (1 + Math.exp(-logit));
	// Aging stars well past their best.
	const fraction = maxOvr > 0 ? ovr / maxOvr : 1;
	const pastBest = fraction < 0.7 ? Math.min(1, 0.2 + (0.7 - fraction)) : 0;
	return byValue + (1 - byValue) * pastBest;
};

// A player's chance of re-signing when his contract runs out is his chance of
// taking his asking price from the team he would be re-signing with, against
// testing the market, as he chooses in the offer market (offers.ts) - so a
// player traded for is priced on how he would feel about his new team. Worked
// out once per outlook and kept here; this is only for a player nobody asked
// about.
const UNKNOWN_RETENTION = 0.5;

export type Curve = { a: number; b: number };

export type TeamOutlook = {
	tid: number;
	// Points per game against an average team, each season.
	strength: number[];
	title: number[];
	playoffs: number[];
};

export type LeagueOutlook = {
	season: number;
	// 1 in the offseason: "this season" is the one about to start.
	offset: number;
	// Games each team has left this season (the whole schedule once it is
	// over).
	remaining: Map<number, number>;
	numTeams: number;
	numRounds: number;
	// The last draft whose picks exist; later drafts' picks are assumed to
	// stay with their teams.
	lastPickSeason: number;
	// Where each team's own pick is expected to land in each season's draft,
	// 0 for the first, from its roster alone - counted smoothly (softPlace).
	// With the lottery (outlookSettings.lottery), where it finishes: the
	// order teams go into the draft in, the worst first.
	draftPlace: Map<number, number[]>;
	// With rankedFinish: where each team is expected to go into each draft
	// (expectedPlace), by draft and team - every team's, as the league
	// stands, for any deal's picks to be ranked against.
	rankField?: Map<number, Map<number, number>>;
	// The chance of each pick in a round from each place teams go into the
	// draft in, by round (the game's own lottery odds): with the lottery.
	slotPicks?: readonly (readonly (readonly number[])[])[];
	// In the offseason before this season's lottery: where each team
	// finished, for its pick in it.
	finalPlace?: Map<number, number>;
	// The share of its games each team is expected to win each season, on its
	// roster as it stands, against the league's, drifting back toward the
	// middle seasons out - what its room buys in free agency goes by it
	// (payroll.ts).
	winShare?: Map<number, number[]>;
	// COLA (draftType "cola", with the lottery): the first few picks are
	// drawn among the teams outside the last three playoff rounds, each by
	// the points it has built up, and the rest go by record. A team's own pick
	// is in the draw only while it holds it.
	cola?: {
		points: Map<number, number>;
		meanPoints: number;
		// Points each team adds this season, not yet counted.
		addNow: boolean;
		numLottery: number;
		numPicks: number;
		alpha: number;
		// Where a pick lands from each finish, by its team's share of points.
		matrices: Map<number, number[][]>;
		// Each team's share of points toward each draft's draw, as its path
		// there would leave them (colaPaths): by team, then by draft.
		path?: Map<number, Map<number, number>>;
		// What the path was worked out from, to work it out again for a
		// team sitting out a draw (colaOptOut.ts).
		pathFrom?: Omit<Parameters<typeof colaPaths>[0], "cola" | "optOut">;
	};
	// Tiered (draftType "tiered", with the lottery): the first few picks are
	// drawn among the teams outside the conference finals, each by its tier's
	// balls - by record - times its bonus, and the rest go by record.
	tiered?: TieredOutlook;
	// What draftPlace ranks each team by, each season: its strength on its
	// roster alone, and this season, once games are played, the wins it is
	// heading for - with the wins banked and the average strength those come
	// from, and rosters' strengths as priced now (placesAfter).
	placeKeys: Map<number, { points: number[]; keys: number[] }>;
	placeNow?: { won: Map<number, number>; meanNow: number };
	placeBase: Map<string, number[]>;
	// Money each team owes players it has released, and until when.
	deadMoney: Map<number, { amount: number; exp: number }[]>;
	// The first season whose free agency is still to come or under way: from
	// then on, teams refill with their cap room (payroll.ts).
	firstRefillSeason: number;
	// Season lines worked out lately.
	lines: SeasonLines;
	// The same for picks (pickLineAt); null for a pick worth nothing.
	pickLines: Map<string, PickAt | null>;
	// Each pick's line every season of the outlook, as pickLineAt has it, and
	// each team's picks in the drafts beyond the last that exists.
	pickYears: WeakMap<PickLike, PickYears>;
	futurePicks: Map<number, FuturePickAt[][]>;
	// Chance each player re-signs with each team, by retentionKey.
	retention: Map<string, number>;
	// And his chance of taking its offer at his asking price, which that was
	// worked out from (ensureRetention).
	stays?: Map<string, number>;
	// On vanilla's rules (retentionAtExpiry): his mood toward the team now, by
	// retentionKey, the season of the outlook his contract runs out in, and
	// the seasons with it he adds by then - and each team's seasons ahead as
	// it stands (basePoints), which his mood then is forecast from
	// (resignForecast.ts).
	moods?: Map<string, { mood: MoodNow; e: number; added: number }>;
	ahead?: Map<number, SeasonsAhead>;
	// Each team's share of games won in its last two seasons played, older
	// first, and the share that makes the playoffs, about: as far above the
	// middle of the last season's shares as the share of teams that miss
	// them puts it, by their spread.
	pastWinp?: Map<number, readonly [number, number]>;
	playoffLine?: number;
	// Each team's roster points each season as it stands, its hype now and
	// its record so far this season: what a move's change in its record is
	// measured against (losingShifts).
	basePoints?: Map<number, number[]>;
	hype?: Map<number, number>;
	records?: Map<number, { won: number; lost: number }>;
	teams: Map<number, TeamOutlook>;
	// Roster points of the average team each season, so a hypothetical roster
	// can be put on the same scale.
	meanPoints: number[];
	// WHO A TEAM ADDS ON ITS WAY. For each season a team builds toward
	// (outlookSettings.buildToward) and is behind an even share of the title
	// on its own roster: the players it will have added by then to get there
	// (buildersOf). What it holds is played with them, so a player counts for
	// what he adds to the team it means to be - a role player for little more
	// than the role player it would have had anyway, a star for nearly all of
	// him.
	building?: Map<number, (readonly SeasonLine[] | undefined)[]>;
	// For the arena's version-against-version leagues: how much higher the
	// average team's points are each season at the other injuryRisk, for the
	// teams set to it.
	injuryShift?: number[];
	titleCurves: Curve[];
	// Making the playoffs - or, with ambition, how far a team goes in them.
	playoffCurves: Curve[];
	// What a deep run counts for beside a title (outlookSettings.
	// vanillaAmbition), with the smart CPU on vanilla's rules; otherwise the
	// playoffs only break ties.
	ambition?: number;
	// For the arena's version-against-version leagues: the same curves at the
	// other measuredUncertainty, for the teams set to it.
	otherCurves?: { title: Curve[]; playoff: Curve[] };
	// Each team's own curves (outlookSettings.ownCurves): its chances as its
	// own strength moves, everyone else as they are.
	ownCurves?: Map<number, { title: Curve[]; playoff: Curve[] }>;
	// To work the race out again as rosters change (raceAgain): each team's
	// points each season, and the roster they are for; and those it was last
	// worked out with.
	race?: {
		points: Map<number, number[]>;
		ranOn: Map<number, number[]>;
		rosters: Map<number, string>;
		pointsOf: (
			tid: number,
			players: readonly Player[],
			picks: readonly DraftPick[],
		) => number[];
		run: (
			points: ReadonlyMap<number, number[]>,
		) => Pick<
			LeagueOutlook,
			"teams" | "titleCurves" | "playoffCurves" | "otherCurves" | "ownCurves"
		> & { finishes: Map<number, number[][]> };
	};
	// Share of this season's games played, 0 in the offseason.
	progress: number;
	// For weighing a deal now against waiting, until the trade deadline passes.
	deadline?: DeadlineView;
	// What each team's record so far is worth to its title chances this
	// season, in points of strength (outlookSettings.recordOdds). Empty when
	// off or out of season.
	recordEdge: Map<number, number>;
	// How much better than its read each team has played this season, in
	// points of strength, part of its strength this season (resultsEdges).
	// Empty when off or out of season.
	resultsEdge?: Map<number, number>;
	// From the draft lottery to the end of the draft: the class, so the
	// draft's picks are priced by who would go there (classPickAt).
	classBoard?: ClassBoard;
	// The classes of the drafts still to come that are already in the league,
	// by draft (knownClassFor).
	knownClasses?: Map<number, KnownClass>;
	// Before the trade deadline: how much this season's title chances follow
	// playoff strength rather than regular-season strength, 0 to 1 (from the
	// deadline view's fit), and the playoff games a team plays (teamPoints).
	playoffWeight?: number;
	playoffGames?: number;
};

// What a team wants a prospect for: all of its goal, or only what he does for
// it this season and next ("now"), or after ("later").
export type WantedFor = "goal" | "now" | "later";
export type ClassBoard = {
	// Bumped whenever it changes, for what is remembered from it.
	version: number;
	season: number;
	// The prospects still there, best first by what each is generally worth.
	prospects: Player[];
	// What each of them would do for a team, in titles, where the smart CPU
	// reads it (smartCpu/worth.ts wantOf): whom its picks are for.
	wants?: (tid: number, p: Player, by?: WantedFor) => number | undefined;
	// The draft's picks still to be made, in order, as "round:pick".
	order: string[];
	// Where each of them is in the order.
	places: Map<string, number>;
};

// How far a team's true strength may be from our read of it, in points a game,
// outlook year y: surer once games have been played, less sure the further out
// it reaches. `progress` is the share of the season played, for this season.
export const strengthUncertainty = (
	y: number,
	progress: number,
	measured = outlookSettings.measuredUncertainty,
) =>
	measured
		? measuredStrengthUncertainty(y, progress)
		: Math.sqrt((1.5 + 2 * (1 - progress)) ** 2 + (1.6 * y) ** 2);

// As measured in arena leagues (3 leagues x 5 seasons, every team at every
// outlook): how far a team's points a game, the regular season through,
// landed from the outlook's read of it, less the games' own luck in that.
// This season 1.5 points from its start (the first slice's guess was 3.5:
// favourites given 15-30% won 28% of the time, those given over 30% 57%);
// seasons out, a spread growing as a random walk does, MEASURED_PER_SEASON
// in variance a season - 3.6, 4.9 and 6.0 points one, two and three out,
// about the first slice's there.
const MEASURED_NOW = 1.5;
const MEASURED_PER_SEASON = 11;
export const measuredStrengthUncertainty = (y: number, progress: number) =>
	Math.sqrt(
		(MEASURED_NOW * (1 - 0.25 * progress)) ** 2 + MEASURED_PER_SEASON * y,
	);

// The season outlook year y is about.
export const outlookSeason = (
	outlook: Pick<LeagueOutlook, "season" | "offset">,
	y: number,
) => outlook.season + outlook.offset + y;

// Kept for the season they were made in, and dropped once it has passed. By
// player: while his year of daily progs goes on, only for where it is now.
const projections = new Map<
	number,
	{ year: string; byKey: Map<string, RatingsProjection> }
>();
let projectionsKey = "";

const seedFor = (pid: number, season: number) =>
	(pid * 2_654_435_761 + season * 40_503) % 2_147_483_647;

// The parts of a player's line that average over simulated careers.
export const lineMeasure = (ratings: MinimalPlayerRatings) =>
	// Where his ratings put him then, not where he plays now.
	lineMeasures(ratings as unknown as ValueRatings);

// His year of daily progs, if it's still going on and read so
// (outlookSettings.dailyYears).
const openYearOf = (p: Player) =>
	outlookSettings.dailyYears && p.dailyProgs?.season === last(p.ratings).season
		? p.dailyProgs
		: undefined;

export const projectPlayer = (p: Player, season: number) => {
	// Players of another league share pids.
	const forKey = `${g.get("lid")}:${season}`;
	if (forKey !== projectionsKey) {
		projections.clear();
		projectionsKey = forKey;
	}
	const r = last(p.ratings);
	// His year of daily progs, if it's still going on: the projection
	// finishes it first (outlookSettings.dailyYears). It moves on every sim
	// day, and what was kept for yesterday's goes.
	const year = openYearOf(p);
	const yearKey = year ? `${year.step}:${year.dice}` : "";
	let kept = projections.get(p.pid);
	if (!kept || kept.year !== yearKey) {
		kept = { year: yearKey, byKey: new Map() };
		projections.set(p.pid, kept);
	}
	// The fuzz too: a human's read of the player (proposals.ts) is projected
	// from the ratings he sees, which can rate the same.
	const key = `${season}:${r.season}:${r.ovr}:${r.pot}:${r.fuzz}`;
	let projection = kept.byKey.get(key);
	if (!projection) {
		projection = projectRatings({
			ratings: r,
			age: season - p.born.year,
			years: OUTLOOK_YEARS + 1,
			samples: samplesFor(season - p.born.year),
			seed: seedFor(p.pid, season),
			measure: lineMeasure,
			dailyYear: year,
		});
		kept.byKey.set(key, projection);
	}
	return projection;
};

// HOW MUCH OF A PLAYER IS STILL TO COME: of what he is expected to be over a
// replacement at his best, the share he isn't yet. None of a man in his prime
// or past it, all of a prospect nobody would play today.
export const stillToCome = (p: Player) => {
	const projection = projectPlayer(p, g.get("season"));
	let share = comingOf.get(projection);
	if (share === undefined) {
		const [now, ...ahead] = projection.measures.map(([roleFree, offense]) =>
			Math.max(
				0,
				valueOverReplacement({ roleFree: roleFree!, offense: offense! }),
			),
		);
		const best = Math.max(...ahead);
		share = best > now! ? 1 - now! / best : 0;
		comingOf.set(projection, share);
	}
	return share;
};
const comingOf = new WeakMap<RatingsProjection, number>();

// What a player plays like the rest of this season with his year of daily
// progs going on (outlookSettings.dailySeason): the regular season left as he
// is at its middle, the playoffs as he is by then (none apart once the
// regular season is over). Kept beside his year for where it is now - every
// roster a deal is priced with asks again.
const restOfSeason = new WeakMap<
	DailyProgYear,
	{ key: string; rest: PlayerLine; playoffs?: PlayerLine }
>();
const restOfSeasonLines = (year: DailyProgYear, r: MinimalPlayerRatings) => {
	const key = `${year.step}:${year.dice}:${DAILY_KEYS.map((k) => (r as any)[k]).join(",")}:${r.pos}`;
	let kept = restOfSeason.get(year);
	if (kept?.key !== key) {
		const seasonEndStep = regularSeasonEndStep(year);
		const playoffStep = Math.max(year.step, playoffsMiddleStep(year));
		const restStep =
			year.step < seasonEndStep ? (year.step + seasonEndStep) / 2 : playoffStep;
		const lineAt = (step: number) =>
			playerLine(projectedAt(year, r, step) as unknown as ValueRatings, r.pos);
		kept = {
			key,
			rest: lineAt(restStep),
			playoffs: restStep === playoffStep ? undefined : lineAt(playoffStep),
		};
		restOfSeason.set(year, kept);
	}
	return kept;
};

// The share of season `index` (1 the next) that a player hurt now misses.
// What is left of this season comes off first (offset 0: in season, where
// `gamesRemaining` are left; in the offseason that has happened), then each
// offseason heals a season's worth of games (newPhaseBeforeDraft) and each
// season played takes off its games. Before this, an injury counted only in
// this season: in free agency, where every season priced is a later one, a
// player out 194 more games was priced as fully fit (League 5: GSW gave a
// torn-ACL Arenas $32.4M through 2039 on day 1; he played 26 games for it).
export const injuredShare = (
	out: number,
	index: number,
	offset: number,
	gamesRemaining: number,
) => {
	if (out <= 0 || index <= 0) {
		return 0;
	}
	const numGames = Math.max(1, g.get("numGames"));
	const heal = defaultGameAttributes.numGames[0]!.value;
	let left = out;
	if (offset === 0) {
		left = Math.max(0, left - gamesRemaining - heal);
	}
	for (let k = 1; k < index && left > 0; k++) {
		left = Math.max(0, left - numGames - heal);
	}
	return Math.min(1, left / numGames);
};

// The playoff games a team plays, about: three quarters of the most a run
// could last.
const playoffGamesNow = () =>
	Math.round(
		0.75 *
			g
				.get("numGamesPlayoffSeries", "current")
				.reduce((a: number, x: number) => a + x, 0),
	);

// One player's line for a season of the outlook: what he plays like, and how
// much of that season we expect to have him.
const computeSeasonLine = (
	p: Player,
	season: number,
	offset: number,
	y: number,
	gamesRemaining: number,
	retention: number,
	boom = false,
): SeasonLine => {
	const index = y + offset;
	if (index === 0) {
		const r = last(p.ratings);
		const out = p.injury.gamesRemaining;
		// In the playoffs no regular season games are left: what he misses of
		// them - not, as before, all of them for a game out.
		const horizon =
			gamesRemaining > 0 || g.get("phase") !== PHASE.PLAYOFFS
				? gamesRemaining
				: playoffGamesNow();
		const availability =
			out <= 0 ? 1 : 1 - Math.min(1, out / Math.max(1, horizon));
		// With his year of daily progs going on, the rest of this season isn't
		// played at today's ratings: the regular season left is played as he
		// is at its middle, and the playoffs as he is by then.
		const year = outlookSettings.dailySeason ? openYearOf(p) : undefined;
		if (year) {
			const { rest, playoffs } = restOfSeasonLines(year, r);
			const line: SeasonLine = {
				...rest,
				valueNoPot: p.valueNoPot,
				availability,
				age: season - p.born.year,
			};
			if (playoffs) {
				line.playoffs = playoffs;
			}
			return line;
		}
		return {
			...playerLine(r as unknown as ValueRatings, r.pos),
			valueNoPot: p.valueNoPot,
			availability,
			age: season - p.born.year,
		};
	}
	const projection = projectPlayer(p, season);
	const age = season - p.born.year;
	// Hurt now and out past this season: the seasons it still covers.
	let availability =
		1 - injuredShare(p.injury.gamesRemaining, index, offset, gamesRemaining);
	// Every retirement check between now and then: one as each season ends,
	// this season's too unless it is already behind us (the offseason).
	let maxOvr = Math.max(...p.ratings.map((row) => row.ovr));
	for (let c = offset; c < index; c++) {
		const ovr = projection.ovr[c]!;
		maxOvr = Math.max(maxOvr, ovr);
		availability *=
			1 -
			retireChance(age + c, p.value + ovr - projection.ovr[0]!, ovr, maxOvr);
	}
	if (lastSeasonOf(p) < season + index) {
		availability *= retention;
	}
	const line = lineFromProjection(projection, index, availability, boom);
	line.age = age + index;
	for (const half of line.halves ?? []) {
		half.age = age + index;
	}
	return line;
};

// A projected player's line `index` seasons on, here this share of it.
const lineFromProjection = (
	projection: RatingsProjection,
	index: number,
	availability: number,
	boom = false,
): SeasonLine => {
	const [roleFree, offense, usage, guard, forward] =
		projection.measures[index]!;
	// One synergy per projected season, shared by all his lines for it, so a
	// lineup is recognised as the same whatever his re-signing odds.
	let synergies = projectedSynergy.get(projection);
	if (!synergies) {
		synergies = [];
		projectedSynergy.set(projection, synergies);
	}
	const synergy = (synergies[index] ??= lineSynergy({
		...(projection.ratings[index] as unknown as ValueRatings),
		ovr: projection.ovr[index]!,
	}));
	const line: SeasonLine = {
		roleFree: roleFree!,
		offense: offense!,
		usage: usage!,
		synergy,
		guard: guard!,
		forward: forward!,
		valueNoPot: projection.ovr[index]!,
		availability,
	};
	// The worse and better half - or with boom, the rest and the best quarter.
	const halves = (boom ? projection.boom : projection.halves)[index];
	const shares = boom ? [1 - BOOM_SHARE, BOOM_SHARE] : [0.5, 0.5];
	if (
		(outlookSettings.upside || teamOutlookSettings.size > 0) &&
		halves &&
		halves.ovr[1] - halves.ovr[0] >= UPSIDE_SPLIT
	) {
		const synergyCache = boom ? projectedBoomSynergy : projectedHalfSynergy;
		let halfSynergies = synergyCache.get(projection);
		if (!halfSynergies) {
			halfSynergies = [];
			synergyCache.set(projection, halfSynergies);
		}
		const pair = (halfSynergies[index] ??= [0, 1].map((k) =>
			lineSynergy({
				...(halves.ratings[k] as unknown as ValueRatings),
				ovr: halves.ovr[k]!,
			}),
		));
		line.halves = [0, 1].map((k) => {
			const [roleFree, offense, usage, guard, forward] = halves.measures[k]!;
			return {
				roleFree: roleFree!,
				offense: offense!,
				usage: usage!,
				synergy: pair[k]!,
				guard: guard!,
				forward: forward!,
				valueNoPot: halves.ovr[k]!,
				availability: availability * shares[k]!,
			};
		});
	}
	return line;
};

// A season of a player's: what he plays like and how likely he is to be
// there - and where his future is uncertain enough, the same for the worse
// and better half of his careers, each half as likely, for the roster to
// play as it would play them (outlookSettings.upside).
export type SeasonLine = StrengthPlayer & {
	availability: number;
	halves?: (StrengthPlayer & { availability: number })[];
	// This season's, with his year of daily progs going on: what he'll play
	// like in its playoffs, where the line is the regular season left
	// (outlookSettings.dailySeason).
	playoffs?: PlayerLine;
};

// The gap between the halves' overalls below which a player is played as one.
const UPSIDE_SPLIT = 4;

// Whether a roster's points count injuries yet to come: by the team's own
// setting when it prices its moves, by the league's (injuryView) where teams
// are set against each other - where they finish, the league's average.
const INJURY_MODES = ["off", "flat", "minutes", "age"] as const;
type InjuryMode = (typeof INJURY_MODES)[number];
const injuryModeOf = (settings: {
	injuryRisk: boolean;
	injuryByMinutes: boolean;
	injuryByAge: boolean;
}): InjuryMode =>
	!settings.injuryRisk
		? "off"
		: settings.injuryByMinutes
			? "minutes"
			: settings.injuryByAge
				? "age"
				: "flat";
const leagueInjuryMode = () => injuryModeOf(outlookSettings);
const teamInjuryMode = (tid: number) =>
	injuryModeOf({
		injuryRisk: outlookSettingFor(tid, "injuryRisk"),
		injuryByMinutes: outlookSettingFor(tid, "injuryByMinutes"),
		injuryByAge: outlookSettingFor(tid, "injuryByAge"),
	});
// Each player there for INJURY_SHARE fewer of his games at 26, more for
// every year older and fewer for every year younger (injuryByAge).
const byAge = (p: { age?: number }) =>
	1 - INJURY_SHARE * INJURY_AGE_RATE ** ((p.age ?? 26) - 26);
// Each place in the pecking order there for its share of games fewer, by its
// minutes (injuryByMinutes).
let byMinutes: number[] | undefined;
const minutesFactors = () =>
	(byMinutes ??= SLOT_MINUTES.map((m) => 1 - INJURY_PER_MINUTES * m));
let injuryView: InjuryMode | undefined;
const injuryFactor = (mode: InjuryMode) =>
	mode === "off"
		? 1
		: mode === "flat"
			? 1 - INJURY_SHARE
			: mode === "age"
				? byAge
				: minutesFactors();
const withInjuryView = <T>(view: InjuryMode, work: () => T) => {
	const was = injuryView;
	injuryView = view;
	try {
		return work();
	} finally {
		injuryView = was;
	}
};

// How much higher the average team's points are for this team, at its own
// injuryRisk, than the league's (injuryShift).
const injuryShiftFor = (
	outlook: Pick<LeagueOutlook, "injuryShift">,
	tid: number,
	y: number,
) =>
	outlook.injuryShift && teamInjuryMode(tid) !== leagueInjuryMode()
		? (outlook.injuryShift[y] ?? 0)
		: 0;

// Worse than a minimum free agent.
const belowReplacement = (line: SeasonLine) => valueOverReplacement(line) < 0;

// A player past his contract, as his team would have him: not re-signed if
// worse than a minimum free agent the first season it may let him go
// (wantedOnly), and gone from then on - each half on its own, where his line
// has them: by then the team knows which he turned out to be. Without, the
// team paid a scrub's market salary for years, re-signed at the odds a player
// who would take its offer stays.
type Gone = "none" | "whole" | "worse" | "better";
const goneOf = (line: SeasonLine): Gone => {
	if (!(line.availability > 0)) {
		return "none";
	}
	if (line.halves) {
		const [worse, better] = line.halves.map(belowReplacement);
		return better ? "whole" : worse ? "worse" : "none";
	}
	return belowReplacement(line) ? "whole" : "none";
};
const keptLines = {
	whole: new WeakMap<SeasonLine, SeasonLine>(),
	worse: new WeakMap<SeasonLine, SeasonLine>(),
	better: new WeakMap<SeasonLine, SeasonLine>(),
};
const withoutGone = (line: SeasonLine, gone: Gone) => {
	if (gone === "none" || !(line.availability > 0)) {
		return line;
	}
	let kept = keptLines[gone].get(line);
	if (!kept) {
		if (gone === "whole" || !line.halves) {
			kept =
				gone === "whole"
					? { ...line, availability: 0, halves: undefined }
					: line;
		} else {
			const k = gone === "worse" ? 1 : 0;
			const left = line.halves[k]!;
			kept = {
				...line,
				halves: line.halves.map((half, j) =>
					j === k ? half : { ...half, availability: 0 },
				),
				availability: left.availability,
				valueNoPot: left.valueNoPot,
			};
		}
		keptLines[gone].set(line, kept);
	}
	return kept;
};

// HOW A TEAM PLAYS A ROSTER'S LINES: each split player as his two halves
// (`upside`) - and, by wantedOnly, without those (or the halves) worse than a
// minimum free agent, whose places one takes.
const howPlayed = (tid: number) =>
	(outlookSettingFor(tid, "upside") ? 1 : 0) +
	(outlookSettingFor(tid, "wantedOnly") ? 2 : 0);

// A line so played, unless nobody is there or his place goes to a minimum free
// agent (belowReplacement).
const playedLine = (
	x: StrengthPlayer & { availability: number },
	how: number,
	like?: PlaysLike,
) =>
	x.availability > 0 && !(how & 2 && belowReplacement(x))
		? new PlayedLine(like ?? new PlaysLike(x), x.availability)
		: undefined;

// A roster's line so played, worked out once: the same few thousand are in
// all of the hundreds of thousands of rosters a market moment prices.
class RosterLine extends PlayedAs {
	readonly how: number;
	// Whether it is two halves, each its own.
	readonly split: boolean;
	// The line itself, worked out if asked for: what it was made from.
	private made: SeasonLine | undefined;
	private readonly from: RosterLine | PastContract | undefined;
	private readonly at: number | undefined;
	// Without him, or his first or second half (withoutOption), and as he'll be
	// in this season's playoffs, once asked for.
	private withoutWhole: RosterLine | undefined;
	private withoutOne: RosterLine | undefined;
	private withoutTwo: RosterLine | undefined;
	private playoffs: { back: number; line: RosterLine } | undefined;

	constructor(
		one: PlayedLine | undefined,
		two: PlayedLine | undefined,
		how: number,
		split: boolean,
		made: SeasonLine | undefined,
		from?: RosterLine | PastContract,
		// Without which half of that roster's line, or at which chance that he is
		// there.
		at?: number,
	) {
		super(one, two);
		this.how = how;
		this.split = split;
		this.made = made;
		this.from = from;
		this.at = at;
	}

	static of(line: SeasonLine, how: number) {
		const halves = how & 1 ? line.halves : undefined;
		return halves
			? new RosterLine(
					playedLine(halves[0]!, how),
					playedLine(halves[1]!, how),
					how,
					true,
					line,
				)
			: new RosterLine(playedLine(line, how), undefined, how, false, line);
	}

	get line(): SeasonLine {
		if (!this.made) {
			const { from, at } = this;
			this.made =
				from instanceof RosterLine
					? withoutOption(from.line, at as 0 | 1 | undefined)
					: pastContractLine(from!, at!);
		}
		return this.made;
	}

	withoutHim(half: 0 | 1 | undefined): RosterLine {
		const { how, split } = this;
		if (half === undefined) {
			return (this.withoutWhole ??= new RosterLine(
				undefined,
				undefined,
				how,
				false,
				undefined,
				this,
			));
		}
		// (Played as one, he is there with either half.)
		if (half === 0) {
			return (this.withoutOne ??= new RosterLine(
				split ? undefined : this.one,
				this.two,
				how,
				split,
				undefined,
				this,
				0,
			));
		}
		return (this.withoutTwo ??= new RosterLine(
			this.one,
			split ? undefined : this.two,
			how,
			split,
			undefined,
			this,
			1,
		));
	}

	inPlayoffs(back: number) {
		if (this.playoffs?.back !== back) {
			const { line } = this;
			this.playoffs = {
				back,
				line: RosterLine.of(
					line.playoffs
						? { ...line, ...line.playoffs, availability: back }
						: { ...line, availability: back },
					this.how,
				),
			};
		}
		return this.playoffs.line;
	}
}

// A SEASON PAST A PLAYER'S CONTRACT, as his team would have him if he were sure
// to stay: what he is like, and the chance he is there. Every deal weighed moves
// its teams' records, and so everybody's chance of re-signing: he is the same
// player whatever that is, so all but that is worked out once.
type PastContract = {
	// As if sure to stay, and what of him the team lets go (withoutGone).
	line: SeasonLine;
	gone: Gone;
	how: number;
	// Himself, or each half, as played (playedLine) - nobody where the team
	// lets him go or his place goes to a minimum player.
	one: PlaysLike | undefined;
	two: PlaysLike | undefined;
	split: boolean;
	// The halves' shares of his careers.
	shares: readonly [number, number];
	// What he would be paid, and each half.
	asks: number;
	halfAsks: readonly [number, number] | undefined;
};
const EVEN_SHARES = [0.5, 0.5] as const;
const BOOM_SHARES = [1 - BOOM_SHARE, BOOM_SHARE] as const;
const pastContractAt = (
	line: SeasonLine,
	gone: Gone,
	how: number,
	boom: boolean,
	marketSalary: (value: number) => number,
): PastContract => {
	const { halves } = line;
	const split = !!halves && (how & 1) !== 0;
	if (!halves && gone !== "whole") {
		// (Sure enough of his future by then to have him whole.)
		gone = "none";
	}
	const left = withoutGone(line, gone);
	const like = (x: StrengthPlayer) =>
		how & 2 && belowReplacement(x as SeasonLine) ? undefined : new PlaysLike(x);
	const whole = gone === "whole";
	return {
		line,
		gone,
		how,
		one:
			whole || (split && gone === "worse")
				? undefined
				: like(split ? halves[0]! : left),
		two: !split || whole || gone === "better" ? undefined : like(halves[1]!),
		split,
		shares: boom ? BOOM_SHARES : EVEN_SHARES,
		asks: marketSalary(left.valueNoPot),
		halfAsks: halves && [
			marketSalary(halves[0]!.valueNoPot),
			marketSalary(halves[1]!.valueNoPot),
		],
	};
};
// His line then with this chance that he is there.
const pastContractLine = (
	{ line, gone, shares }: PastContract,
	availability: number,
) =>
	withoutGone(
		{
			...line,
			availability,
			halves: line.halves?.map((half, k) => ({
				...half,
				availability: availability * shares[k]!,
			})),
		},
		gone,
	);

const rosterLines = [0, 1, 2, 3].map(
	() => new WeakMap<SeasonLine, RosterLine>(),
);
const rosterLine = (line: SeasonLine, how: number) => {
	const kept = rosterLines[how]!;
	let made = kept.get(line);
	if (!made) {
		made = RosterLine.of(line, how);
		kept.set(line, made);
	}
	return made;
};
const NO_LINES: readonly RosterLine[] = [];
const rosterLinesOf = (
	lines: readonly SeasonLine[] | undefined,
	how: number,
): readonly RosterLine[] =>
	lines ? lines.map((line) => rosterLine(line, how)) : NO_LINES;

// A roster's points as played: the first `count` of these lines, then `extra`,
// then `more`.
const playedPoints = (
	tid: number,
	lines: readonly PlayedAs[],
	count = lines.length,
	extra: readonly PlayedAs[] = NO_LINES,
	more: readonly PlayedAs[] = NO_LINES,
) => {
	const mode = injuryView ?? teamInjuryMode(tid);
	return pointsOfPlayed(
		lines,
		count,
		extra,
		more,
		injuryFactor(mode),
		INJURY_MODES.indexOf(mode),
	);
};

const pickKeyOf = (dp: PickLike) =>
	`${dp.originalTid}:${dp.season}:${dp.round}`;

const projectedHalfSynergy = new WeakMap<
	RatingsProjection,
	ReturnType<typeof lineSynergy>[][]
>();

const projectedBoomSynergy = new WeakMap<
	RatingsProjection,
	ReturnType<typeof lineSynergy>[][]
>();

const projectedSynergy = new WeakMap<
	RatingsProjection,
	ReturnType<typeof lineSynergy>[]
>();

// A PLAYER'S SEASONS, by what they depend on besides his chance of re-signing:
// his injury, his team's games left, his contract, his overall and the value he
// is ranked by.
type PlayerSeasons = {
	season: number;
	injury: number;
	gamesRemaining: number;
	// In the playoffs (where an injury counts against their games).
	playoffs: boolean;
	exp: number;
	ovr: number;
	valueNoPot: number;
	boom: boolean;
	// By that chance, those asked for since the last turn (SeasonLines) and
	// those from the turn before.
	lately: Map<number, PlayerLines>;
	before: Map<number, PlayerLines>;
	// As teams' rosters have him, whatever that chance.
	kept: KeptRows[];
};
type PlayerLines = {
	seasons: PlayerSeasons;
	retention: number;
	byYear: (SeasonLine | undefined)[];
	// As a team's roster has them (playerRow).
	rows?: { kept: KeptRows; byYear: (RosterRow | undefined)[] };
};
// What a player's seasons on a team's roster are read on besides: his salary,
// how the team plays its lines (howPlayed), and what players ask for
// (marketSalaries) - and what of them is the same whatever his chance of
// re-signing: those under his contract, and what he would be past it.
type KeptRows = {
	amount: number;
	how: number;
	asks: number;
	deciding: Deciding;
	underContract: (RosterRow | undefined)[];
	past: (PastContract | undefined)[];
	// Whom the team lets go, worse than a minimum player, the first season it
	// may (withoutGone).
	gone?: Gone;
};
// A player or pick's player one season on a team's roster: his line, what he is
// expected to be paid, and whether to keep him, where that is the team's to
// decide (letGo).
type RosterRow = {
	now: RosterLine;
	salary: number;
	options: readonly LetGoOption[];
};
const NO_OPTIONS: readonly LetGoOption[] = [];

// How many of a league's PlayerLines are asked for again and again in a market
// moment, about: every player with his team, and the re-signing chances the
// deals being weighed give him.
const LINES_KEPT = 2000;

// THE LINES LAST ASKED FOR. Every deal weighed moves its teams' record, and so
// the re-signing chance of everybody on them, each chance its own lines: kept
// for as long as the outlook, one night's deals in the DBA made 350,000 (200
// MB), most of them never asked for again, and the next day's ratings made all
// of them useless - what a sim device's memory ran out on (2026-12-23). So
// they're kept in two halves: what is asked for moves to the new half, and
// once that is full the old half is let go, with whatever nobody has asked for
// since it was started. Never more than twice `max`, whatever the league.
export class SeasonLines {
	private players = new Map<number, PlayerSeasons[]>();
	private count = 0;
	private max: number;

	constructor(max = LINES_KEPT) {
		this.max = max;
	}

	of(
		p: Player,
		season: number,
		gamesRemaining: number,
		retention: number,
		boom: boolean,
	): PlayerLines {
		const injury = p.injury.gamesRemaining;
		const exp = lastSeasonOf(p);
		const ovr = last(p.ratings).ovr;
		const valueNoPot = p.valueNoPot;
		const playoffs = g.get("phase") === PHASE.PLAYOFFS;
		let own = this.players.get(p.pid);
		if (!own) {
			own = [];
			this.players.set(p.pid, own);
		}
		let seasons: PlayerSeasons | undefined;
		for (const x of own) {
			if (
				x.season === season &&
				x.injury === injury &&
				x.gamesRemaining === gamesRemaining &&
				x.playoffs === playoffs &&
				x.exp === exp &&
				x.ovr === ovr &&
				x.valueNoPot === valueNoPot &&
				x.boom === boom
			) {
				seasons = x;
				break;
			}
		}
		if (!seasons) {
			seasons = {
				season,
				injury,
				gamesRemaining,
				playoffs,
				exp,
				ovr,
				valueNoPot,
				boom,
				lately: new Map(),
				before: new Map(),
				kept: [],
			};
			own.push(seasons);
		}
		const had = seasons.lately.get(retention);
		if (had) {
			return had;
		}
		const lines = seasons.before.get(retention) ?? {
			seasons,
			retention,
			byYear: [],
		};
		if (this.count >= this.max) {
			this.turn();
		}
		seasons.lately.set(retention, lines);
		this.count += 1;
		return lines;
	}

	// Lets the old half go.
	private turn() {
		this.count = 0;
		for (const [pid, own] of this.players) {
			const asked = own.filter((x) => x.lately.size > 0);
			for (const x of asked) {
				x.before = x.lately;
				x.lately = new Map();
			}
			if (asked.length === 0) {
				this.players.delete(pid);
			} else {
				this.players.set(pid, asked);
			}
		}
	}

	// How many are held.
	get size() {
		let n = 0;
		for (const own of this.players.values()) {
			for (const { lately, before } of own) {
				n += lately.size + before.size;
			}
		}
		return n;
	}
}

export const seasonLine = (
	lines: SeasonLines,
	p: Player,
	season: number,
	offset: number,
	y: number,
	gamesRemaining: number,
	retention: number,
) =>
	(lines.of(p, season, gamesRemaining, retention, false).byYear[y] ??=
		computeSeasonLine(p, season, offset, y, gamesRemaining, retention));

// (Made once each: every roster priced asks for all its players'. Forgotten
// past a few thousand players, as a long league's come and go.)
const retentionKeys = new Map<number, string[]>();
export const retentionKey = (pid: number, tid: number) => {
	let byTid = retentionKeys.get(pid);
	if (!byTid) {
		if (retentionKeys.size >= 5000) {
			retentionKeys.clear();
		}
		byTid = [];
		retentionKeys.set(pid, byTid);
	}
	return tid >= 0 ? (byTid[tid] ??= `${pid}:${tid}`) : `${pid}:${tid}`;
};

export const retentionOf = (
	outlook: Pick<LeagueOutlook, "retention">,
	pid: number,
	tid: number,
) => outlook.retention.get(retentionKey(pid, tid)) ?? UNKNOWN_RETENTION;

// Works out, for any of these players not yet asked about, his chance of
// re-signing with this team.
// For the arena, to measure what a behaviour is worth by turning it off.
export const outlookSettings = {
	// A player's chance of re-signing depends on the team: off, every team gets
	// his chance with his current one.
	teamRetention: true,
	// This season's title odds count a team's record, not only its strength:
	// two teams equally good, one with a lucky record and one with an unlucky
	// one, do not have the same chances, and a deal is worth more to the first.
	recordOdds: true,
	// THE GAMES SO FAR. This season a team's read counts how it has played,
	// not only its ratings (resultsEdges): its margin a game so far against
	// what the reads of it and of the teams it played expected, for as much
	// of that as is the team rather than the games' luck - about a sixth at
	// the deadline. The record's edge (recordOdds) is then what is left of the
	// luck. Off, a record past the read was all luck (the owner's 2025 DBA
	// league: Toronto 42-10, played +12.6 and read +8.8 at the deadline).
	resultsInRead: true,
	// Before the deadline, injured players back for the playoffs count for
	// them (teamPoints).
	playoffInjuries: true,
	// How many drafts out a deal moves the picks of the teams in it
	// (placesAfter); later ones stay where the outlook put them.
	placesAfterDrafts: 99,
	// A pick lands where its team finishes, then the draft lottery moves it
	// (slotPicks); off, by where picks have landed, the lottery in the noise.
	lottery: true,
	// Picks are expected to land back toward the middle of the draft by as
	// much as they have in arena leagues (expectedPlace).
	placeRegression: true,
	// Where a pick's team finishes is drawn around where it is expected to
	// finish and ranked against every other team's draw (rankedFinish):
	// each place is some team's, once - with the smart CPU (smartVanillaOn),
	// where it was measured. Off, and for realistic front offices, each
	// team's finish is a bell curve of its own around where it is expected:
	// ranked, their trading block's bids for a team's best player held no
	// picks (2026-11-20).
	rankedFinish: true,
	// A player's re-sign chance is his chance of still being there after his
	// contract, as measured (KEPT), not of taking his asking price.
	keptCalibration: true,
	// A player whose future is uncertain plays as the worse and the better
	// half of his careers, not as their average (SeasonLine).
	upside: true,
	// And a pick's player as the worse and the better half of what players
	// taken there become (PICK_HALVES), with upside.
	pickUpside: true,
	// Cap room is priced by how good the team is (payroll.ts), not the same
	// for every team.
	roomByRecord: true,
	// A veteran's chance of staying counts how good he is (keptByValue).
	retentionByValue: true,
	// A move's change in the team's record changes its players' mood
	// (losingShifts).
	costsOfLosing: true,
	// On vanilla's rules, a player's chance of re-signing is forecast from
	// his mood toward the team the season his contract runs out - its record
	// and hype then, as the outlook expects them, and his seasons with it by
	// then - not his mood now (resignForecast.ts).
	retentionAtExpiry: true,
	// Which of the costs of losing count: the record's own part of mood -
	// and, measured and left off, hype's and what the next summer's room buys.
	losingParts: { record: true, hype: false, room: false },
	// Which measurement turns a veteran's chance of taking his team's offer
	// into his chance of staying: 1, KEPT then keptByValue; 2, KEPT_FIT - the
	// better forecast, and the worse one to decide by (see KEPT_FIT).
	retentionFit: 1 as 1 | 2,
	// A pick's player past his rookie deal is let go when his salary buys more
	// as room (letGo). Other players' chance of staying already counts the
	// times their teams let them go (KEPT).
	letGo: true,
	// A deal that changes a team's room the season it decides on a player by
	// more than this share of the cap has it decide again (letGo). At 1 it
	// keeps what it decided on its own roster: with 3 partners a shopper
	// against 0.1 and 6, half the teams each way, 2 leagues each way round
	// over 5 seasons: titles 9 to 11, playoff rounds 151 to 149, games won a
	// little more in four seasons of five, seasons under 20 wins 30 to 39 -
	// and in the owner's league about 60% less time trading in the season.
	letGoRoomTolerance: 1,
	// What payroll past the cap costs a team, in titles a season per cap's
	// worth, and the luxury tax's rate on top past the tax line (payrollCost).
	// 0.04, the owner's call after a test against 0.02: half the teams each
	// way, 2 leagues each way round over 5 seasons: titles 12 to 8, playoff
	// rounds won 176 to 124, seasons under 20 wins 29 to 22; games won 2.8
	// points fewer in the first season, 4.9 more in the fifth; less paid to
	// 55-64s and more of them signed. (A 15-season replay had a team pay
	// about $670M of luxury tax in four seasons without a title.) Again on
	// 2 more leagues with floorNow and freeDisposal: titles 13 to 7, playoff
	// rounds 164 to 136, but seasons under 20 wins 51 to 17 and under
	// 12 32 to 6 - bad teams left room unspent - and games won 2 to 9 points
	// fewer each season. So 0.03 against 0.04, the owner's call after it, 4
	// leagues over 5 seasons: titles 25 to 15, playoff rounds 339 to 261,
	// seasons under 20 wins 49 to 103 and under 12 19 to 46, games won more
	// in every league (about 7 points more by the fifth season), FA prices
	// about the same.
	moneyPerCap: 0.03,
	// The same with the smart CPU on vanilla's rules: nothing (owner,
	// 2026-11-17: CPU teams are run by their GMs, focused on winning, with no
	// owner to spend for). League 5 under 0.03: $7.6 billion of luxury tax,
	// but that was not the harm - teams with no title shot let young players
	// walk and left room unspent because a few hundredths of a title in money
	// outweighed what those players did for them.
	smartMoneyPerCap: 0,
	// And payroll under the cap, past the league's minimum, with what the
	// room is expected to buy; off, money costs only past the cap.
	moneyUnderCap: true,
	// A pick in a draft whose class is already in the league (Draft Scouting)
	// is priced by who would go where it lands (knownClassFor), not by what
	// the place usually yields. Measured and left off: half the teams each
	// way, 5 leagues each way round, 23 titles to 27.
	knownClasses: false,
	// How far a team's true strength may be from the outlook's read of it, as
	// measured against how teams did (measuredStrengthUncertainty) - not the
	// first slice's guess. Half the teams each way, 5 leagues each way round
	// over 5 seasons: 30 titles to 20 (more or as many in every league), 368
	// playoff rounds to 382, 65 seasons under 20 wins to 49 - surer of who
	// can win, contenders push and the rest wait.
	measuredUncertainty: true,
	// DAILY PROGS (player/dailyProgs.ts): a player whose year is still going
	// on is projected from where it will end - the rest of it played out
	// from where it is today, then each season's progs - as the game's own
	// potential is (develop.ts monteCarloPot). Off: from today's ratings, as
	// if the year were over, so a 20-year-old at preseason is read three
	// points short in every season ahead and a 32-year-old three over.
	dailyYears: true,
	// And this season's line is what he'll play like the rest of it: the
	// regular season left at its middle, its playoffs as he'll be by then
	// (counted as players back by the playoffs are, playoffWeight). Off: as he
	// is today, for every game left.
	dailySeason: true,
	// What a point of strength is worth in a playoff game against one in the
	// regular season (seasonSim's playoffScale). The sim's playoff games are
	// about 1.5 times as decisive (its starters tire less, lineup synergy
	// counts 2.5 times); over whole test seasons, where injuries, trades and
	// the read's own error blur that, 1.3 calls the champions best
	// (docs/smart-cpu.md, "What the playoffs change"). 1: the same.
	playoffScale: 1.3,
	// THE TEAM'S OWN CURVES. What a point of strength is worth in title
	// chances to a team, read off its own seasons (ownCurve) - not off one
	// curve fit across every team. The league's curve gave the favourite in
	// Leagues 30, 34 and 36 a title chance 11 points higher for 0.8 points
	// of strength, where the seasons played again with it 0.8 stronger gave
	// 6-7; its next season's 1.3-1.5 times what they did; and an East team
	// as good as a West one the same chances, where the seasons gave it half
	// again (Boston 8% by the curve, 12% played). Priced by it, the
	// favourite paid two firsts and a player for every role player it could
	// find (2026-11-19).
	ownCurves: true,
	// With them, this season and next played this many times as often: read
	// off a thousand seasons, a contender's curve moved a fifth from one set
	// to the next (curveSlopeProbe, CS_NOISE) - teams trading on the noise.
	ownNearRuns: 4,
	// COLA: each team's chances toward a draw projected along its own path
	// (colaPaths) - its playoff runs and draw wins cost it chances, as the
	// game charges - not as if every team added the same each season. Half
	// the teams each way, 3 leagues each way round over 5 seasons: as many
	// titles (15 to 15), 241 playoff rounds to 209 (more in every league),
	// and more seasons under 20 wins (29 to 18): a team out of contention
	// builds its chances by staying out of the playoffs, and does.
	colaPath: true,
	// Tiered lottery (draftType "tiered"): a pick's balls count its team's
	// bonus - 12.5% more for each straight season without a top 7 pick or a
	// conference finals trip, riding with the pick wherever it goes - against
	// the bonus every other team in the draw is expected to have by then,
	// each carried along its own path (tieredPaths): a deep run or a top 7
	// pick wipes it. Off, every team's balls are its tier's alone.
	tieredBonus: true,
	// Before the deadline, how much a team expects to learn about itself by
	// then (DeadlineView.revealedMeasured) as its read of a team really moves
	// by then - about 0.7 points a game from the season's start, its own
	// trades aside - not by the first slice's guess, 2.6. Off while it is
	// measured.
	measuredDeadline: false,
	// Games lost to injuries yet to come: everyone is there for this share of
	// games fewer (INJURY_SHARE), as the roster plays without him. Off, only
	// the injuries a team has now count - so a roster leaning on one star was
	// read as better than it played, and a deep one as worse (470
	// team-seasons: -0.10 ± 0.03 points a game for each point the best
	// player's overall stands above the top eight's, +0.12 ± 0.03 for each
	// point the 9th-12th men's do). With them, half that for the star; half
	// the teams each way, 2 leagues each way round over 5 seasons: as many
	// titles (10 to 10), 153 playoff rounds to 147, 12 seasons under 20 wins
	// to 22, and 4 to 6 points more of their games won in the third and
	// fourth seasons. Measured deadline waiting (measuredDeadline) is left
	// off: CPU deals are almost never put off for the deadline.
	injuryRisk: true,
	// Injuries by minutes: each place in the pecking order there for a share
	// of games fewer as it plays (INJURY_PER_MINUTES of its share of the
	// game) - a starter about 10%, the end of the bench almost none - not
	// everyone 8%. Measured and left off: half the teams each way, a league
	// each way round over 5 seasons, 3 titles to 7, 60 playoff rounds to 90,
	// and the read of a team missed by more (2.09 points a game to 1.98).
	injuryByMinutes: false,
	// Injuries by age: the game's injury rate rises 3% a year past 26, and
	// players on a team all season, at 24 minutes a game or more, missed 7.3%
	// of its games at 23 or younger, 8.7% at 24-27, 9.8% at 28-31 and 11.2%
	// at 32 or older - INJURY_AGE_RATE a year. Read with flat injuries, a
	// roster whose top eight were a year older came in 0.19 ± 0.06 points a
	// game worse than read (579 team-seasons). Measured and left off: half
	// the teams each way, 2 leagues each way round over 5 seasons, 8 titles
	// to 12, and 27 seasons under 20 wins to 20.
	injuryByAge: false,
	// A team plays and re-signs only players it wants. One worse than a
	// minimum free agent (valueOverReplacement) never plays ahead of one -
	// the team can always sign one instead - and once his contract is up is
	// not re-signed; and any player past his contract is let go when his
	// salary buys more as room, as a pick's player past his rookie deal
	// (letGo). Without, a projected roster thin in years to come played its
	// worst players, and re-signed every player at his odds of staying: a
	// scrub, or a prospect whose market salary bought more as room, cost his
	// team for a decade - so teams cut him, still paying him, for an older
	// one who would soon retire, and signed and cut players at the end of the
	// bench all season. Measured: half the teams each way, 2 leagues each way
	// round over 5 seasons, 4 times: 23 titles to 17, 0.04 more of its games
	// won by seasons 3-5, and 48 seasons under 20 wins to 63.
	wantedOnly: true,
	// A pick's player, and a young player, as the best quarter of what he may
	// become and the rest (BOOM_SHARE), not as two halves: a star's chance,
	// which a better half averages away. In the owner's league picks 21-25
	// became a 65 or better 11% of the time, 31-35 2% - and a first went for a
	// second, three for a 48. Off for realistic front offices, whose own
	// checks it fails (a free agent who makes a team worse every season worth
	// 0.00002 of a title to it); on with the smart CPU on vanilla's rules
	// (smartBoom).
	boom: false,
	// With the smart CPU on vanilla's rules (smartVanillaOn), where it was
	// measured - 2026-11-20, four
	// random-players leagues played four seasons each way - firsts paid for
	// players 27 or older rated under 60, 37 off to 23 on; top-30 players
	// traded 10 to 17; players 58+ leaving losing teams for nothing 36 to 24;
	// no slower. Champions: 11 different off, 8 on (one league Toronto's four
	// in a row, two off).
	smartBoom: true,
	// Money short of the league's minimum payroll is free only this season,
	// once games are played: before then, or for seasons ahead, a team that
	// reads itself short nearly always ends up past it (6% of arena teams
	// paid the fine in a season) - it signs and trades for more. Without, a
	// team with room to spare for years bid the most for anyone: a 57 at the
	// maximum for three years. Measured: half the teams each way, 2 leagues
	// each way round over 5 seasons: 14 titles to 6 (7 to 3 in each), games
	// won even; 17 deals near the maximum to 6, all to players 60 or better,
	// and less paid to 50-59s.
	floorNow: true,
	// With the smart CPU on vanilla's rules (smartVanillaOn), what a playoff
	// run counts for beside a title: each series won, as a share of the most
	// there is to win (a champion's run is 1; seriesOnly). On title
	// chances alone only the favorites bought in season - teams far behind them
	// gained too little from getting better to pay for it - and in a league
	// where two teams held 97% of the title odds between them, a whole season
	// went by with one trade (the owner's league, 2026-11-17). With humans the
	// favorites (the owner's league), that left nobody coming after them.
	vanillaAmbition: 0.25,
	// Only series won count toward a run, not making the playoffs: a team that
	// makes them every year and goes out in the first round has got nowhere.
	// Counting making them paid a 43-win team for staying a 43-win team - an
	// 8 seed every year was worth a third of a title over the outlook, more
	// than the title chances most rebuilds look to buy (docs/smart-cpu.md).
	seriesOnly: true,
	// A run counted by how deep it goes: the share of a champion's run its
	// series make, to this power (seriesOnly). Linear (1), each series won
	// counts the same. Tried 2, so a first-round win counts a sixty-fourth of
	// a title, not a sixteenth (League 34, 2026-11-19: a 46-win team with a
	// 0.6% title chance gave two firsts for a 52): a season from the same
	// start had the same - two firsts for a 52 from a team at 1.1% - and as
	// many middle teams paying firsts. Off.
	runDepth: 1,
	// Careers a player 22 or younger is played out over (samplesFor). What he
	// is worth turns on his best quarter (boom) - six careers of 24 - and a
	// prospect's six could sit 2-3 points of overall off where 400 put them,
	// enough to order a draft by luck. At 200, four drafts' first rounds took
	// players who played out 0.26 better (their average best overall over 400
	// careers; the best 30 left would have been 0.39 better) - arena,
	// 2026-11-25, docs/smart-cpu.md. About 6 seconds a season.
	youngCareers: 200,
	// THE SEASONS A TEAM BUILDS TOWARD. From the second season of the outlook
	// on, a point of strength counts at least what it does to a team with an
	// even share of the title that season (worthAt) - not only what it does
	// for a team as far behind as the outlook has it. The outlook plays a bad
	// team's future out as if it stood pat, its holes filled with ordinary
	// free agents, so seasons away it is still far behind, and its own good
	// young players - whose primes are those seasons - did next to nothing
	// for it: in two random-players leagues (2026-2034, tiered lottery) teams
	// under .400 let 5 of 25 players 58+ and 27 or younger walk when their
	// deals ran out, against 1 of 135 for teams at .550 or better, and sold
	// others to contenders for more picks; to its own team a bad team's young
	// 58+ was worth a median 13% of his market price, a good team's 80%. A
	// GM building toward those seasons counts them as the seasons it means to
	// be in the race, by when it will have added to what it has. Next season
	// counts half of it: there is one summer to build in. With the smart CPU
	// on vanilla's rules (smartVanillaOn), where it was measured.
	buildToward: true,
	// Those seasons played with the players the team will have added by then
	// (LeagueOutlook.building), not with the holes it has now.
	buildWithAdded: true,
};

// Measured in arena leagues: players on a team all season missed 6.5% of its
// games at 12-18 minutes a game, 9.5% at 30-36.
export const INJURY_SHARE = 0.08;
// The same by the share of the game a player is on the floor: 9.5% at 30-36
// minutes a game is 0.14 of 0.69 of the game.
export const INJURY_PER_MINUTES = 0.14;
export const INJURY_AGE_RATE = 1.038;

// For the arena's version-against-version leagues: settings for some teams'
// own rosters, over outlookSettings - the ones a team's pricing alone reads.
export const teamOutlookSettings = new Map<
	number,
	Partial<
		Pick<
			typeof outlookSettings,
			| "upside"
			| "pickUpside"
			| "keptCalibration"
			| "retentionByValue"
			| "retentionFit"
			| "costsOfLosing"
			| "retentionAtExpiry"
			| "roomByRecord"
			| "letGo"
			| "letGoRoomTolerance"
			| "moneyPerCap"
			| "smartMoneyPerCap"
			| "moneyUnderCap"
			| "knownClasses"
			| "measuredUncertainty"
			| "colaPath"
			| "tieredBonus"
			| "measuredDeadline"
			| "injuryRisk"
			| "injuryByMinutes"
			| "injuryByAge"
			| "wantedOnly"
			| "boom"
			| "floorNow"
			| "buildToward"
		>
	>
>();
const outlookSettingFor = <
	K extends
		| "upside"
		| "pickUpside"
		| "keptCalibration"
		| "roomByRecord"
		| "retentionByValue"
		| "retentionFit"
		| "costsOfLosing"
		| "retentionAtExpiry"
		| "letGo"
		| "letGoRoomTolerance"
		| "moneyPerCap"
		| "smartMoneyPerCap"
		| "moneyUnderCap"
		| "knownClasses"
		| "measuredUncertainty"
		| "colaPath"
		| "tieredBonus"
		| "measuredDeadline"
		| "injuryRisk"
		| "injuryByMinutes"
		| "injuryByAge"
		| "wantedOnly"
		| "boom"
		| "floorNow"
		| "buildToward",
>(
	tid: number,
	key: K,
): (typeof outlookSettings)[K] =>
	teamOutlookSettings.get(tid)?.[key] ??
	(key === "boom"
		? (boomNow() as (typeof outlookSettings)[K])
		: outlookSettings[key]);

// Whether picks and young players are priced with the boom split, league
// wide (outlookSettings.boom, smartBoom).
const boomNow = () =>
	outlookSettings.boom || (outlookSettings.smartBoom && smartVanillaOn());

// A player's chance of still being with his team the season after his
// contract runs out, by his chance of taking its offer at his asking price
// (stayChance): the team offers what is best for it, often more, and some who
// test the market come back. Measured in 6 arena leagues (1,039 players of
// 50 or better whose contract ran out with the team that had traded for
// them): those given 7% stayed 40% of the time, those given 91% 82% - nearly
// as often by the season the contract ran out as two or more seasons before.
const KEPT: readonly (readonly [number, number])[] = [
	[0, 0.37],
	[0.07, 0.4],
	[0.34, 0.56],
	[0.65, 0.73],
	[0.91, 0.82],
	[1, 0.85],
];

export const keptChance = (stay: number) => tableAt(KEPT, stay);

// KEPT was measured on players of 50 or better that teams had traded for. A
// veteran's team keeps him far more often the better he is: in arena leagues
// under the current market (417 veterans whose contracts ran out, each over
// several runs), those valued under 45 stayed 5% of the time whatever KEPT
// gave them, those of 60 and up 72-93%. Refit on that, by the odds KEPT gives
// and his value: per player, the log-likelihood of what happened went from
// -0.65 to -0.47.
const keptByValue = (kept: number, value: number) => {
	const k = Math.min(0.99, Math.max(0.01, kept));
	const x = -0.101 + 0.858 * Math.log(k / (1 - k)) + 0.812 * ((value - 55) / 5);
	return 1 / (1 + Math.exp(-x));
};

// KEPT_FIT: a veteran's chance of still being with his team the season after
// his contract runs out, by his chance of taking its offer (stay) and his
// value - refit on arena leagues logging what front offices expected as each
// deadline's final week opened against where players were the next season.
// Under the offer market (4 leagues, 1,810 veterans): his team keeps him more
// often the better he is up to a value of about 55, then hardly more - of
// those of 60 and up, those given under 10% to take its offer stayed 21% of
// the time and those given 10-50% 50%, where KEPT and keptByValue had said
// 65-89%. Per player, the log-likelihood of what happened went from -0.581 to
// -0.554.
// logit = a + b stay' + c min(v, 0) + d max(v, 0) + e stay' max(v, 0), with
// stay' the logit of his chance and v = (value - 55) / 5.
// Not used (retentionFit 1): priced by it, half the teams each way, 2
// leagues each way round over 6 seasons, its teams won 2-5% fewer games from
// the fourth season on, 7 titles to 17 and 160 playoff rounds to 200 - they
// sold veterans for picks. Many who leave were let go because they asked for
// more than they were worth to the team; priced as a loss, that undervalues
// the choice of keeping them only when it pays.
const KEPT_FIT = [0.591, 0.256, 0.721, -0.163, 0.128] as const;

const keptFit = (stay: number, value: number) => {
	const [a, b, c, d, e] = KEPT_FIT;
	const s = Math.min(0.999, Math.max(0.001, stay));
	const l = Math.log(s / (1 - s));
	const v = (value - 55) / 5;
	const over = Math.max(0, v);
	return (
		1 /
		(1 + Math.exp(-(a + b * l + c * Math.min(0, v) + d * over + e * l * over)))
	);
};

// His chance of still being with the team after his contract, from his
// chance of taking its offer (KEPT, keptByValue), to the thousandth.
const keptFromStay = (stay: number, p: Player, tid: number) => {
	if (outlookSettingFor(tid, "retentionFit") === 2 && !contractOf(p).rookie) {
		return Math.round(keptFit(stay, p.value) * 1000) / 1000;
	}
	let kept = outlookSettingFor(tid, "keptCalibration")
		? keptChance(stay)
		: stay;
	// Players finishing rookie deals are kept as KEPT says.
	if (outlookSettingFor(tid, "retentionByValue") && !contractOf(p).rookie) {
		kept = keptByValue(kept, p.value);
	}
	return Math.round(kept * 1000) / 1000;
};

export const ensureRetention = (
	outlook: RetentionOutlook,
	players: readonly Player[],
	tid: number,
): Promise<void> | undefined => {
	// (Known already, nearly always: nothing to wait for.)
	for (const p of players) {
		if (!outlook.retention.has(retentionKey(p.pid, tid))) {
			return findRetention(outlook, players, tid);
		}
	}
};
type RetentionOutlook = Pick<LeagueOutlook, "retention" | "stays"> &
	Partial<Pick<LeagueOutlook, "moods" | "ahead" | "season" | "offset">>;
const findRetention = async (
	outlook: RetentionOutlook,
	players: readonly Player[],
	tid: number,
) => {
	for (const p of players) {
		const key = retentionKey(p.pid, tid);
		if (!outlook.retention.has(key)) {
			if (
				smartVanillaOn() &&
				outlook.moods &&
				outlook.season !== undefined &&
				outlook.offset !== undefined &&
				outlookSettingFor(tid, "retentionAtExpiry")
			) {
				// On vanilla's rules: his chance of being willing when his
				// contract runs out, his mood then forecast from the team's
				// seasons till then (resignForecast.ts).
				const { mood, now } = await moodNow(p, tid);
				const exp = contractOf(p).exp;
				const season = g.get("season");
				const last = p.stats.at(-1);
				const playing =
					last !== undefined &&
					last.season === season &&
					last.tid === tid &&
					!last.playoffs;
				outlook.moods.set(key, {
					mood,
					e:
						exp -
						outlookSeason(
							{ season: outlook.season, offset: outlook.offset },
							0,
						),
					// His seasons with the team by then: this one too if he is not
					// yet counted in it.
					added: exp - season + (outlook.offset === 0 && !playing ? 1 : 0),
				});
				outlook.stays?.set(key, now);
				outlook.retention.set(key, forecastOf(outlook, key, tid)!);
				continue;
			}
			if (smartVanillaOn()) {
				// On vanilla's rules: his chance of being willing to re-sign with
				// this team, as the game decides it (willingChance). Whether
				// the team wants him at his ask is its own decision (letGo).
				const stay = await willingChance(p, tid);
				outlook.stays?.set(key, stay);
				outlook.retention.set(key, Math.round(stay * 1000) / 1000);
				continue;
			}
			const asked = !outlookSettings.teamRetention && p.tid >= 0 ? p.tid : tid;
			// His chance of taking his asking price from the team, against
			// testing the market - as he chooses in the offer market - turned
			// into his chance of still being there after (KEPT).
			const stay = await stayChance(p, asked);
			outlook.stays?.set(key, stay);
			outlook.retention.set(key, keptFromStay(stay, p, tid));
		}
	}
};

export type PickLike = Pick<
	DraftPick,
	"originalTid" | "season" | "round" | "pick"
> & {
	// One of this draft's, as this prospect whoever it would get (what he
	// would do for a team: smartCpu/worth.ts wantOf).
	readAs?: Player;
};

// A pick's player as a roster sees him, and what he is expected to be paid.
type PickAt = {
	line: SeasonLine;
	salary: number;
	// What each of the line's halves is paid, when it has them.
	halfSalaries?: readonly [number, number];
	// As a roster has him (pickRow), for a team's own picks in drafts beyond the
	// last that exists.
	row?: RosterRow & { how: number };
};

// A team's own pick in a draft beyond the last that exists, by its draft.
type FuturePickAt = PickAt & { season: number; round: number };

// A pick's line each season of the outlook (null for none), for the pick as
// it was when they were worked out.
type PickYears = {
	originalTid: number;
	season: PickLike["season"];
	round: number;
	pick: number;
	board: number;
	// The prospect it is read as, for one of this draft's (classReadsOf).
	read: number | undefined;
	// Whether the team holding it is the one it came from (COLA's draw).
	own: boolean;
	// Whether it is priced by its draft's class (knownClassFor).
	known: boolean;
	// Whether its COLA draw goes by its team's path (colaPath).
	colaPath: boolean;
	// Whether it is priced with the boom split (outlookSettings.boom).
	boom: boolean;
	byYear: (PickAt | null | undefined)[];
	// The same as a team's roster has them (pickRow), for how it plays its lines
	// (pickHow).
	rows?: {
		how: number;
		deciding: Deciding;
		byYear: (RosterRow | undefined)[];
	};
};

const pickYearsOf = (
	outlook: Omit<LeagueOutlook, "teams" | "titleCurves" | "playoffCurves">,
	dp: PickLike,
	holder: number,
	// The prospect it is read as with the holder's others (classReadsOf).
	read: number | undefined,
) => {
	let entry = outlook.pickYears.get(dp);
	const own = holder === dp.originalTid;
	const known = knownClassFor(outlook, dp, holder) !== undefined;
	const colaPath = colaPathFor(outlook, holder);
	const boom = outlookSettingFor(holder, "boom");
	if (
		!entry ||
		entry.originalTid !== dp.originalTid ||
		entry.season !== dp.season ||
		entry.round !== dp.round ||
		entry.pick !== dp.pick ||
		entry.board !== (outlook.classBoard?.version ?? 0) ||
		entry.read !== read ||
		entry.own !== own ||
		entry.known !== known ||
		entry.colaPath !== colaPath ||
		entry.boom !== boom
	) {
		entry = {
			originalTid: dp.originalTid,
			season: dp.season,
			round: dp.round,
			pick: dp.pick,
			board: outlook.classBoard?.version ?? 0,
			read,
			own,
			known,
			colaPath,
			boom,
			byYear: [],
		};
		outlook.pickYears.set(dp, entry);
	}
	return entry;
};

// The players a team's own picks in drafts beyond the last one that exists
// are expected to have become by outlook year y.
const futurePickLines = (
	outlook: Omit<LeagueOutlook, "teams" | "titleCurves" | "playoffCurves">,
	tid: number,
	y: number,
) => {
	let byYear = outlook.futurePicks.get(tid);
	if (!byYear) {
		byYear = [];
		outlook.futurePicks.set(tid, byYear);
	}
	let lines = byYear[y];
	if (!lines) {
		lines = [];
		const season = outlookSeason(outlook, y);
		for (let d = outlook.lastPickSeason + 1; d < season; d++) {
			for (let round = 1; round <= outlook.numRounds; round++) {
				const at = pickLineAt(
					outlook,
					{ originalTid: tid, season: d, round, pick: 0 },
					y,
				);
				if (at) {
					lines.push({ ...at, season: d, round });
				}
			}
		}
		byYear[y] = lines;
	}
	return lines;
};

// How many places a team finishes from where the outlook expects it to go into
// the draft, typically (root mean square, from where it is expected back
// toward the middle: PLACE_KEPT), by seasons of games still to be played.
// Measured in 4 arena leagues (ARENA_PICK_SURVEY, 58,200 projections) against
// the standings: non-playoff teams by record, then playoff teams. A guess at
// random would be about 9 places off.
const FINISH_SPREAD: readonly (readonly [number, number])[] = [
	[0, 0],
	[0.25, 1.9],
	[0.5, 2.3],
	[0.75, 2.8],
	[1, 4.1],
	[1.5, 4.7],
	[2, 5.6],
	[3, 6.5],
	[4, 7.4],
	[5, 7.8],
];

// Without the lottery: how many places in its round a pick lands from where
// the outlook expects, typically (root mean square), by seasons of games still
// to be played before its draft order is set. Measured in arena leagues
// (ARENA_PICK_SURVEY): every outlook's expected place for every team's own
// first-round pick, against where it landed, the lottery included (35,400 of
// them). A guess at random would be about 12 places off.
const DRAFT_PLACE_SPREAD: readonly (readonly [number, number])[] = [
	[0, 0],
	[0.5, 4.9],
	[0.75, 5],
	[1, 6],
	[1.5, 7.1],
	[2, 7.7],
	[3, 9.2],
	[4, 10.1],
	[5, 11.7],
];

// A table's value this many seasons out, straight between its rows.
const tableAt = (
	table: readonly (readonly [number, number])[],
	seasons: number,
) => {
	const last = table.at(-1)!;
	if (seasons >= last[0]) {
		return last[1];
	}
	let i = 0;
	while (table[i + 1]![0] < seasons) {
		i += 1;
	}
	const [s0, e0] = table[i]!;
	const [s1, e1] = table[i + 1]!;
	return e0 + ((e1 - e0) * (seasons - s0)) / (s1 - s0);
};

const spreadAt = (seasons: number) =>
	tableAt(
		outlookSettings.lottery ? FINISH_SPREAD : DRAFT_PLACE_SPREAD,
		seasons,
	);

// How far a pick may land from where it is expected to, in places in its
// round - none once the draft order is set.
export const draftPlaceSpread = (
	outlook: Pick<LeagueOutlook, "season" | "offset" | "progress">,
	dp: PickLike,
) => {
	if (dp.pick > 0 || typeof dp.season !== "number") {
		return 0;
	}
	const seasons =
		outlook.offset === 0
			? dp.season - outlook.season + 1 - outlook.progress
			: dp.season - outlook.season;
	return spreadAt(Math.max(0, seasons));
};

// Where a pick is expected to land in its round, 0 for the first.
// How much of a team's projected distance from the middle of the draft its
// pick really keeps, by seasons of games still to be played before the draft
// order is set: teams drift back toward the middle - others get better and
// worse too, rosters turn over - more than projecting a roster forward says.
// Measured in 8 arena leagues (ARENA_PICK_SURVEY, 89,400 projections), half
// of them with picks expected back toward the middle like this: the slope of
// where picks landed on where they were projected, both from the middle.
// Leagues differ a lot at long range - 4 seasons out, from 0.05 to 0.80.
// That is with the lottery in the noise; how much of its distance from the
// middle a team's finish keeps (FINISH_KEPT) is far more within a season: the
// lottery, not the standings, moved most picks. Measured against the
// standings in 4 of those leagues; two seasons and more out, less the
// difference the other 4 showed in where picks landed.
const PLACE_KEPT: readonly (readonly [number, number])[] = [
	[0, 1],
	[0.5, 0.84],
	[1, 0.79],
	[1.5, 0.71],
	[2, 0.64],
	[3, 0.55],
	[4, 0.42],
	[5, 0.25],
];
const FINISH_KEPT: readonly (readonly [number, number])[] = [
	[0, 1],
	[0.25, 0.99],
	[0.5, 0.98],
	[0.75, 0.96],
	[1, 0.9],
	[1.5, 0.81],
	[2, 0.74],
	[3, 0.6],
	[4, 0.44],
	[5, 0.27],
];

const placeKept = (seasons: number) =>
	tableAt(outlookSettings.lottery ? FINISH_KEPT : PLACE_KEPT, seasons);

export const expectedPlace = (
	outlook: Pick<
		LeagueOutlook,
		"draftPlace" | "finalPlace" | "season" | "offset" | "numTeams" | "progress"
	>,
	dp: PickLike,
) => {
	if (dp.pick > 0) {
		return dp.pick - 1;
	}
	const final = outlook.finalPlace?.get(dp.originalTid);
	if (final !== undefined && dp.season === outlook.season) {
		return final;
	}
	const middle = (outlook.numTeams - 1) / 2;
	const places = outlook.draftPlace.get(dp.originalTid);
	const yDraft = (dp.season as number) - outlookSeason(outlook, 0);
	const projected = places?.[Math.min(OUTLOOK_YEARS, Math.max(0, yDraft))];
	if (projected === undefined) {
		return middle;
	}
	if (!outlookSettings.placeRegression) {
		return projected;
	}
	const seasons =
		outlook.offset === 0
			? (dp.season as number) - outlook.season + 1 - outlook.progress
			: (dp.season as number) - outlook.season;
	return middle + placeKept(Math.max(0, seasons)) * (projected - middle);
};

// The player one pick is expected to have become by outlook year y, if he has
// been drafted by then: averaged over everywhere in the draft the pick may
// land, and over whether he turns out worth a roster place (his availability;
// pickValue.ts), with what he is expected to be paid. `shift` moves where the
// pick is expected to land, to price how much a misread of that matters.
// Where a pick lands in its round from each place its team goes into the
// draft in, before the order is set (undefined: where its team goes in, or
// already set), and a key for it: the game's lottery odds - under COLA by its
// team's points (none once traded: out of the draw), under the tiered
// lottery by its team's bonus - as the team holding it reads them.
export const lotteryFor = (
	outlook: Pick<
		LeagueOutlook,
		"slotPicks" | "cola" | "tiered" | "numTeams" | "season"
	>,
	dp: PickLike,
	holder?: number,
): { rows: readonly (readonly number[])[] | undefined; key: string } => {
	if (dp.pick > 0) {
		return { rows: undefined, key: "" };
	}
	if (dp.round === 1 && outlook.cola) {
		const ratio =
			holder === undefined || holder === dp.originalTid
				? colaRatio(
						outlook.cola,
						dp,
						outlook.season,
						colaPathFor(outlook, holder ?? dp.originalTid),
					)
				: 0;
		return {
			rows: colaPicks(outlook.cola, outlook.numTeams, ratio),
			key: `:C${ratio}`,
		};
	}
	if (dp.round === 1 && outlook.tiered) {
		const ratio = outlookSettingFor(holder ?? dp.originalTid, "tieredBonus")
			? tieredRatio(outlook.tiered, dp)
			: 1;
		return {
			rows: tieredPicks(outlook.tiered, outlook.numTeams, ratio),
			key: `:T${ratio}`,
		};
	}
	const rows = outlook.slotPicks?.[dp.round - 1];
	return { rows, key: rows ? ":L" : "" };
};

export const pickLineAt = (
	outlook: Omit<LeagueOutlook, "teams" | "titleCurves" | "playoffCurves">,
	dp: PickLike,
	y: number,
	shift = 0,
	// The team holding it, where that matters (COLA's draw); the team it
	// came from if not given.
	holder?: number,
	// One of this draft's: the prospect it is read as, where the holder's
	// others were read with it (classReadsOf).
	read?: Player | null,
): PickAt | undefined => {
	const season = outlookSeason(outlook, y);
	if (typeof dp.season !== "number" || dp.season >= season) {
		return undefined;
	}
	// With the boom split, by the holder's own setting.
	const boom =
		holder === undefined ? boomNow() : outlookSettingFor(holder, "boom");
	const boomKey = boom ? ":B" : "";
	const fromClass = classPickAt(outlook, dp, y, boom, holder, read);
	if (fromClass !== undefined) {
		return fromClass ?? undefined;
	}
	const known = knownClassFor(outlook, dp, holder);
	const knownKey = known ? `:K${known.season}${boomKey}` : boomKey;
	const n = outlook.numTeams;
	const center = Math.min(
		n - 1,
		Math.max(0, expectedPlace(outlook, dp) + shift),
	);
	const spread = Math.round(10 * draftPlaceSpread(outlook, dp)) / 10;
	const years = season - dp.season;
	// Before the order is set, the lottery moves where the team finishes.
	const { rows: lottery, key: lotteryKey } = lotteryFor(outlook, dp, holder);
	// Ranked against the league (rankedFinish), it lands by where its own
	// team is expected to finish in that draft.
	const rankedKey =
		spread > 0 && outlook.rankField?.has(dp.season)
			? `:R${dp.season}:${dp.originalTid}`
			: "";
	// Priced at the places a tenth apart either side of where it is expected
	// to land, and in between by how far along it is. A cache by the place
	// itself grew with every deal priced; one by the place rounded priced the
	// pick wherever the first deal to round there put it, so what a deal was
	// worth hung on what had been priced before it.
	const scaled = center * PLACE_GRID;
	const k = Math.floor(scaled);
	const t = scaled - k;
	const sumsAt = (at: number) => {
		let bySums = gridSums.get(outlook.pickLines);
		if (!bySums) {
			bySums = new Map();
			gridSums.set(outlook.pickLines, bySums);
		}
		const key = `${dp.round}:${at}:${spread}:${years}${lotteryKey}${knownKey}${rankedKey}`;
		let sums = bySums.get(key);
		if (!sums) {
			// Where it lands is the same every season it is priced for.
			let byPlace = landingCache.get(outlook.pickLines);
			if (!byPlace) {
				byPlace = new Map();
				landingCache.set(outlook.pickLines, byPlace);
			}
			const landingKey = `${dp.round}:${at}:${spread}${lotteryKey}${rankedKey}`;
			let weights = byPlace.get(landingKey);
			if (!weights) {
				weights = placeWeights(outlook, dp, at / PLACE_GRID, spread, lottery);
				byPlace.set(landingKey, weights);
			}
			sums = pickSums(outlook, dp.round, weights, years, known, boom);
			bySums.set(key, sums);
		}
		return sums;
	};
	// Remembered by the place itself too, as many as PICK_LINES_KEPT.
	const key = `${dp.round}:${center}:${spread}:${years}${lotteryKey}${knownKey}${rankedKey}`;
	let at = outlook.pickLines.get(key);
	if (at === undefined) {
		const lo = sumsAt(k);
		if (t === 0) {
			at = pickFromSums(lo);
		} else {
			const hi = sumsAt(k + 1);
			const sums = new Float64Array(SUMS);
			for (let j = 0; j < SUMS; j++) {
				sums[j] = lo[j]! + t * (hi[j]! - lo[j]!);
			}
			at = pickFromSums(sums);
		}
		if (outlook.pickLines.size >= PICK_LINES_KEPT) {
			outlook.pickLines.clear();
		}
		outlook.pickLines.set(key, at);
	}
	return at ?? undefined;
};

const PICK_LINES_KEPT = 20_000;

// A team's points toward a draft's COLA draw against the average team's,
// rounded to cache on: what it has plus what each season until then adds,
// for the teams outside the last three playoff rounds (those inside lose
// theirs, which is left out).
const colaRatio = (
	cola: NonNullable<LeagueOutlook["cola"]>,
	dp: PickLike,
	season: number,
	path: boolean,
) => {
	if (path) {
		const ratio = cola.path?.get(dp.originalTid)?.get(dp.season as number);
		if (ratio !== undefined) {
			return ratio;
		}
	}
	const added =
		cola.alpha * ((dp.season as number) - season + (cola.addNow ? 1 : 0));
	const mean = cola.meanPoints + added;
	if (mean <= 0) {
		return 1;
	}
	return (
		Math.round((20 * ((cola.points.get(dp.originalTid) ?? 0) + added)) / mean) /
		20
	);
};

// Whether this team prices COLA draws by each team's path (colaPaths).
const colaPathFor = (outlook: Pick<LeagueOutlook, "cola">, tid: number) =>
	outlook.cola?.path !== undefined && outlookSettingFor(tid, "colaPath");

// A team's chance of winning each drawn pick under COLA, by its points against
// the average's in the draw.
const colaWins = (cola: NonNullable<LeagueOutlook["cola"]>, ratio: number) => {
	const others = cola.numLottery - 1;
	const win: number[] = [];
	let left = 1;
	for (let j = 0; j < cola.numPicks; j++) {
		const p = ratio > 0 ? ratio / (ratio + others - j) : 0;
		win.push(left * p);
		left *= 1 - p;
	}
	return { win, left };
};

// Where a pick in the first round lands from each place its team finishes in,
// under COLA, by its team's points against the average's (0 out of the draw):
// its chance of each drawn pick against the other teams in the draw, else
// its place among the rest by record, behind the winners - who come from the
// teams below it about as often as from those above.
const colaPicks = (
	cola: NonNullable<LeagueOutlook["cola"]>,
	n: number,
	ratio: number,
) => {
	let rows = cola.matrices.get(ratio);
	if (rows) {
		return rows;
	}
	const { numLottery, numPicks } = cola;
	const others = numLottery - 1;
	const { win, left } = colaWins(cola, ratio);
	rows = [];
	for (let k = 0; k < n; k++) {
		const row = new Array<number>(n).fill(0);
		if (k >= numLottery || others <= numPicks) {
			row[k] = 1;
		} else {
			for (const [j, p] of win.entries()) {
				row[j]! += p;
			}
			const at = Math.min(n - 1, k + numPicks * (1 - k / others));
			const lo = Math.floor(at);
			row[lo]! += left * (1 - (at - lo));
			if (lo + 1 < n) {
				row[lo + 1]! += left * (at - lo);
			}
		}
		rows.push(row);
	}
	cola.matrices.set(ratio, rows);
	return rows;
};

// TIERED. Where each team stands toward the tiered draw: its straight
// seasons without a top 7 pick or a conference finals trip (the bonus's
// count, tiered.ts) toward the first draw still to come, and which draw that
// is - this season's until its lottery has run.
export type TieredOutlook = {
	dry: Map<number, number>;
	next: Map<number, number>;
	// The teams in this season's conference finals, once its playoffs are
	// over (they start over whatever the draw does).
	finalFour: Set<number>;
	numLottery: number;
	numPicks: number;
	balls: number[];
	bonus: number;
	// Each team's balls against the others' in the draw, as its path there
	// would leave them (tieredPaths): by team, then by draft.
	path?: Map<number, Map<number, number>>;
};

const tieredState = async (
	teams: readonly Team[],
	season: number,
): Promise<TieredOutlook> => {
	const numRounds = g.get("numGamesPlayoffSeries", "current").length;
	const numLottery = Math.min(
		teams.length,
		Math.max(
			TIERED_NUM_TO_PICK,
			teams.length - getNumTieredFinalFour(numRounds),
		),
	);
	const dry = new Map<number, number>();
	const next = new Map<number, number>();
	for (const t of teams) {
		const state =
			t.draftLottery?.type === "tiered" ? t.draftLottery : undefined;
		dry.set(t.tid, state?.dryYears ?? 0);
		next.set(t.tid, state?.season === season ? season + 1 : season);
	}
	const finalFour = new Set<number>();
	if (g.get("phase") > PHASE.PLAYOFFS) {
		const needed = Math.max(0, numRounds - 2);
		for (const ts of await idb.cache.teamSeasons.indexGetAll(
			"teamSeasonsBySeasonTid",
			[[season], [season, "Z"]],
		)) {
			if (ts.playoffRoundsWon >= needed) {
				finalFour.add(ts.tid);
			}
		}
	}
	return {
		dry,
		next,
		finalFour,
		numLottery,
		numPicks: TIERED_NUM_TO_PICK,
		balls: getTieredChances(numLottery),
		bonus: TIERED_BONUS_PER_DRY_YEAR,
	};
};

// A pick's team's balls against the average in its draw, rounded to cache
// on: its path's if worked out, else its count now plus a season for each
// draw before this one, against the league's the same way.
const tieredRatio = (tiered: TieredOutlook, dp: PickLike) => {
	const d = dp.season as number;
	const fromPath = tiered.path?.get(dp.originalTid)?.get(d);
	if (fromPath !== undefined) {
		return fromPath;
	}
	const count = (tid: number) =>
		(tiered.dry.get(tid) ?? 0) + Math.max(0, d - (tiered.next.get(tid) ?? d));
	let total = 0;
	for (const tid of tiered.dry.keys()) {
		total += 1 + tiered.bonus * count(tid);
	}
	const mean = total / Math.max(1, tiered.dry.size);
	return (
		Math.round((20 * (1 + tiered.bonus * count(dp.originalTid))) / mean) / 20
	);
};

// Where a pick in the first round lands from each place its team goes into
// the draft in, under the tiered lottery, its team's balls `ratio` times its
// tier's against everybody else at theirs: the game's own odds
// (getDraftLotteryProbs), worked out once for any league of this size.
const tieredMatrices = new Map<string, number[][]>();
const tieredPicks = (tiered: TieredOutlook, n: number, ratio: number) => {
	const key = `${n}:${tiered.numLottery}:${tiered.numPicks}:${ratio}`;
	let rows = tieredMatrices.get(key);
	if (rows) {
		return rows;
	}
	rows = [];
	for (let k = 0; k < n; k++) {
		let row: number[] | undefined;
		if (k < tiered.numLottery) {
			const result = tiered.balls.map((balls, i) => ({
				tid: i,
				originalTid: i,
				chances: i === k ? balls * ratio : balls,
				pick: undefined,
				dpid: i,
			}));
			const probs = getDraftLotteryProbs(
				{ season: 0, draftType: "tiered", result } as any,
				"tiered",
				tiered.numPicks,
			).probs?.[k];
			if (probs) {
				row = new Array<number>(n).fill(0);
				for (const [j, p] of probs.entries()) {
					row[j] = p ?? 0;
				}
			}
		}
		if (!row) {
			row = new Array<number>(n).fill(0);
			row[k] = 1;
		}
		rows.push(row);
	}
	if (tieredMatrices.size >= 500) {
		tieredMatrices.clear();
	}
	tieredMatrices.set(key, rows);
	return rows;
};

// Tiered: each team's bonus toward each draft's draw, carried along its own
// path there. A season in the conference finals or a top 7 pick wipes it,
// any other adds one - expected, by the chance of each finish the season sims
// give (`finishes`, by outlook year from `first`) and of a top 7 pick from
// where its own pick is expected to go into that draft (`placeOf`). A draw
// goes by a team's balls against the average of the teams likely to be in
// it. Counted as if it only grew, a team that lands a top 7 pick every other
// season was priced as if it never would.
export const tieredPaths = ({
	tiered,
	finishes,
	placeOf,
	numTeams,
	first,
	lastDraft,
	numPlayoffRounds,
}: {
	tiered: TieredOutlook;
	finishes: Map<number, number[][]>;
	placeOf: (tid: number, d: number) => number;
	numTeams: number;
	first: number;
	lastDraft: number;
	numPlayoffRounds: number;
}) => {
	const tids = [...tiered.dry.keys()];
	const needed = Math.max(0, numPlayoffRounds - 2);
	const count = new Map<number, number>();
	const path = new Map(tids.map((tid) => [tid, new Map<number, number>()]));
	const start = Math.min(...tids.map((tid) => tiered.next.get(tid)!));
	for (let d = start; d <= lastDraft; d++) {
		const inDraw = new Map<number, number>();
		for (const tid of tids) {
			if (d === tiered.next.get(tid)) {
				count.set(tid, tiered.dry.get(tid)!);
			}
			let finalFour = 0;
			if (d < first) {
				finalFour = tiered.finalFour.has(tid) ? 1 : 0;
			} else {
				const odds = finishes.get(tid)?.[Math.min(OUTLOOK_YEARS, d - first)];
				if (odds) {
					for (const [i, q] of odds.entries()) {
						// i - 1 series won, 0 out of the playoffs.
						if (i - 1 >= needed) {
							finalFour += q;
						}
					}
				}
			}
			inDraw.set(tid, 1 - finalFour);
		}
		let weight = 0;
		let total = 0;
		for (const tid of tids) {
			if (count.has(tid)) {
				weight += inDraw.get(tid)!;
				total += inDraw.get(tid)! * (1 + tiered.bonus * count.get(tid)!);
			}
		}
		const mean = weight > 0 ? total / weight : 1;
		for (const tid of tids) {
			const c = count.get(tid);
			if (c === undefined) {
				continue;
			}
			const ratio = Math.round((20 * (1 + tiered.bonus * c)) / mean) / 20;
			path.get(tid)!.set(d, ratio);
			// Its chance of a top 7 pick, from where it is expected to go in.
			const rows = tieredPicks(tiered, numTeams, ratio);
			const at = Math.min(numTeams - 1, Math.max(0, placeOf(tid, d)));
			const lo = Math.floor(at);
			const hi = Math.min(numTeams - 1, lo + 1);
			const top = (k: number) => {
				let p = 0;
				for (let j = 0; j < tiered.numPicks; j++) {
					p += rows[k]![j]!;
				}
				return p;
			};
			const top7 = top(lo) + (at - lo) * (top(hi) - top(lo));
			const out = inDraw.get(tid)!;
			count.set(tid, (c + 1) * out * (1 - top7));
		}
	}
	return path;
};

// A drafted player's chance of re-signing when his rookie deal runs out, for
// pricing a pick by its player (most stay: arena, about 95%).
const ROOKIE_RETENTION = 0.95;

// A prospect as he would be once drafted with this pick: on its rookie deal.
const asDrafted = (p: Player, round: number, slot: number, season: number) => {
	const salary = pickSalaries()({ slot, round, years: 1, ovr: 0 });
	return {
		...p,
		contractDemand: {
			amount: salary,
			exp: season + getRookieContractLength(round),
			rookie: true,
		},
	} as Player;
};

// Where one of this draft's picks is among those still to be made, once the
// class is known and the order set. Undefined for a pick the board does not
// price.
const classPlaceOf = (board: ClassBoard | undefined, dp: PickLike) =>
	board && dp.season === board.season && dp.pick > 0
		? board.places.get(`${dp.round}:${dp.pick}`)
		: undefined;

// Whether a pick is priced as one of the class's players (classPickAt).
export const isClassPick = (
	outlook: Pick<LeagueOutlook, "classBoard">,
	dp: PickLike,
) => classPlaceOf(outlook.classBoard, dp) !== undefined;

// The prospect each of these picks of this draft is read as by the team
// holding them. A PICK IS A CHOICE: of whoever the board leaves for it - all
// but as many as pick before it, best first by what each is generally worth -
// the one the team wants most (ClassBoard.wants), as it will choose when it is
// up; its picks one after another, nobody twice, nor anybody on its roster
// already (a prospect it is weighing). So whoever a pick can get,
// every pick before it can: read as the one prospect the board has going
// there, the 16th pick was worth more than the 5th to teams it had an older,
// readier one for, and they turned the 5th down for it (the owner's league,
// 2028 draft). Every team reads the prospects exactly as they are (the owner,
// 2026-11-30: "all cpus should be reading exact player attributes ... but
// teams have different needs"), so they differ only by what each needs. Read
// with no team, the board's own at that place.
// Undefined for a pick the board does not price, null for one with nobody
// left - or nobody who would do the team any good.
export const classReadsOf = (
	outlook: Pick<LeagueOutlook, "classBoard">,
	picks: readonly PickLike[],
	holder?: number,
	players: readonly Pick<Player, "pid">[] = [],
	by: WantedFor = "goal",
): (Player | null | undefined)[] => {
	const reads = new Array<Player | null | undefined>(picks.length).fill(
		undefined,
	);
	const board = outlook.classBoard;
	if (!board) {
		return reads;
	}
	const places: { i: number; k: number }[] = [];
	for (const [i, dp] of picks.entries()) {
		if (dp.readAs) {
			reads[i] = dp.readAs;
			continue;
		}
		const k = classPlaceOf(board, dp);
		if (k !== undefined) {
			places.push({ i, k });
		}
	}
	if (places.length === 0) {
		return reads;
	}
	if (holder === undefined) {
		for (const { i, k } of places) {
			reads[i] = board.prospects[k] ?? null;
		}
		return reads;
	}
	places.sort((a, b) => a.k - b.k);
	// As many as there are picks left: nobody takes the rest.
	const wanted = Math.min(board.prospects.length, board.order.length);
	const taken = new Set<Player>();
	for (const { i, k } of places) {
		let best: Player | null = null;
		let most = board.wants ? 0 : Number.NEGATIVE_INFINITY;
		for (let j = k; j < wanted; j++) {
			const p = board.prospects[j]!;
			const want = board.wants?.(holder, p, by) ?? -j;
			if (
				want > most &&
				!taken.has(p) &&
				!players.some((x) => x.pid === p.pid)
			) {
				best = p;
				most = want;
			}
		}
		if (best) {
			taken.add(best);
		}
		reads[i] = best;
	}
	return reads;
};

// The prospect one of this draft's picks is read as, alone (classReadsOf).
export const classReadOf = (
	outlook: Pick<LeagueOutlook, "classBoard">,
	dp: PickLike,
	holder?: number,
) => classReadsOf(outlook, [dp], holder)[0];

// One of this draft's picks, as the player it is read as (classReadOf) -
// undefined for a pick the board does not price, null for one with nobody
// left.
const classPickAt = (
	outlook: Omit<LeagueOutlook, "teams" | "titleCurves" | "playoffCurves">,
	dp: PickLike,
	y: number,
	boom = false,
	holder?: number,
	read?: Player | null,
): PickAt | null | undefined => {
	const board = outlook.classBoard;
	const p = read === undefined ? classReadOf(outlook, dp, holder) : read;
	if (!board || p === undefined) {
		return undefined;
	}
	const key = `class:${board.version}:${p?.pid ?? "-"}:${dp.round}:${dp.pick}:${y}${boom ? ":B" : ""}`;
	let at = outlook.pickLines.get(key);
	if (at === undefined) {
		if (!p) {
			at = null;
		} else {
			const slot = (dp.round - 1) * outlook.numTeams + dp.pick - 1;
			const drafted = asDrafted(p, dp.round, slot, board.season);
			const line = computeSeasonLine(
				drafted,
				outlook.season,
				outlook.offset,
				y,
				0,
				ROOKIE_RETENTION,
				boom,
			);
			const years = outlookSeason(outlook, y) - board.season;
			const paid = (half: { availability: number; valueNoPot: number }) =>
				half.availability *
				pickSalaries()({ slot, round: dp.round, years, ovr: half.valueNoPot });
			at = {
				line,
				salary: paid(line),
				halfSalaries: line.halves
					? [paid(line.halves[0]!), paid(line.halves[1]!)]
					: undefined,
			};
		}
		outlook.pickLines.set(key, at);
	}
	return at;
};

// A draft still to come whose class is already in the league - its prospects
// as Draft Scouting shows them, best first by what each is generally worth,
// as the class board ranks them. A pick in it is priced by who would go where
// it lands, like this draft's from the lottery on (classPickAt): a strong
// class's picks are not to be had at the average, nor a weak one's sold at it.
export type KnownClass = {
	season: number;
	prospects: { p: Player; projection: RatingsProjection }[];
	// Per round and seasons after the draft, as slotsFor.
	slots: Map<string, (number[] | undefined)[][]>;
};

// The class a pick is priced by, if any: a draft beyond the one whose order is
// set, with a class in the league, for a team that prices picks so.
const knownClassFor = (
	outlook: Pick<LeagueOutlook, "knownClasses">,
	dp: PickLike,
	holder?: number,
) =>
	typeof dp.season === "number" &&
	outlookSettingFor(holder ?? dp.originalTid, "knownClasses")
		? outlook.knownClasses?.get(dp.season)
		: undefined;

// Prospects in the pool keep their draft-day ratings until they are drafted
// (newPhasePreseason), so each is projected from his draft on - once per
// league, by what he is.
const prospectProjections = new Map<string, RatingsProjection>();
let prospectProjectionsLid: number | undefined;
const projectProspect = (p: Player) => {
	const lid = g.get("lid");
	if (lid !== prospectProjectionsLid || prospectProjections.size > 10_000) {
		prospectProjections.clear();
		prospectProjectionsLid = lid;
	}
	const r = last(p.ratings);
	const draft = p.draft.year;
	const key = `${p.pid}:${draft}:${r.season}:${r.ovr}:${r.pot}:${r.fuzz}`;
	let projection = prospectProjections.get(key);
	if (!projection) {
		projection = projectRatings({
			ratings: r,
			age: draft - p.born.year,
			years: OUTLOOK_YEARS + 1,
			samples: samplesFor(draft - p.born.year),
			seed: seedFor(p.pid, draft),
			measure: lineMeasure,
		});
		prospectProjections.set(key, projection);
	}
	return projection;
};

// A prospect's line `years` seasons after his draft (1 his rookie season),
// drafted in this round: there for his rookie deal, then as likely to stay as
// a drafted player is.
const prospectLine = (
	projection: RatingsProjection,
	years: number,
	round: number,
	boom = false,
) =>
	lineFromProjection(
		projection,
		Math.min(projection.ovr.length - 1, years),
		years > getRookieContractLength(round) ? ROOKIE_RETENTION : 1,
		boom,
	);

// The classes of the drafts still to come that are already in the league: from
// the next one whose order is not set to the last with picks.
const buildKnownClasses = async ({
	season,
	numTeams,
	numRounds,
	lastPickSeason,
}: {
	season: number;
	numTeams: number;
	numRounds: number;
	lastPickSeason: number;
}) => {
	const classes = new Map<number, KnownClass>();
	const phase = g.get("phase");
	const first = phase >= PHASE.DRAFT_LOTTERY ? season + 1 : season;
	const prospects = (
		await idb.cache.players.indexGetAll("playersByTid", PLAYER.UNDRAFTED)
	).filter((p) => p.draft.year >= first && p.draft.year <= lastPickSeason);
	const numPicks = numTeams * numRounds;
	for (let draft = first; draft <= lastPickSeason; draft++) {
		// The best by the game's own value are the ones worth projecting.
		const pool = prospects
			.filter((p) => p.draft.year === draft)
			.sort((a, b) => b.value - a.value || a.pid - b.pid)
			.slice(0, 2 * numPicks);
		if (pool.length === 0) {
			continue;
		}
		const ranked = pool
			.map((p) => {
				const projection = projectProspect(p);
				// What he is generally worth, as buildClassBoard: his value over
				// a replacement each season after the draft, each half of his
				// careers as far as it is above one.
				let worth = 0;
				for (let y = 1; y <= OUTLOOK_YEARS + 1; y++) {
					const line = prospectLine(projection, y, 1);
					for (const half of line.halves ?? [line]) {
						worth +=
							0.9 ** (y - 1) *
							half.availability *
							Math.max(0, valueOverReplacement(half));
					}
				}
				return { p, projection, worth };
			})
			.sort((a, b) => b.worth - a.worth || a.p.pid - b.p.pid);
		classes.set(draft, {
			season: draft,
			prospects: ranked.map(({ p, projection }) => ({ p, projection })),
			slots: new Map(),
		});
	}
	return classes;
};

// What the player each place in a round of a known class becomes, `years`
// after its draft, as slotsFor: the prospect who would go there.
const knownSlots = (
	known: KnownClass,
	n: number,
	round: number,
	years: number,
	boom = false,
) => {
	const key = `${n}:${round}:${years}:${g.get("salaryCap")}:${g.get("minContract")}:${g.get("maxContract")}${boom ? ":B" : ""}`;
	let slots = known.slots.get(key);
	if (!slots) {
		const pickSalary = pickSalaries();
		slots = [];
		for (let k = 0; k < n; k++) {
			const slot = (round - 1) * n + k;
			const prospect = known.prospects[slot];
			if (!prospect) {
				slots.push([undefined, undefined, undefined]);
				continue;
			}
			const line = prospectLine(prospect.projection, years, round, boom);
			const rowOf = (x: StrengthPlayer & { availability: number }) => {
				const a = x.availability;
				return a > 0
					? [
							a,
							a * x.roleFree,
							a * x.offense,
							a * x.usage,
							a * x.valueNoPot,
							a * pickSalary({ slot, round, years, ovr: x.valueNoPot }),
						]
					: undefined;
			};
			slots.push([
				rowOf(line),
				line.halves ? rowOf(line.halves[0]!) : undefined,
				line.halves ? rowOf(line.halves[1]!) : undefined,
			]);
		}
		known.slots.set(key, slots);
	}
	return slots;
};

// The draft class, best first by what each prospect is generally worth - his
// value over a replacement each season, for as long as he is expected to be
// around, five seasons out counting about 60% of the next - and the picks
// still to be made. Built from the draft lottery to the end of the draft.
export const buildClassBoard = async (
	outlook: Omit<LeagueOutlook, "teams" | "titleCurves" | "playoffCurves">,
): Promise<ClassBoard | undefined> => {
	const phase = g.get("phase");
	if (phase !== PHASE.DRAFT_LOTTERY && phase !== PHASE.DRAFT) {
		return undefined;
	}
	const season = g.get("season");
	const order = (
		await idb.cache.draftPicks.indexGetAll("draftPicksBySeason", season)
	)
		.filter((dp) => dp.pick > 0)
		.sort((a, b) => a.round - b.round || a.pick - b.pick);
	if (order.length === 0) {
		return undefined;
	}
	const prospects = (
		await idb.cache.players.indexGetAll("playersByTid", PLAYER.UNDRAFTED)
	).filter((p) => p.draft.year === season);
	const worth = new Map<number, number>();
	for (const p of prospects) {
		const drafted = asDrafted(p, 1, outlook.numTeams, season);
		let sum = 0;
		for (let y = 0; y <= OUTLOOK_YEARS; y++) {
			const line = computeSeasonLine(
				drafted,
				outlook.season,
				outlook.offset,
				y,
				0,
				ROOKIE_RETENTION,
			);
			// A season he would be cut is worth nothing, not less: each half
			// of his careers counts as far as it is above a replacement.
			for (const half of line.halves ?? [line]) {
				sum +=
					0.9 ** y *
					half.availability *
					Math.max(0, valueOverReplacement(half));
			}
		}
		worth.set(p.pid, sum);
	}
	return {
		version: ++classBoardVersion,
		season,
		prospects: prospects.sort(
			(a, b) => worth.get(b.pid)! - worth.get(a.pid)! || a.pid - b.pid,
		),
		wants: outlook.classBoard?.wants,
		order: order.map((dp) => `${dp.round}:${dp.pick}`),
		places: new Map(order.map((dp, k) => [`${dp.round}:${dp.pick}`, k])),
	};
};

let classBoardVersion = 0;

// What the player each place in a round becomes, `years` after its draft,
// as pickSums adds them up: for the line, then its worse and its better
// half (if any), the chance he is worth a roster place, then roleFree,
// offense, usage, overall and salary each times that chance - only the
// players worth keeping are paid. The same for every pick and every outlook
// while the league's salaries stand.
const slotPlayers = new Map<string, (number[] | undefined)[][]>();
const slotsFor = (
	n: number,
	numPicks: number,
	round: number,
	years: number,
	boom = false,
) => {
	const key = `${n}:${numPicks}:${round}:${years}:${g.get("salaryCap")}:${g.get("minContract")}:${g.get("maxContract")}${boom ? ":B" : ""}`;
	let slots = slotPlayers.get(key);
	if (!slots) {
		const pickSalary = pickSalaries();
		slots = [];
		for (let k = 0; k < n; k++) {
			const slot = (round - 1) * n + k;
			const p = pickPlayer({ slot, numPicks, years, boom });
			const rowOf = (x: StrengthPlayer & { availability: number }) => {
				const a = x.availability;
				return a > 0
					? [
							a,
							a * x.roleFree,
							a * x.offense,
							a * x.usage,
							a * x.valueNoPot,
							a * pickSalary({ slot, round, years, ovr: x.valueNoPot }),
						]
					: undefined;
			};
			slots.push([
				rowOf(p),
				p.halves ? rowOf(p.halves[0]!) : undefined,
				p.halves ? rowOf(p.halves[1]!) : undefined,
			]);
		}
		slotPlayers.set(key, slots);
	}
	return slots;
};

// The chance of each pick in a round, for a pick expected `center` places in
// (`spread` the error in that), then moved by the lottery - the chance of
// each pick in the round from each place a team finishes.
const landing = (
	n: number,
	center: number,
	spread: number,
	lottery?: readonly (readonly number[])[],
) => {
	// The chance of each place in the round, the ends taking what lies beyond.
	let weights: number[] = [];
	if (spread > 0) {
		for (let k = 0; k < n; k++) {
			const below = k === 0 ? 0 : normalCdf((k - 0.5 - center) / spread);
			const above = k === n - 1 ? 1 : normalCdf((k + 0.5 - center) / spread);
			weights.push(above - below);
		}
	} else {
		for (let k = 0; k < n; k++) {
			weights.push(k === Math.round(center) ? 1 : 0);
		}
	}
	// Then where the lottery takes each finish.
	if (lottery && lottery.length === n) {
		const picks = new Array<number>(n).fill(0);
		for (const [k, w] of weights.entries()) {
			if (w > 0) {
				for (const [pick, p] of lottery[k]!.entries()) {
					picks[pick]! += w * p;
				}
			}
		}
		weights = picks;
	}
	return weights;
};

// Where a pick's team is expected to finish in its round, place by place:
// the chance of each, before any lottery.
export const finishWeights = (outlook: LeagueOutlook, dp: PickLike) =>
	placeWeights(
		outlook,
		dp,
		expectedPlace(outlook, dp),
		draftPlaceSpread(outlook, dp),
	);

// THE FINISH, RANKED (outlookSettings.rankedFinish). Each place in a draft is
// some team's, once: a team's finish is drawn around where it is expected
// to finish, and so is every other team's, and its place is how many of
// them finish worse. A bell curve around each team on its own put too
// little at either end - a middling team several drafts out is about as
// likely to finish anywhere, and a good team to fall apart - and summed over
// the league gave out four top-five picks a draft, not five. In League 12
// played on six seasons twice (840 projections, 2026-11-20), a good team's
// own first one or two drafts out was given a 2.5-5% chance of the top
// five and landed there 7.5-10% of the time; ranked, every draft out was
// read better (log-likelihood 0.03-0.06 a pick), at the same spread.
const rankFieldOf = (
	outlook: Pick<
		LeagueOutlook,
		"draftPlace" | "finalPlace" | "season" | "offset" | "numTeams" | "progress"
	>,
) => {
	const field = new Map<number, Map<number, number>>();
	const first = outlookSeason(outlook, 0);
	for (let d = first; d <= first + OUTLOOK_YEARS + 1; d++) {
		const places = new Map<number, number>();
		for (const tid of outlook.draftPlace.keys()) {
			places.set(
				tid,
				expectedPlace(outlook, {
					originalTid: tid,
					season: d,
					round: 1,
					pick: 0,
				}),
			);
		}
		field.set(d, places);
	}
	return field;
};

// A team's own draw, on a fine grid of the standard normal out to six
// apart: each place's chance hangs on how likely the others are to finish
// worse, which changes fast both where teams are alike (24 Gauss-Hermite
// nodes gave each of 30 like teams a 3.0% chance of each place, not 3.3%)
// and far out (64 even chances missed a good team's chance to collapse).
const RANK_NODES = (() => {
	const steps = 120;
	const dz = 12 / steps;
	const nodes = Array.from({ length: steps }, (_, i) => {
		const z = -6 + (i + 0.5) * dz;
		return { z, w: Math.exp((-z * z) / 2) };
	});
	const total = nodes.reduce((a, x) => a + x.w, 0);
	return nodes.map((x) => ({ z: x.z, w: x.w / total }));
})();

// A team expected at `center` among `others`, each drawn with `spread`
// about its own expected place: the chance of each place, 0 the worst.
export const rankedLanding = (
	n: number,
	center: number,
	spread: number,
	others: readonly number[],
) => {
	const weights = new Array<number>(n).fill(0);
	const below = new Float64Array(others.length + 1);
	for (const { z, w } of RANK_NODES) {
		const q = center + spread * z;
		below.fill(0);
		below[0] = 1;
		for (let j = 0; j < others.length; j++) {
			const p = normalCdf((q - others[j]!) / spread);
			for (let m = j + 1; m > 0; m--) {
				below[m] = below[m]! * (1 - p) + below[m - 1]! * p;
			}
			below[0] = below[0]! * (1 - p);
		}
		for (let m = 0; m <= others.length; m++) {
			weights[Math.min(n - 1, m)]! += w * below[m]!;
		}
	}
	const total = weights.reduce((a, x) => a + x, 0);
	return weights.map((x) => x / total);
};

// Where a pick's team finishes, place by place - ranked against the league
// (rankedFinish) where the outlook has the field for its draft - and then,
// if given, where the lottery takes each finish.
const rankedCache = new WeakMap<object, Map<string, number[]>>();
const placeWeights = (
	outlook: Pick<LeagueOutlook, "numTeams" | "rankField" | "pickLines">,
	dp: PickLike,
	center: number,
	spread: number,
	lottery?: readonly (readonly number[])[],
) => {
	const field =
		spread > 0 && typeof dp.season === "number"
			? outlook.rankField?.get(dp.season)
			: undefined;
	if (!field) {
		return landing(outlook.numTeams, center, spread, lottery);
	}
	let cache = rankedCache.get(outlook.pickLines);
	if (!cache) {
		cache = new Map();
		rankedCache.set(outlook.pickLines, cache);
	}
	const at = Math.round(center * 1000) / 1000;
	const key = `${dp.season}:${dp.originalTid}:${at}:${spread}`;
	let weights = cache.get(key);
	if (!weights) {
		const others: number[] = [];
		for (const [tid, place] of field) {
			if (tid !== dp.originalTid) {
				others.push(place);
			}
		}
		weights = rankedLanding(outlook.numTeams, at, spread, others);
		if (cache.size >= PICK_LINES_KEPT) {
			cache.clear();
		}
		cache.set(key, weights);
	}
	if (!lottery || lottery.length !== weights.length) {
		return weights;
	}
	const picks = new Array<number>(weights.length).fill(0);
	for (const [k, w] of weights.entries()) {
		if (w > 0) {
			for (const [pick, p] of lottery[k]!.entries()) {
				picks[pick]! += w * p;
			}
		}
	}
	return picks;
};

// Where it lands, and what that adds up to, by pickLines' lifetime: the
// lottery is priced in it.
const landingCache = new WeakMap<object, Map<string, number[]>>();
const gridSums = new WeakMap<object, Map<string, Float64Array>>();

// Picks are priced at this many points to a place, and in between
// (pickLineAt).
const PLACE_GRID = 10;

// What a pick's player adds up to over where it may land: the line, then its
// worse and its better half, each chance, roleFree, offense, usage, overall
// and salary summed by the chance of each pick.
const SUMS = 18;
const pickSums = (
	outlook: Pick<LeagueOutlook, "numTeams" | "numRounds">,
	round: number,
	// The chance of each pick in the round (landing).
	weights: readonly number[],
	years: number,
	// Its draft's class, when it is priced by it.
	known?: KnownClass,
	boom = false,
) => {
	const n = outlook.numTeams;
	const numPicks = outlook.numRounds * n;
	const sums = new Float64Array(SUMS);
	const slots = known
		? knownSlots(known, n, round, years, boom)
		: slotsFor(n, numPicks, round, years, boom);
	for (const [k, w] of weights.entries()) {
		if (w < 1e-4) {
			continue;
		}
		const at = slots[k]!;
		for (let h = 0; h < 3; h++) {
			const row = at[h];
			if (row) {
				for (let j = 0; j < 6; j++) {
					sums[6 * h + j]! += w * row[j]!;
				}
			}
		}
	}
	return sums;
};

// The pick's player, from what he adds up to.
const pickFromSums = (sums: Float64Array): PickAt | null => {
	const lineOf = (at: number): SeasonLine => {
		const kept = sums[at]!;
		const ovr = sums[at + 4]! / kept;
		return {
			roleFree: sums[at + 1]! / kept,
			offense: sums[at + 2]! / kept,
			usage: sums[at + 3]! / kept,
			// Who he is is not known yet: a typical player of his overall.
			synergy: typicalSynergy(ovr),
			guard: TYPICAL_GUARD,
			forward: TYPICAL_FORWARD,
			valueNoPot: ovr,
			availability: kept,
		};
	};
	if (sums[0]! <= 0) {
		return null;
	}
	const line = lineOf(0);
	if (
		sums[6]! > 0 &&
		sums[12]! > 0 &&
		sums[16]! / sums[12]! - sums[10]! / sums[6]! >= UPSIDE_SPLIT
	) {
		line.halves = [lineOf(6), lineOf(12)];
		return {
			line,
			salary: sums[5]!,
			halfSalaries: [sums[11]!, sums[17]!],
		};
	}
	return { line, salary: sums[5]! };
};

// A player's rows on a team's roster (RosterRow), kept with his lines.
const playerRowsOf = (
	lines: PlayerLines,
	amount: number,
	how: number,
	asks: number,
) => {
	const had = lines.rows?.kept;
	if (had && had.amount === amount && had.how === how && had.asks === asks) {
		return lines.rows!;
	}
	const all = lines.seasons.kept;
	let kept = all.find(
		(x) => x.amount === amount && x.how === how && x.asks === asks,
	);
	if (!kept) {
		// (What players asked for before is of no more use.)
		lines.seasons.kept = all.filter((x) => x.asks === asks);
		kept = {
			amount,
			how,
			asks,
			deciding: notDecided(),
			underContract: [],
			past: [],
		};
		lines.seasons.kept.push(kept);
	}
	return (lines.rows = { kept, byYear: [] });
};

// A player's season y on a team's roster: his line, his salary, and past his
// contract, whether to let him go rather than re-sign him, as a pick's player
// past his rookie deal: each half on its own, paid as he is - gone from then on
// if the team lets him go, worse than a minimum player, the first season it may
// (wantedOnly). One too unlikely to be there to decide on is still gone once
// let go an earlier season (minor).
const playerRow = (
	p: Player,
	{ seasons, retention }: PlayerLines,
	kept: KeptRows,
	offset: number,
	y: number,
	marketSalary: (value: number) => number,
): RosterRow => {
	const { amount, how } = kept;
	const index = y + offset;
	const lineIf = (stays: number) =>
		computeSeasonLine(
			p,
			seasons.season,
			offset,
			y,
			seasons.gamesRemaining,
			stays,
			seasons.boom,
		);
	if (seasons.exp >= seasons.season + index) {
		let row = kept.underContract[y];
		if (!row) {
			const line = lineIf(1);
			row = {
				now: RosterLine.of(line, how),
				salary: index === 0 ? amount : line.availability * amount,
				options: NO_OPTIONS,
			};
			kept.underContract[y] = row;
		}
		return row;
	}
	const wanted = (how & 2) !== 0;
	let past = kept.past[y];
	if (!past) {
		const line = lineIf(1);
		if (wanted) {
			kept.gone ??= goneOf(line);
		}
		past = pastContractAt(
			line,
			kept.gone ?? "none",
			how,
			seasons.boom,
			marketSalary,
		);
		kept.past[y] = past;
	}
	// (This season he is on it, whatever his contract.)
	const chance = past.line.availability * (index === 0 ? 1 : retention);
	const there0 = past.halfAsks ? chance * past.shares[0] : 0;
	const there1 = past.halfAsks ? chance * past.shares[1] : 0;
	const { gone, split } = past;
	const availability =
		gone === "none" || !(chance > 0)
			? chance
			: gone === "whole"
				? 0
				: gone === "worse"
					? there1
					: there0;
	const oneThere = split ? there0 : availability;
	const now = new RosterLine(
		past.one && oneThere > 0 ? new PlayedLine(past.one, oneThere) : undefined,
		past.two && there1 > 0 ? new PlayedLine(past.two, there1) : undefined,
		how,
		split && gone !== "whole",
		undefined,
		past,
		chance,
	);
	const salary = index === 0 ? amount : availability * past.asks;
	if (!wanted || !(salary > 0)) {
		return { now, salary, options: NO_OPTIONS };
	}
	const key = veteranKey(p.pid);
	const minor = availability < VETERAN_OPTION_CHANCE;
	const { deciding } = kept;
	const of = { pick: key, deciding, minor, drafted: false, veteran: true };
	if (!split) {
		return {
			now,
			salary,
			options: [{ ...of, half: undefined, key, on: 0, salary }],
		};
	}
	const paid0 = there0 > 0 && gone !== "worse" ? past.halfAsks![0] : 0;
	const paid1 = there1 > 0 && gone !== "better" ? past.halfAsks![1] : 0;
	const total = paid0 + paid1;
	const keys = optionKeys(key);
	const options: LetGoOption[] = [];
	if (paid0 > 0) {
		options.push({
			...of,
			half: 0,
			key: keys[0],
			on: 1,
			salary: (salary * paid0) / total,
		});
	}
	if (paid1 > 0) {
		options.push({
			...of,
			half: 1,
			key: keys[1],
			on: 2,
			salary: (salary * paid1) / total,
		});
	}
	return { now, salary, options };
};

// How a team has its picks' players: how it plays its lines (howPlayed), and
// whether each is two halves (pickUpside).
const pickHow = (tid: number) =>
	howPlayed(tid) +
	(outlookSettingFor(tid, "upside") && outlookSettingFor(tid, "pickUpside")
		? 4
		: 0);

// The same for a pick's player, whom the team may cut for nothing straight
// after the draft, if he is not worth his place - not yet knowing which half he
// will turn out - and past his rookie deal may let go rather than pay that
// season, each half on its own where a line has them: by then the team knows
// which he turned out to be.
const pickRow = (
	at: PickAt,
	draft: unknown,
	round: number,
	key: string,
	season: number,
	how: number,
	deciding: Deciding,
): RosterRow => {
	const upside = (how & 4) !== 0;
	const halfSalaries = at.line.halves && upside ? at.halfSalaries : undefined;
	const salary = halfSalaries ? halfSalaries[0] + halfSalaries[1] : at.salary;
	const options: LetGoOption[] = [];
	if (typeof draft === "number") {
		const of = { pick: key, deciding, minor: false, veteran: false };
		const keys = optionKeys(key);
		options.push({
			...of,
			half: undefined,
			key: keys[2],
			on: 3,
			salary,
			drafted: true,
		});
		if (season - draft > getRookieContractLength(round)) {
			if (halfSalaries) {
				for (const half of [0, 1] as const) {
					options.push({
						...of,
						half,
						key: keys[half],
						on: half + 1,
						salary: halfSalaries[half],
						drafted: false,
					});
				}
			} else {
				options.push({
					...of,
					half: undefined,
					key,
					on: 0,
					salary,
					drafted: false,
				});
			}
		}
	}
	return {
		now: rosterLine(
			at.line.halves && !upside ? { ...at.line, halves: undefined } : at.line,
			how & 3,
		),
		salary,
		options,
	};
};

// Roster points of these players and picks, each season of the outlook, for a
// team - any team, real or hypothetical (a trade, a signing).
// `trading`, for a deal not yet made: how many players the team trades away
// in it, and its count so far, so the trade penalty's cost is priced.
export const teamPoints = (
	outlook: Omit<LeagueOutlook, "teams" | "titleCurves" | "playoffCurves">,
	tid: number,
	players: readonly Player[],
	picks: readonly PickLike[],
	trading?: { tradedAway: TradedAway; extra: number },
	// For explaining a deal: the cap room each season, as a share of the cap,
	// and the free agents it is expected to buy.
	refill?: (
		y: number,
		room: number,
		signings: readonly { valueNoPot: number; availability: number }[],
	) => void,
	// For the arena's checks: everyone the team is expected to have each
	// season, with the chance he is there.
	roster?: (
		y: number,
		lines: readonly (StrengthPlayer & { availability: number })[],
	) => void,
	// Whom the team lets go after their rookie deals, as decided on another
	// roster of its (letGo) - or false for nobody, for ranking rosters alone.
	known?: LetGoDecisions | false,
	// What a season's points are worth to the franchise, for deciding whom to
	// let go by it; points themselves without.
	worth?: (y: number, points: number) => number,
	// What a season's payroll costs the franchise at this much room, in the
	// same units as `worth` (payrollCost).
	spend?: (
		y: number,
		room: number,
		signings: readonly { valueNoPot: number; availability: number }[],
	) => number,
	// What a change in the team's record does to the players whose contracts
	// run out each season, and to the free agents its room buys (losingShifts).
	losing?: LosingShifts,
	// The points of the seasons the team builds toward, with the players it
	// will have added (LeagueOutlook.building): worked out when asked for.
	built?: (y: number, points: () => number) => void,
	// Leave out the points of those seasons as the roster stands (NaN).
	builtOnly?: boolean,
) => {
	const building = known === false ? undefined : outlook.building?.get(tid);
	// Each player's contract, read once: every season below asks for it.
	const payrollSeason = getPayrollSeason();
	const amounts = players.map((p) => amountOf(p, payrollSeason));
	const exps = players.map(lastSeasonOf);
	// On vanilla's rules a player's retention is his chance of being willing
	// (ensureRetention), not the offer market's chance of his staying.
	const vanillaStay = smartVanillaOn();
	const forecasts =
		losing && vanillaStay
			? forecastsFor(outlook, tid, losing.change)
			: undefined;
	const retentionFor = (p: Player, i: number) => {
		let r = retentionOf(outlook, p.pid, tid);
		const forecast = forecasts?.(retentionKey(p.pid, tid));
		if (forecast !== undefined) {
			r = forecast;
		} else if (losing) {
			const e = exps[i]! - outlookSeason(outlook, 0);
			const mood = e >= 0 ? (losing.mood[e] ?? 0) : 0;
			const stay = outlook.stays?.get(retentionKey(p.pid, tid));
			if (mood !== 0 && stay !== undefined) {
				const s = Math.min(1 - 1e-6, Math.max(1e-6, stay));
				const logit = Math.log(s / (1 - s)) + losing.slope * mood;
				const shifted = 1 / (1 + Math.exp(-logit));
				r = vanillaStay
					? Math.round(shifted * 1000) / 1000
					: keptFromStay(shifted, p, tid);
			}
		}
		return trading
			? Math.round(
					shiftRetention(
						r,
						moodShiftFromTrading(
							trading.tradedAway,
							trading.extra,
							exps[i]! - outlook.season,
						) * tradeMoodScale(p, tid),
					) * 1000,
				) / 1000
			: r;
	};
	const gamesRemaining = outlook.remaining.get(tid) ?? 0;
	const retention = players.map(retentionFor);
	const boom = outlookSettingFor(tid, "boom");
	const byPlayer = players.map((p, i) =>
		outlook.lines.of(p, outlook.season, gamesRemaining, retention[i]!, boom),
	);
	// Each season of his as the team's roster has him, kept with them.
	const how = howPlayed(tid);
	const marketSalary = marketSalaries();
	const asks = marketSalariesRead();
	const playerRows = byPlayer.map((of, i) =>
		playerRowsOf(of, amounts[i]!, how, asks),
	);
	const reads = classReadsOf(outlook, picks, tid, players);
	const byPick = picks.map((dp, i) =>
		pickYearsOf(outlook, dp, tid, reads[i]?.pid),
	);
	const howPicks = pickHow(tid);
	const pickRows = byPick.map((of) =>
		of.rows?.how === howPicks
			? of.rows
			: (of.rows = { how: howPicks, deciding: notDecided(), byYear: [] }),
	);
	// League settings, looked up once: nothing here can change them.
	const salaryCap = g.get("salaryCap");
	const byRecord = outlookSettingFor(tid, "roomByRecord");
	const buysAt = (s: SeasonState, room: number) =>
		boughtWith(room, s.winp, salaryCap, how, s.duringFreeAgency);
	const signingsAt = (s: SeasonState, room: number) =>
		signingsWith(room, s.duringFreeAgency, s.winp);
	// Every season's roster, before the team lets anyone go.
	const seasons = seasonStates;
	for (let y = 0; y <= OUTLOOK_YEARS; y++) {
		const season = outlookSeason(outlook, y);
		const state = seasons[y]!;
		const { lines } = state;
		for (let i = 0; i < players.length; i++) {
			const { byYear } = playerRows[i]!;
			const row = (byYear[y] ??= playerRow(
				players[i]!,
				byPlayer[i]!,
				playerRows[i]!.kept,
				outlook.offset,
				y,
				marketSalary,
			));
			lines[i] = row.now;
		}
		state.size = players.length;
		// Whom the team may let go that season, and what it has committed to pay:
		// first the players its picks are expected to have become by then, then
		// its own.
		state.choices = 0;
		state.committed = 0;
		for (let i = 0; i < picks.length; i++) {
			const { byYear } = byPick[i]!;
			let pick = byYear[y];
			if (pick === undefined) {
				pick = pickLineAt(outlook, picks[i]!, y, 0, tid, reads[i]) ?? null;
				byYear[y] = pick;
			}
			if (pick) {
				const dp = picks[i]!;
				const row = (pickRows[i]!.byYear[y] ??= pickRow(
					pick,
					dp.season,
					dp.round,
					pickKeyOf(dp),
					season,
					howPicks,
					pickRows[i]!.deciding,
				));
				commitTo(state, row, state.size);
				lines[state.size] = row.now;
				state.size += 1;
			}
		}
		for (const pick of futurePickLines(outlook, tid, y)) {
			if (pick.row?.how !== howPicks) {
				const key = futureKey(pick.season, pick.round);
				pick.row = {
					...pickRow(
						pick,
						pick.season,
						pick.round,
						key,
						season,
						howPicks,
						futureDecidingOf(key),
					),
					how: howPicks,
				};
			}
			commitTo(state, pick.row, state.size);
			lines[state.size] = pick.row.now;
			state.size += 1;
		}
		state.room = undefined;
		state.points = undefined;
		if (season >= outlook.firstRefillSeason) {
			for (let i = 0; i < players.length; i++) {
				commitTo(state, playerRows[i]!.byYear[y]!, i);
			}
			for (const row of outlook.deadMoney.get(tid) ?? []) {
				if (row.exp >= season) {
					state.committed += row.amount;
				}
			}
			state.duringFreeAgency =
				y === 0 && outlook.offset === 1 && g.get("phase") === PHASE.FREE_AGENCY;
			let winp = byRecord ? outlook.winShare?.get(tid)?.[y] : undefined;
			if (winp !== undefined && losing) {
				winp = Math.min(1, Math.max(0, winp + (losing.winp[y] ?? 0)));
			}
			state.winp = winp;
			state.room = salaryCap - state.committed;
		}
	}
	const builders = building?.map((added) => added && rosterLinesOf(added, how));
	if (known !== false && outlookSettingFor(tid, "letGo")) {
		letGo(
			tid,
			seasons,
			(s, room) =>
				playedPoints(
					tid,
					s.lines,
					s.size,
					buysAt(s, room).lines,
					builders?.[s.y],
				),
			buysAt,
			signingsAt,
			known,
			worth,
			spend,
		);
	}
	const out: number[] = [];
	for (let y = 0; y <= OUTLOOK_YEARS; y++) {
		const state = seasons[y]!;
		const { lines, room, points: known } = state;
		const buys = room === undefined ? NO_LINES : buysAt(state, room).lines;
		const signed =
			room !== undefined && (refill || roster) ? signingsAt(state, room) : [];
		if (room !== undefined) {
			refill?.(y, room / salaryCap, signed);
		}
		const { size } = state;
		roster?.(y, [...lines.slice(0, size).map((x) => x.line), ...signed]);
		const added = builders?.[y];
		if (added) {
			if (built) {
				const asBuilt = known === undefined ? lines.slice(0, size) : NO_LINES;
				built(
					y,
					() => known ?? playedPoints(tid, asBuilt, undefined, buys, added),
				);
			}
			if (builtOnly) {
				out.push(Number.NaN);
				continue;
			}
		}
		let points =
			(added ? undefined : known) ?? playedPoints(tid, lines, size, buys);
		// This season's playoffs count with everyone back who will be by then
		// (playoffWeight): a star out for the rest of the regular season is
		// still worth his playoffs. And with everyone as he'll be by then: a
		// young player still has the rest of his year of daily progs to come
		// (SeasonLine.playoffs).
		const weight = outlook.playoffWeight ?? 0;
		if (y === 0 && weight > 0) {
			let playoffLines: typeof lines | undefined;
			for (let i = 0; i < players.length; i++) {
				const { line } = lines[i]!;
				const out = players[i]!.injury.gamesRemaining;
				if (out <= 0 && !line.playoffs) {
					continue;
				}
				const back =
					out <= 0
						? line.availability
						: 1 -
							Math.min(
								1,
								Math.max(0, out - gamesRemaining) /
									Math.max(1, outlook.playoffGames ?? 1),
							);
				if (back !== line.availability || line.playoffs) {
					playoffLines ??= lines.slice(0, size);
					playoffLines[i] = lines[i]!.inPlayoffs(back);
				}
			}
			if (playoffLines) {
				points +=
					weight * (playedPoints(tid, playoffLines, undefined, buys) - points);
			}
		}
		out.push(points);
	}
	return out;
};

// The keys of whom a team may let go, made once each: they are asked for in
// every season of every roster priced.
// (Forgotten past a few thousand, as a long league's players come and go.)
const KEYS_KEPT = 20_000;
const veteranKeys = new Map<number, string>();
const veteranKey = (pid: number) => {
	let key = veteranKeys.get(pid);
	if (key === undefined) {
		if (veteranKeys.size >= KEYS_KEPT) {
			veteranKeys.clear();
		}
		key = `vet:${pid}`;
		veteranKeys.set(pid, key);
	}
	return key;
};
const futureKeys = new Map<number, string[]>();
const futureKey = (season: number, round: number) => {
	let bySeason = futureKeys.get(season);
	if (bySeason === undefined) {
		if (futureKeys.size >= KEYS_KEPT) {
			futureKeys.clear();
		}
		bySeason = [];
		futureKeys.set(season, bySeason);
	}
	return (bySeason[round] ??= `future:${season}:${round}`);
};
// His first half's, his second half's, and as just drafted.
const halfKeys = new Map<string, readonly [string, string, string]>();
const optionKeys = (key: string) => {
	let keys = halfKeys.get(key);
	if (keys === undefined) {
		if (halfKeys.size >= KEYS_KEPT) {
			halfKeys.clear();
		}
		keys = [`${key}:0`, `${key}:1`, `${key}:drafted`];
		halfKeys.set(key, keys);
	}
	return keys;
};

type LetGoOption = {
	// Which half, if just one.
	half: 0 | 1 | undefined;
	key: string;
	// The same as a place among his decisions: all of him, either half, and as
	// just drafted.
	on: number;
	deciding: Deciding;
	// The pick he was taken with: once he is cut, the later decisions on him
	// are moot. A player's own key past his contract, not a pick's player
	// (`veteran`, wantedOnly).
	pick: string;
	salary: number;
	// Too unlikely to be there to decide on that season (a veteran under
	// VETERAN_OPTION_CHANCE): only let go with an earlier season's decision.
	minor: boolean;
	// Cut for nothing, straight after the draft.
	drafted: boolean;
	veteran: boolean;
};

// What is decided on one player as a roster is worked out (letGo), shared by all
// his options in it: which of them are (`on`), and whether he is cut - on the
// roster last worked out, by its number - and where they start in each season's
// (SeasonState.options, theirs alone if they are his there).
type Deciding = {
	roster: number;
	decided: number;
	cut: boolean;
	from: number[];
};
const notDecided = (): Deciding => ({
	roster: 0,
	decided: 0,
	cut: false,
	from: new Array<number>(OUTLOOK_YEARS + 1).fill(0),
});
// Those of the picks past the last that exists, by futureKey: a few for each
// season, for good.
const futureDeciding = new Map<string, Deciding>();
const futureDecidingOf = (key: string) => {
	let deciding = futureDeciding.get(key);
	if (!deciding) {
		deciding = notDecided();
		futureDeciding.set(key, deciding);
	}
	return deciding;
};
let rostersDecided = 0;

// A veteran less likely than this to be there past his contract is not
// worth deciding on (wantedOnly): whichever way, he moves his team little,
// and trying every one cost more than twice as much as the rest of a
// roster's outlook.
const VETERAN_OPTION_CHANCE = 0.2;

// The line without the player, or without that half of him.
const withoutOption = (line: SeasonLine, half: 0 | 1 | undefined): SeasonLine =>
	half === undefined
		? { ...line, availability: 0, halves: undefined }
		: {
				...line,
				halves: line.halves!.map((x, k) =>
					k === half ? { ...x, availability: 0 } : x,
				),
			};

type Decision = { gone: boolean; room: number };
export type Decisions = Iterable<[string, Decision]> & {
	get(key: string): Decision | undefined;
	set(key: string, decision: Decision): unknown;
};
// Decisions laid over others: a deal's roster is decided on by all of its
// team's and a few of its own, and the team's were copied for each.
export class DecisionsOver {
	private readonly under: Decisions;
	readonly own: Map<string, Decision>;
	constructor(
		under: Decisions,
		own: Iterable<readonly [string, Decision]> = [],
	) {
		this.under = under;
		this.own = new Map(own);
	}
	get(key: string) {
		return this.own.get(key) ?? this.under.get(key);
	}
	set(key: string, decision: Decision) {
		this.own.set(key, decision);
	}
	// As they would be in one list: each in its place, those added last.
	[Symbol.iterator]() {
		const all = new Map(this.under);
		for (const [key, decision] of this.own) {
			all.set(key, decision);
		}
		return all.entries();
	}
}

// Whom a team lets go after their rookie deals, by pick (and half): decided on
// its roster as it stands (`record`), then the same in a deal's - unless the
// deal brings the pick in or moves the team's room that season. Deciding
// afresh on every roster a deal might leave it with cost more than pricing
// the deal.
export type LetGoDecisions = {
	// Whether he goes, and the team's room that season before it decided.
	decisions: Decisions;
	record: boolean;
	// Decisions it has are kept, and those it makes afresh added (the smart
	// CPU: a player a team would bring in, decided once on its roster with
	// him).
	addFresh?: boolean;
	// Whose decisions, by key, were gone by.
	looked?: Set<string>;
};

// One season of a team's outlook, as teamPoints works it out: its roster, and
// from the first season it refills, its cap room and what that room buys.
type SeasonState = {
	y: number;
	// The first `size` of these.
	lines: RosterLine[];
	size: number;
	// The players it may let go that season (the first `choices`), and where
	// each one's line is in the roster's.
	options: LetGoOption[];
	at: number[];
	choices: number;
	// What it has committed to pay.
	committed: number;
	room: number | undefined;
	// What its room buys depends on (boughtWith).
	winp: number | undefined;
	duringFreeAgency: boolean;
	// Its points once the room is filled, when worked out (letGo).
	points: number | undefined;
};
// Kept for the purpose and reused, one roster after another: made afresh, the
// lists were a third of all a market moment threw away. (Nothing teamPoints
// asks for works out another roster.)
const seasonStates = Array.from(
	{ length: OUTLOOK_YEARS + 1 },
	(_, y): SeasonState => ({
		y,
		lines: [],
		size: 0,
		options: [],
		at: [],
		choices: 0,
		committed: 0,
		room: undefined,
		winp: undefined,
		duringFreeAgency: false,
		points: undefined,
	}),
);

// A player it has, with his line there: his salary and whether to keep him.
const commitTo = (state: SeasonState, row: RosterRow, line: number) => {
	state.committed += row.salary;
	const { options } = row;
	if (options.length === 0) {
		return;
	}
	options[0]!.deciding.from[state.y] = state.choices;
	for (let k = 0; k < options.length; k++) {
		state.options[state.choices] = options[k]!;
		state.at[state.choices] = line;
		state.choices += 1;
	}
};

// What a season's room buys (signingsWith), kept for the rooms asked for most
// recently: deciding whom to let go asks for the same room many times, and so
// do a team's rosters. Not while free agency is under way, when it goes by who
// is left.
type Bought = {
	// (shareThatBuys, and winpThatBuys or -1.)
	share: number;
	record: number;
	how: number;
	// The better one's value.
	best: number;
	// Both, as played.
	lines: readonly PlayedAs[];
};
const BOUGHT_KEPT = 1 << 11;
const boughtKept: (Bought | undefined)[] = new Array(BOUGHT_KEPT).fill(
	undefined,
);
const boughtNumbers = new Float64Array(2);
const boughtBits = new Int32Array(boughtNumbers.buffer);
const boughtWith = (
	room: number,
	winp: number | undefined,
	salaryCap: number,
	how: number,
	duringFreeAgency: boolean,
) => {
	const share = shareThatBuys(room / salaryCap);
	const record = winp === undefined ? -1 : winpThatBuys(winp);
	boughtNumbers[0] = share;
	boughtNumbers[1] = record;
	let hash = 0;
	for (let i = 0; i < 4; i++) {
		hash = Math.imul(hash ^ boughtBits[i]!, 0x9e3779b1);
		hash ^= hash >>> 15;
	}

	const slot = hash & (BOUGHT_KEPT - 1);
	const had = boughtKept[slot];
	if (
		had &&
		had.share === share &&
		had.record === record &&
		had.how === how &&
		!duringFreeAgency
	) {
		return had;
	}

	const h = boughtWithRoom(room, duringFreeAgency, winp);
	const one = boughtAt(h, BOUGHT_ONE);
	const two = boughtAt(h, BOUGHT_TWO);
	const buys: Bought = {
		share,
		record,
		how,
		best: Math.max(one.valueNoPot, two.valueNoPot),
		lines: [new PlayedAs(playedLine(one, how), playedLine(two, how))],
	};
	if (!duringFreeAgency) {
		boughtKept[slot] = buys;
	}
	return buys;
};

// A roster's points alone, for ranking where teams finish: no picks, and
// nobody let go.
const rosterOnlyPoints = (
	outlook: Parameters<typeof teamPoints>[0],
	tid: number,
	players: readonly Player[],
) =>
	withInjuryView(leagueInjuryMode(), () =>
		teamPoints(
			outlook,
			tid,
			players,
			[],
			undefined,
			undefined,
			undefined,
			false,
		),
	);

// A team keeps a drafted player past his rookie deal only while it is better
// with him than with what his salary buys as cap room, over the seasons ahead
// - decided once, the first season it may let him go, as it is when the time
// comes (freeAgency.ts). A player let go is out of every season's `lines`
// from then on, and his salary is room.
// Without this, every pick's player was kept at what he asks: a mediocre
// one's second contract ate room that buys better, so a bad team was worse
// off for a second first-round pick.
const letGo = (
	tid: number,
	seasons: readonly SeasonState[],
	// A season's points with this much room, as its lines are, and what the room
	// buys.
	points: (s: SeasonState, room: number) => number,
	bought: (s: SeasonState, room: number) => Bought,
	signings: (
		s: SeasonState,
		room: number,
	) => readonly { valueNoPot: number; availability: number }[],
	known?: LetGoDecisions,
	worth: (y: number, points: number) => number = (_, x) => x,
	spend?: (
		y: number,
		room: number,
		signings: readonly { valueNoPot: number; availability: number }[],
	) => number,
) => {
	const minContract = g.get("minContract");
	const tolerance =
		outlookSettingFor(tid, "letGoRoomTolerance") * g.get("salaryCap");
	const pointsOf = (s: SeasonState) => (s.points ??= points(s, s.room!));
	// The same player in each season from y on - all of him, where a later
	// season has him as two halves (his future less certain the further
	// ahead it is): let go, he is gone for good. Without, a veteran let go
	// the season after his contract was back the season his line split, paid
	// his market salary out of the room - so a team was better off a few
	// seasons on for trading away an old player it would never have re-signed
	// (League 34: Denver gave DeRozan, 38, for a worse player, his 2029 at 40
	// a point of strength it would never pay).
	const inSeason = (s: SeasonState, o: LetGoOption): Ahead | undefined => {
		const { options, at, choices } = s;
		const { deciding, on } = o;
		const from = deciding.from[s.y]!;
		for (let k = from; k < choices && options[k]!.deciding === deciding; k++) {
			if (options[k]!.on === on) {
				return { s, o: options[k]!, i: at[k]! };
			}
		}
		if (o.half !== undefined) {
			return;
		}
		let halves: Ahead | undefined;
		for (let k = from; k < choices && options[k]!.deciding === deciding; k++) {
			const x = options[k]!;
			if (x.half !== undefined) {
				halves = {
					s,
					o: { ...o, salary: halves ? halves.o.salary + x.salary : x.salary },
					i: at[k]!,
				};
			}
		}
		return halves;
	};
	type Ahead = { s: SeasonState; o: LetGoOption; i: number };
	rostersDecided += 1;
	const roster = rostersDecided;
	const goFrom = (ahead: readonly Ahead[], freed: readonly number[] = []) => {
		if (ahead[0] && ahead[0].o.half === undefined) {
			ahead[0].o.deciding.cut = true;
		}
		for (let k = 0; k < ahead.length; k++) {
			const { s, o, i } = ahead[k]!;
			s.lines[i] = s.lines[i]!.withoutHim(o.half);
			s.room! += o.salary;
			s.points = freed[k];
		}
	};
	for (let y = 0; y < seasons.length; y++) {
		const now = seasons[y]!;
		if (now.room === undefined || now.choices === 0) {
			continue;
		}
		const room = now.room;
		let fresh: Ahead[] | undefined;
		for (let j = 0; j < now.choices; j++) {
			const o = now.options[j]!;
			const { deciding } = o;
			if (deciding.roster !== roster) {
				deciding.roster = roster;
				deciding.decided = 0;
				deciding.cut = false;
			}
			const bit = 1 << o.on;
			if (o.minor || deciding.decided & bit || deciding.cut) {
				continue;
			}
			deciding.decided |= bit;
			const before = known?.record ? undefined : known?.decisions.get(o.key);
			if (before && Math.abs(before.room - room) <= tolerance) {
				known!.looked?.add(o.key);
				if (before.gone) {
					const ahead: Ahead[] = [];
					for (let k = y; k < seasons.length; k++) {
						const there = inSeason(seasons[k]!, o);
						if (there) {
							ahead.push(there);
						}
					}
					goFrom(ahead);
				}
			} else {
				(fresh ??= []).push({ s: now, o, i: now.at[j]! });
				if (known?.record || known?.addFresh) {
					known.decisions.set(o.key, { gone: false, room });
				}
			}
		}
		if (!fresh) {
			continue;
		}
		const best = (room: number) => bought(now, room).best;
		// What letting him go from this season on is worth, and the team's
		// points each season without him.
		// Over this many seasons from now (for ranking them): the seasons
		// after, where he is gone too, are worked out again.
		const goneGain = (o: LetGoOption, seasonsAhead = Infinity) => {
			// (The seasons he is in, as far as they're looked at.)
			const ahead: Ahead[] = [];
			let gain = 0;
			const freed: number[] = [];
			// Every season ahead, by what it is worth to the franchise: on the
			// first few alone, it let young players go who were about to get
			// better. One worth more than his room the first season only gets
			// better - but a drafted player is not decided by that: what he
			// costs is room later on, nor a veteran, paid what he is worth.
			for (let k = y; k < seasons.length && ahead.length < seasonsAhead; k++) {
				const s = seasons[k]!;
				const there = inSeason(s, o);
				if (!there) {
					continue;
				}
				ahead.push(there);
				const kept = pointsOf(s);
				const was = s.lines[there.i]!;
				const freedRoom = s.room! + there.o.salary;
				s.lines[there.i] = was.withoutHim(there.o.half);
				const after = points(s, freedRoom);
				s.lines[there.i] = was;
				freed.push(after);
				if (freed.length === 1 && after <= kept && !o.drafted && !o.veteran) {
					break;
				}
				gain += worth(s.y, after) - worth(s.y, kept);
				if (spend) {
					gain +=
						spend(s.y, s.room!, signings(s, s.room!)) -
						spend(s.y, freedRoom, signings(s, freedRoom));
				}
			}
			return { ahead, gain, freed };
		};
		// Tries them in turn, letting go each the team is better without,
		// until two in a row are kept: the rest are better for the money.
		const tryInTurn = (options: readonly LetGoOption[]) => {
			let keptInARow = 0;
			for (const o of options) {
				if (o.deciding.cut) {
					continue;
				}
				const { ahead, gain, freed } = goneGain(o);
				if (gain > 0) {
					if (known?.record || known?.addFresh) {
						known.decisions.set(o.key, { gone: true, room });
					}
					goFrom(ahead, freed);
					keptInARow = 0;
				} else {
					keptInARow += 1;
					if (keptInARow === 2) {
						break;
					}
				}
			}
		};
		// Picks' players: those his salary would buy the most better than
		// him go first; room that buys nobody better is no reason to let him
		// go.
		tryInTurn(
			fresh
				.filter(({ o }) => !o.veteran && (o.salary >= minContract || o.drafted))
				.map(({ o, i }) => {
					const { line } = now.lines[i]!;
					const his = o.half === undefined ? line : line.halves![o.half]!;
					return {
						o,
						i,
						surplus: his.valueNoPot - best(now.room! + o.salary),
					};
				})
				.filter((x) => x.surplus < 0)
				.sort((a, b) => a.surplus - b.surplus || a.i - b.i)
				.map((x) => x.o),
		);
		// Veterans (wantedOnly): by what letting him go is worth the first
		// season, best first - his market salary may be worth more as room
		// than any one player it buys. Decided on the first few seasons
		// alone, a team was better off without players it kept.
		tryInTurn(
			fresh
				.filter(({ o }) => o.veteran && !o.deciding.cut)
				.map(({ o, i }) => ({ o, i, first: goneGain(o, 1).gain }))
				.sort((a, b) => b.first - a.first || a.i - b.i)
				.map((x) => x.o),
		);
	}
};

// What a team's draft place is ranked by each season, from its strength on
// its roster alone (draftPlace).
const placeKeysOf = (
	outlook: Pick<LeagueOutlook, "placeNow" | "remaining">,
	tid: number,
	points: readonly number[],
) =>
	points.map((x, y) =>
		y === 0 && outlook.placeNow
			? outlook.placeNow.won.get(tid)! +
				(outlook.remaining.get(tid) ?? 0) *
					winProbability(x - outlook.placeNow.meanNow)
			: x,
	);

// Where a team ranked by this key lands among the others (by `changed` keys
// where given, else as the outlook ranked them), 0 for the worst - counted
// smoothly over a win or half a point either way, so a deal that barely
// changes a team cannot jump its pick a whole place and invent a gain.
const PLACE_SOFTNESS_WINS = 1.5;
const PLACE_SOFTNESS_POINTS = 0.5;
const softPlace = (
	outlook: Pick<LeagueOutlook, "placeKeys" | "placeNow">,
	tid: number,
	key: number,
	y: number,
	changed: ReadonlyMap<number, readonly number[]>,
) => {
	const softness =
		y === 0 && outlook.placeNow ? PLACE_SOFTNESS_WINS : PLACE_SOFTNESS_POINTS;
	let place = 0;
	for (const [other, was] of outlook.placeKeys) {
		if (other !== tid) {
			const otherKey = (changed.get(other) ?? was.keys)[y]!;
			place += 1 / (1 + Math.exp(-(key - otherKey) / softness));
		}
	}
	return place;
};

// A team's strength on a roster alone, as priced now, remembered for its
// current roster.
const rosterOnlyNow = (
	outlook: LeagueOutlook,
	tid: number,
	players: readonly Player[],
) => {
	const key = `${tid}:${players
		.map((p) => `${p.pid}.${p.injury.gamesRemaining}`)
		.sort()
		.join()}`;
	let points = outlook.placeBase.get(key);
	if (!points) {
		points = rosterOnlyPoints(outlook, tid, players);
		outlook.placeBase.set(key, points);
	}
	return points;
};

// The outlook with these teams' rosters changed, as a trade changes them:
// their own picks land where the new rosters put them, against everyone
// else's as they stand. Picks are otherwise priced where the outlook was
// built, so a team giving up its best player would price its own pick as if
// it still had him, and a team selling its star the buyer's as if the buyer
// still did not.
export const placesAfter = (
	outlook: LeagueOutlook,
	changes: readonly {
		tid: number;
		before: readonly Player[];
		after: readonly Player[];
	}[],
	// Only as far as the change makes a team better: a signing that makes it
	// worse - a poor player the rotation would play ahead of better ones - is
	// not a way to a better pick. Every team plays to win.
	onlyBetter = false,
): LeagueOutlook => {
	const keys = new Map<number, number[]>();
	for (const { tid, before, after } of changes) {
		const was = outlook.placeKeys.get(tid);
		if (!was) {
			return outlook;
		}
		// The change in strength, both ways priced now, onto what the places
		// were ranked by.
		const from = rosterOnlyNow(outlook, tid, before);
		const to = rosterOnlyPoints(outlook, tid, after);
		keys.set(
			tid,
			placeKeysOf(
				outlook,
				tid,
				was.points.map((x, y) =>
					onlyBetter
						? x + Math.max(0, to[y]! - from[y]!)
						: x + to[y]! - from[y]!,
				),
			),
		);
	}
	const draftPlace = new Map(outlook.draftPlace);
	for (const [tid, own] of keys) {
		const was = outlook.draftPlace.get(tid)!;
		draftPlace.set(
			tid,
			own.map((key, y) =>
				y < outlookSettings.placesAfterDrafts
					? softPlace(outlook, tid, key, y, keys)
					: was[y]!,
			),
		);
	}
	return {
		...outlook,
		draftPlace,
		pickYears: new WeakMap(),
		futurePicks: new Map(),
	};
};

// The same, against an average team.
// THE COSTS OF LOSING (owner's call: only what the game itself charges). A
// player's mood toward his team counts its record - from -2 at a quarter of
// its games won to +2 at three quarters, twice as hard below 0
// (moodComponents) - and its hype, which every game won moves up and every
// game lost moves down (writeTeamStats). Mood decides whether he re-signs, and
// free agents go where they want to win (HAUL_BY_RECORD). Retention and room
// are priced from the team as it stands, so a move that leaves it far worse
// was priced as if its players would feel about it as they do now: a team
// that tore itself down to win 3 games was still counting on re-signing whom
// it kept, and on landing free agents with its room. So a move's change in
// the team's record each season, as a share of games won, is turned into
// what it does to the mood of everyone whose contract runs out after that
// season - priced again only when that comes to a quarter point of mood (29%
// of rosters priced in an arena league). Half the teams each way, 4 leagues
// each way round over 6 seasons: its teams won 29 titles to 19, about as many
// games and playoff rounds (352 to 368), with 56 seasons under 20 wins to 81
// and 8 under 12 to 19. Counting hype too, and what the next summer's room
// buys (losingParts), they shied from losing so much more - 5 seasons under
// 20 wins to 41, in 2 leagues each way - that they won 8 titles to 16.
export type LosingShifts = {
	// Points of mood, by the season a contract runs out after.
	mood: number[];
	// Change in the share of games won its room is priced at, by season.
	winp: number[];
	// Change in its share of games won each season, drifting back toward the
	// middle seasons out: what its players' moods then are forecast from
	// (retentionAtExpiry).
	change: number[];
	// What a point of mood does to his chance of taking an offer, in log odds:
	// the offer market's moodWeight / temperature.
	slope: number;
};

// For the arena: rosters priced, and how many priced again for this.
export const losingClock = { priced: 0, repriced: 0 };

// Smaller changes than these are not worth pricing the roster again for.
const LOSING_MOOD_MIN = 0.25;
const LOSING_WINP_MIN = 0.02;

const teamPerformanceMood = (winp: number) => {
	const x = -2 + 8 * (winp - 0.25);
	return Math.min(2, x < 0 ? 2 * x : x);
};

// A team's seasons ahead on this path of its roster points, as its players'
// moods then are forecast from (resignForecast.ts): its share of games won
// each season - this one's with the games already played - drifting back
// toward the middle seasons out as finishes do (FINISH_KEPT), as losingShifts
// counts a move's change in it; how far from that it may land (the outlook's
// doubt about its strength, and the games' own luck); and the games that
// move its hype.
const seasonsAheadOf = (
	outlook: Pick<
		LeagueOutlook,
		"records" | "remaining" | "progress" | "hype" | "pastWinp" | "playoffLine"
	>,
	tid: number,
	points: readonly number[],
	means: readonly number[],
): SeasonsAhead => {
	const numGames = g.get("numGames");
	const record = outlook.records?.get(tid);
	const left = outlook.remaining.get(tid) ?? numGames;
	// Share of games won a point of strength is worth, about the middle.
	const perPoint = winProbability(0.5) - winProbability(-0.5);
	const winp: number[] = [];
	const spread: number[] = [];
	const games: number[] = [];
	for (let y = 0; y < points.length; y++) {
		const progress = y === 0 ? outlook.progress : 0;
		const kept = tableAt(FINISH_KEPT, y + 1 - progress);
		const wp = 0.5 + kept * (winProbability(points[y]! - means[y]!) - 0.5);
		const won = y === 0 ? (record?.won ?? 0) : 0;
		const played = y === 0 ? won + (record?.lost ?? 0) : 0;
		const toPlay = y === 0 ? left : numGames;
		const total = Math.max(1, played + toPlay);
		winp.push((won + toPlay * wp) / total);
		const doubt =
			(strengthUncertainty(y, progress) * perPoint * toPlay) / total;
		const luck = Math.sqrt(wp * (1 - wp) * toPlay) / total;
		spread.push(Math.sqrt(doubt ** 2 + luck ** 2));
		// The game moves hype from a team's sixth game on.
		games.push(Math.max(0, toPlay - Math.max(0, 5 - played)));
	}
	return {
		winp,
		spread,
		games,
		hypeNow: outlook.hype?.get(tid) ?? 0.5,
		past: outlook.pastWinp?.get(tid) ?? [0.5, 0.5],
		playoffLine: outlook.playoffLine,
	};
};

const meansOf = (
	teams: readonly { tid: number }[],
	points: Map<number, readonly number[]>,
) =>
	Array.from(
		{ length: OUTLOOK_YEARS + 1 },
		(_, y) =>
			teams.reduce((a, t) => a + points.get(t.tid)![y]!, 0) /
			Math.max(1, teams.length),
	);

// His chance of re-signing with team tid, forecast from his mood then
// (ensureRetention, retentionAtExpiry) - the team's seasons ahead moved by
// `change` in its share of games won (losingShifts), for a move. For any of
// its players, by retentionKey. Once his
// contract has run out, or before the teams' seasons ahead are priced, his
// mood now - never the rule that a pick just drafted can't refuse his rookie
// deal: that is not the deal he re-signs after.
const forecastsFor = (
	outlook: Pick<LeagueOutlook, "moods" | "ahead">,
	tid: number,
	change?: readonly number[],
) => {
	const asItStands = outlook.ahead?.get(tid);
	const ahead =
		asItStands && change
			? {
					...asItStands,
					winp: asItStands.winp.map((w, y) =>
						Math.min(1, Math.max(0, w + (change[y] ?? 0))),
					),
				}
			: asItStands;
	const willing = ahead ? willingnessOn(ahead, tid) : undefined;
	return (key: string) => {
		const entry = outlook.moods?.get(key);
		if (!entry) {
			return;
		}
		const { mood, e, added } = entry;
		const r =
			e < 0 || !ahead || !willing
				? mood.sure
					? 1
					: 1 / (1 + Math.exp(-MOOD_SLOPE * mood.sum))
				: willing(mood, Math.min(e, ahead.winp.length - 1), added);
		return Math.round(r * 1000) / 1000;
	};
};
const forecastOf = (
	outlook: Pick<LeagueOutlook, "moods" | "ahead">,
	key: string,
	tid: number,
) => forecastsFor(outlook, tid)(key);

export const losingShifts = (
	outlook: Pick<
		LeagueOutlook,
		"basePoints" | "meanPoints" | "hype" | "records" | "remaining" | "progress"
	>,
	tid: number,
	points: readonly number[],
): LosingShifts | undefined => {
	const base = outlook.basePoints?.get(tid);
	if (!base) {
		return;
	}
	const record = outlook.records?.get(tid);
	const left = outlook.remaining.get(tid) ?? 0;
	// The share of its games it is expected to win, this season's with the
	// games already played.
	const winsAt = (path: readonly number[], y: number) => {
		const wp = winProbability(path[y]! - outlook.meanPoints[y]!);
		if (y === 0 && record && record.won + record.lost > 0) {
			return (record.won + left * wp) / (record.won + record.lost + left);
		}
		return wp;
	};
	const hypeNow = outlook.hype?.get(tid) ?? 0.5;
	const mood: number[] = [];
	const winp: number[] = [];
	const shift: number[] = [];
	let material = false;
	let gained = 0;
	for (let y = 0; y < points.length; y++) {
		// Seasons out, a team's finish drifts back toward the middle as moves
		// it has not made yet come in (FINISH_KEPT) - this one's change too.
		const kept = tableAt(FINISH_KEPT, y + 1 - outlook.progress);
		const was = winsAt(base, y);
		const change = kept * (winsAt(points, y) - was);
		shift[y] = change;
		// Hype: 0.01 a game for each point of share of games won it is off
		// 0.55, which builds up, and 0.015 a game for each point it is off
		// the last seasons', which does not.
		gained += 0.01 * 82 * change;
		const hype =
			Math.min(1, Math.max(0, hypeNow + gained + 0.015 * 82 * change)) -
			hypeNow;
		const parts = outlookSettings.losingParts;
		mood[y] =
			(parts.record
				? teamPerformanceMood(Math.min(1, Math.max(0, was + change))) -
					teamPerformanceMood(was)
				: 0) + (parts.hype ? 4 * hype : 0);
		// What free agents see the summer after.
		winp[y + 1] = parts.room ? change : 0;
		if (
			Math.abs(mood[y]!) >= LOSING_MOOD_MIN ||
			Math.abs(winp[y + 1]!) >= LOSING_WINP_MIN
		) {
			material = true;
		}
	}
	if (!material) {
		return;
	}
	return {
		mood,
		winp,
		change: shift,
		// On vanilla's rules, mood moves his willingness on the game's own
		// curve; with realistic front offices, his choice in the offer market.
		slope: smartVanillaOn()
			? MOOD_SLOPE
			: offerSettings.moodWeight / offerSettings.temperature,
	};
};

export const teamStrengths = (
	outlook: LeagueOutlook,
	tid: number,
	players: readonly Player[],
	picks: readonly PickLike[],
	trading?: { tradedAway: TradedAway; extra: number },
	refill?: Parameters<typeof teamPoints>[5],
	known?: LetGoDecisions,
	// Only to decide whom it lets go (known, adding fresh): those are
	// decided on the first pass, and the second, for its record's shift,
	// keeps them.
	decideOnly?: boolean,
	// For explaining: everyone the team is expected to have each season.
	roster?: Parameters<typeof teamPoints>[6],
	// Only for franchiseValue, and not asItStands: the seasons a team builds
	// toward may come back NaN, their strength as the roster stands left out.
	builtOnly?: boolean,
) => {
	const strengthOf = (y: number, points: number) =>
		points -
		outlook.meanPoints[y]! -
		injuryShiftFor(outlook, tid, y) +
		(y === 0
			? (outlook.recordEdge.get(tid) ?? 0) +
				(outlook.resultsEdge?.get(tid) ?? 0)
			: 0);
	// The smart CPU on vanilla's rules runs a team from the GM's chair
	// (owner, 2026-11-17): no owner, no profit, so money costs it nothing in
	// itself. Salary still costs what it does to winning - the room it
	// takes, which would buy other players (signingsWith), and the trades it
	// makes harder. (Vanilla sets every contract's terms; with realistic
	// front offices a team picks what it offers, and free money there meant
	// the max for anyone it wanted to keep.)
	const perCap = smartVanillaOn()
		? outlookSettingFor(tid, "smartMoneyPerCap")
		: outlookSettingFor(tid, "moneyPerCap");
	const salaryCap = g.get("salaryCap");
	const floor = outlookSettingFor(tid, "moneyUnderCap")
		? g.get("minPayroll") / salaryCap
		: 1;
	// Payroll short of the league's minimum is paid as a fine (at the
	// playoffs), so money spent up to it is free - but only this season once
	// games are played can a team know it will be short (floorNow).
	const floorNow = outlookSettingFor(tid, "floorNow");
	const floorAt = (y: number) =>
		floorNow && floor < 1 && !(outlook.offset === 0 && y === 0) ? 0 : floor;
	const money: number[] = [];
	// With wantedOnly, whom the team lets go is decided on the first pass and
	// kept on the second, for its record's shift - as on a deal's roster
	// (LetGoDecisions): deciding afresh doubled the cost of every veteran.
	const decisions: LetGoDecisions | undefined =
		known ??
		(outlookSettingFor(tid, "wantedOnly")
			? { decisions: new Map(), record: true }
			: undefined);
	const built: (() => number)[] = [];
	const pointsWith = (losing?: LosingShifts) =>
		teamPoints(
			outlook,
			tid,
			players,
			picks,
			trading,
			perCap === 0
				? refill
				: (y, room, signings) => {
						money[y] = payrollCost(perCap, floorAt(y), y, room, signings);
						refill?.(y, room, signings);
					},
			roster,
			decisions,
			outlook.titleCurves.length > 0
				? (y, points) => seasonValue(outlook, y, strengthOf(y, points), tid)
				: undefined,
			perCap === 0
				? undefined
				: (y, room, signings) =>
						payrollCost(perCap, floorAt(y), y, room / salaryCap, signings),
			losing,
			(y, points) => {
				built[y] = () => strengthOf(y, points());
			},
			losing !== undefined && builtOnly,
		);
	let points = pointsWith();
	if (outlookSettingFor(tid, "costsOfLosing") && !decideOnly) {
		losingClock.priced += 1;
		const losing = losingShifts(
			outlook,
			tid,
			points.map((x, y) => x - injuryShiftFor(outlook, tid, y)),
		);
		if (losing) {
			losingClock.repriced += 1;
			if (decisions && decisions !== known) {
				decisions.record = false;
			}
			points = pointsWith(losing);
		}
	}
	const strengths = points.map((x, y) => strengthOf(y, x));
	// This season's payroll, as it will stand when the playoffs start and the
	// tax is charged: the tax in full, and the rest of the season's salary
	// past the cap.
	if (outlook.offset === 0 && perCap > 0 && g.get("phase") < PHASE.PLAYOFFS) {
		let payroll = 0;
		for (const p of players) {
			payroll += amountOf(p);
		}
		for (const row of outlook.deadMoney.get(tid) ?? []) {
			if (row.exp >= outlook.season) {
				payroll += row.amount;
			}
		}
		money[0] = payrollShareCost(
			perCap,
			floor,
			payroll / salaryCap,
			1 - outlook.progress,
		);
	}
	moneyOf.set(strengths, money);
	builtOf.set(strengths, built);
	return strengths;
};

// MONEY (owner's call: a small real cost). A team does what is best for the
// franchise, and money spent is part of that: each season, payroll past the
// league's minimum costs `moneyPerCap` titles per cap's worth, and the luxury
// tax's rate on top past the tax line. Payroll counts the free agents the
// team's room is expected to buy, at their market salaries: room it would
// spend anyway costs nothing more spent on someone else, room it could not
// spend is money kept. With money free, a team over the cap paid its own
// players whatever made them likeliest to stay - the max to 21-year-olds
// rated 50 - and charged only past the cap, a bad team with room it could
// not use gave the max for four years to young players rated 53.
const payrollShareCost = (
	perCap: number,
	// Payroll costs money past this share of the cap.
	floor: number,
	payroll: number,
	left = 1,
) => {
	const taxLine = g.get("luxuryPayroll") / g.get("salaryCap");
	return (
		perCap *
		(left * Math.max(0, payroll - floor) +
			g.get("luxuryTax") * Math.max(0, payroll - taxLine))
	);
};

const payrollCost = (
	perCap: number,
	floor: number,
	y: number,
	room: number,
	signings: readonly { valueNoPot: number; availability: number }[],
) => {
	let payroll = 1 - room;
	if (room > 0 && floor < 1) {
		const salary = marketSalaries();
		const cap = g.get("salaryCap");
		for (const s of signings) {
			payroll += (s.availability * salary(s.valueNoPot)) / cap;
		}
		payroll = Math.min(1, payroll);
	}
	return PATIENCE ** y * payrollShareCost(perCap, floor, payroll);
};

// What each season's payroll costs, for strengths worked out by
// teamStrengths.
const moneyOf = new WeakMap<readonly number[], readonly number[]>();
export const moneyCost = (strengths: readonly number[]) =>
	moneyOf.get(strengths);

// Logistic fit of a probability against strength. Used to price a roster that
// is not any team's actual roster.
export const fitCurve = (points: { x: number; p: number }[]): Curve => {
	const [a, b] = fitLogistic(
		points.map(({ x, p }) => ({ x: [x], p })),
		[0, 0.3],
	);
	return { a: a!, b: b! };
};

export const curveAt = (curve: Curve, x: number) =>
	1 / (1 + Math.exp(-(curve.a + curve.b * x)));

// A team's own curve (outlookSettings.ownCurves): its chances with its
// strength moved by each of OWN_SHIFTS of the season's doubt (no more than
// OWN_SHIFT_MOST points), everyone else as they are - the seasons already
// played, reweighed (simulateSeason's shifted) - fit as the league's is.
// Read off few runs, it is noisy: a team with few titles in the seasons
// played is read partly off the league's curve, each run counted against
// OWN_PRIOR of them, level and slope at its own strength.
export const OWN_SHIFTS = [-1, -0.5, 0.5, 1];
export const OWN_SHIFT_MOST = 3;
export const OWN_PRIOR = 20;
export const ownCurve = (
	league: Curve,
	at: number,
	shifts: readonly number[],
	chances: readonly number[],
	runs: number,
): Curve => {
	const own = fitCurve(shifts.map((d, k) => ({ x: at + d, p: chances[k]! })));
	if (!Number.isFinite(own.a) || !Number.isFinite(own.b)) {
		return league;
	}
	// Never better off weaker.
	const ownB = Math.max(0, own.b);
	const w = runs / (runs + OWN_PRIOR);
	const b = w * ownB + (1 - w) * league.b;
	const level = w * (own.a + own.b * at) + (1 - w) * (league.a + league.b * at);
	return { a: level - b * at, b };
};

// The game's chance of each pick in each round from each place a team goes
// into the draft in - undefined if it has none to give.
const lotteryOdds = async (numTeams: number, season: number) => {
	try {
		const rounds = [];
		for (let round = 1; round <= g.get("numDraftRounds"); round++) {
			rounds.push(await getSlotPickProbsCached(round, numTeams, season));
		}
		return rounds;
	} catch {
		return undefined;
	}
};

// Where each team stands toward the COLA draw.
const colaState = async (
	teams: readonly Team[],
): Promise<LeagueOutlook["cola"]> => {
	const points = new Map(
		teams.map((t) => [
			t.tid,
			t.draftLottery?.type === "cola" ? t.draftLottery.chances : 0,
		]),
	);
	return {
		points,
		meanPoints:
			[...points.values()].reduce((a, x) => a + x, 0) /
			Math.max(1, points.size),
		addNow: g.get("phase") <= PHASE.PLAYOFFS,
		numLottery: await getNumColaLotteryTeams(),
		numPicks: COLA_NUM_LOTTERY_PICKS,
		alpha: COLA_ALPHA,
		matrices: new Map(),
	};
};

// COLA: each team's points toward each draft's draw, carried along its own
// path there. Each season out of the last three playoff rounds adds the
// game's COLA_ALPHA and each one in them keeps a share (PLAYOFF_FACTORS); a
// team holding its own first loses a share for each drawn pick it wins
// (DRAFT_LOTTERY_FACTORS). Expected points, by the chance of each finish the
// season sims give (`finishes`, by outlook year from `first`); a draw goes by
// a team's points against the average of the teams likely to be in it.
// Priced as if every team added the same each season, a contender that goes
// deep year after year kept the draw odds of one that never does.
export const colaPaths = ({
	cola,
	finishes,
	holds,
	season,
	first,
	lastDraft,
	numPlayoffRounds,
	optOut,
}: {
	cola: NonNullable<LeagueOutlook["cola"]>;
	finishes: Map<number, number[][]>;
	// "tid:season" for each first a team holds of its own.
	holds: Set<string>;
	season: number;
	first: number;
	lastDraft: number;
	numPlayoffRounds: number;
	// Teams sitting out this season's draw (the COLA opt-out): out of it,
	// and charged the game's penalty after it.
	optOut?: ReadonlySet<number>;
}) => {
	const offset = numPlayoffRounds - PLAYOFF_FACTORS.length + 1;
	const tids = [...cola.points.keys()];
	const points = new Map(cola.points);
	const path = new Map(tids.map((tid) => [tid, new Map<number, number>()]));
	for (let d = season; d <= lastDraft; d++) {
		const inDraw = new Map<number, number>();
		const chance = new Map<number, number>();
		const after = new Map<number, number>();
		for (const tid of tids) {
			const p = points.get(tid)!;
			if (d < first) {
				// This season's playoffs are over, and its points with them.
				inDraw.set(tid, p);
				chance.set(tid, 1);
				after.set(tid, p);
				continue;
			}
			const odds = finishes.get(tid)?.[Math.min(OUTLOOK_YEARS, d - first)];
			let out = 1;
			let kept = 0;
			if (odds) {
				out = 0;
				for (const [i, q] of odds.entries()) {
					// i - 1 series won, -1 out of the playoffs.
					const factor = i === 0 ? undefined : PLAYOFF_FACTORS[i - 1 - offset];
					if (factor === undefined) {
						out += q;
					} else {
						kept += q * factor;
					}
				}
			}
			inDraw.set(tid, p + cola.alpha);
			chance.set(tid, out);
			after.set(tid, p * (out + kept) + cola.alpha * out);
		}
		const sittingOut = (tid: number) => d === season && !!optOut?.has(tid);
		let weight = 0;
		let total = 0;
		for (const tid of tids) {
			if (sittingOut(tid)) {
				continue;
			}
			weight += chance.get(tid)!;
			total += chance.get(tid)! * inDraw.get(tid)!;
		}
		const mean = weight > 0 ? total / weight : 0;
		for (const tid of tids) {
			if (sittingOut(tid)) {
				path.get(tid)!.set(d, 0);
				points.set(
					tid,
					Math.max(
						0,
						after.get(tid)! - COLA_OPT_OUT_PENALTY * chance.get(tid)!,
					),
				);
				continue;
			}
			const ratio =
				mean > 0 ? Math.round((20 * inDraw.get(tid)!) / mean) / 20 : 1;
			path.get(tid)!.set(d, ratio);
			let p = after.get(tid)!;
			if (holds.has(`${tid}:${d}`) && ratio > 0) {
				const { win } = colaWins(cola, ratio);
				let lost = 0;
				for (const [j, q] of win.entries()) {
					lost += q * (1 - (DRAFT_LOTTERY_FACTORS[j] ?? 1));
				}
				p -= chance.get(tid)! * lost * inDraw.get(tid)!;
			}
			points.set(tid, Math.max(0, p));
		}
	}
	return path;
};

// In the offseason before this season's draft order is set: where each team
// goes into it, the worst first - the teams that missed the playoffs by
// record, then the rest.
const finalPlaces = async (season: number) => {
	const unset = (
		await idb.cache.draftPicks.indexGetAll("draftPicksBySeason", season)
	).some((dp) => dp.round === 1 && dp.pick <= 0);
	if (!unset) {
		return undefined;
	}
	const lastOut =
		g.get("draftType") === "tiered"
			? Math.max(0, g.get("numGamesPlayoffSeries", season).length - 2)
			: 0;
	const rows = (
		await idb.cache.teamSeasons.indexGetAll("teamSeasonsBySeasonTid", [
			[season],
			[season, "Z"],
		])
	).map((ts) => {
		const games = ts.won + ts.lost + (ts.tied ?? 0) + (ts.otl ?? 0);
		return {
			tid: ts.tid,
			// The tiered lottery takes every team outside the conference finals
			// by record alone.
			playoffs: ts.playoffRoundsWon >= lastOut,
			winp: games > 0 ? (ts.won + 0.5 * (ts.tied ?? 0)) / games : 0.5,
		};
	});
	rows.sort(
		(a, b) =>
			Number(a.playoffs) - Number(b.playoffs) ||
			a.winp - b.winp ||
			a.tid - b.tid,
	);
	return new Map(rows.map((row, i) => [row.tid, i]));
};

// How far a team's play this season can be from the outlook's read of it
// and stay that way, beyond the games' luck, in points a game (resultsEdges).
// Measured in arena leagues (3 leagues x 4 seasons on vanilla's rules, every
// team at every in-season outlook, tools/resultsProbe.py): of a team's margin
// over its read, 0.10 ± 0.02 showed up again in the rest of its season after
// 15-25 games and 0.17 ± 0.03 after 45-55, as 0.8 puts it. The strength
// uncertainty (1.5) counted results for twice that and missed the rest of
// the season by more than ratings alone.
export const READ_MISS = 0.8;

// The share of a team's margin over its read, after this many games, that is
// the team and not the games' luck: a read off by READ_MISS about as often
// as not, and a game's margin GAME_SIGMA either side of what the teams make
// it, so over n games the luck is GAME_SIGMA / sqrt(n).
export const resultsWeight = (games: number) =>
	games > 0 ? READ_MISS ** 2 / (READ_MISS ** 2 + GAME_SIGMA ** 2 / games) : 0;

// THE GAMES SO FAR: how much better than its read each team has played this
// season. Its margin a game, less what the reads expected of the games it has
// played - its own, less the average of its opponents' (each counted for the
// games it played them, from the season's head-to-heads), and the home court
// for each home game over away ones - times the share of that which is the
// team (resultsWeight). The reads are of the teams as they stand - past
// reads aren't kept - so a team that has just traded for better gets a little
// less for its games than by the reads then, and one with a man hurt now a
// little more; measured, across all teams the two fit alike.
export const resultsEdges = async (
	season: number,
	tids: readonly number[],
	readOf: (tid: number) => number,
) => {
	const edges = new Map<number, number>();
	const h2h = (await idb.cache.headToHeads.get(season))?.regularSeason;
	for (const tid of tids) {
		const stats = await idb.cache.teamStats.indexGet("teamStatsByPlayoffsTid", [
			false,
			tid,
		]);
		const ts = await idb.cache.teamSeasons.indexGet("teamSeasonsBySeasonTid", [
			season,
			tid,
		]);
		const gp = stats && stats.season === season ? stats.gp : 0;
		if (!stats || !ts || gp <= 0) {
			continue;
		}
		let against = 0;
		let games = 0;
		for (const other of tids) {
			if (other === tid) {
				continue;
			}
			const r = h2h?.[Math.min(tid, other)]?.[Math.max(tid, other)];
			if (r) {
				const n = r.won + r.lost + r.tied + r.otl;
				against += n * readOf(other);
				games += n;
			}
		}
		const home = ts.wonHome + ts.lostHome + ts.tiedHome + ts.otlHome;
		const away = ts.wonAway + ts.lostAway + ts.tiedAway + ts.otlAway;
		const expected =
			readOf(tid) -
			(games > 0 ? against / games : 0) +
			(HOME_COURT_POINTS * (home - away)) / Math.max(1, home + away);
		const margin = (stats.pts - stats.oppPts) / gp;
		edges.set(tid, resultsWeight(gp) * (margin - expected));
	}
	return edges;
};

// Who is on a roster, on what deals, and the picks with him: what a team's
// points are worked out from.
const rosterKey = (players: readonly Player[], picks: readonly DraftPick[]) =>
	`${players
		.map((p) => {
			const { amount, exp } = contractOf(p);
			return `${p.pid}:${amount}:${exp}`;
		})
		.sort()
		.join(",")}|${picks
		.map((dp) => dp.dpid)
		.sort()
		.join(",")}`;

// THE RACE AS IT STANDS NOW: with rosters changed since the outlook was made
// (it stands for a week of games, or all of free agency), every team's title
// odds and how they move with its strength, worked out again. Without it a
// team that dealt was the only one that knew: at one summer moment five teams
// each traded their firsts for the title, and by their own reads they had
// 268% of it between them (the owner's league, 2026-12-29). True if it was. A
// change that moves the team's own title odds by less than RACE_MOVED in every
// season is left until there is more of it: what it gains or loses is all the
// rest of the league's to share, a tenth of a percent here and there - a pick
// turned into a player, most of the time.
const RACE_MOVED = 0.01;
export const raceAgain = async (outlook: LeagueOutlook) => {
	const { race } = outlook;
	if (!race) {
		return false;
	}
	// A team's title odds each season with these points, everybody else as the
	// race last had them.
	const titlesOf = (tid: number, points: readonly number[]) => {
		const { title } = curvesFor(outlook, tid);
		return points.map((x, y) =>
			curveAt(
				title[y]!,
				x -
					outlook.meanPoints[y]! +
					(y === 0
						? (outlook.recordEdge.get(tid) ?? 0) +
							(outlook.resultsEdge?.get(tid) ?? 0)
						: 0),
			),
		);
	};
	for (const tid of outlook.teams.keys()) {
		const players = await idb.cache.players.indexGetAll("playersByTid", tid);
		const picks = await idb.cache.draftPicks.indexGetAll(
			"draftPicksByTid",
			tid,
		);
		const key = rosterKey(players, picks);
		if (race.rosters.get(tid) === key) {
			continue;
		}
		await ensureRetention(outlook, players, tid);
		race.rosters.set(tid, key);
		race.points.set(tid, race.pointsOf(tid, players, picks));
	}
	const moved = [...race.points].some(([tid, now]) => {
		const was = race.ranOn.get(tid)!;
		if (now === was) {
			return false;
		}
		const before = titlesOf(tid, was);
		return titlesOf(tid, now).some(
			(x, y) => Math.abs(x - before[y]!) > RACE_MOVED,
		);
	});
	if (moved) {
		const { finishes, ...now } = race.run(race.points);
		Object.assign(outlook, now);
		race.ranOn = new Map(race.points);
	}
	return moved;
};

export const buildOutlook = async ({
	iterations = 1000,
}: { iterations?: number } = {}): Promise<LeagueOutlook> => {
	const season = g.get("season");
	const phase = g.get("phase");
	const offset = phase > PHASE.PLAYOFFS ? 1 : 0;
	const numGames = g.get("numGames");
	const inSeason = offset === 0;
	// What players feel about each team, as of now.
	clearMarketView();

	const teams = (await idb.cache.teams.getAll()).filter((t) => !t.disabled);
	const records = new Map<number, { won: number; lost: number }>();
	const hype = new Map<number, number>();
	for (const t of teams) {
		const ts = await idb.cache.teamSeasons.indexGet("teamSeasonsBySeasonTid", [
			season,
			t.tid,
		]);
		hype.set(t.tid, ts?.hype ?? 0.5);
		records.set(t.tid, {
			won: inSeason ? (ts?.won ?? 0) : 0,
			lost: inSeason ? (ts?.lost ?? 0) + (ts?.tied ?? 0) + (ts?.otl ?? 0) : 0,
		});
	}
	// Each team's share of games won in its last two seasons played, older
	// first, for its hype (resignForecast.ts): as the game's hype goes by,
	// the average of those there are, half without any.
	const pastWinp = new Map<number, readonly [number, number]>();
	for (const t of teams) {
		const played: number[] = [];
		for (const back of [2, 1]) {
			const ts = await idb.cache.teamSeasons.indexGet(
				"teamSeasonsBySeasonTid",
				[season + offset - back, t.tid],
			);
			if (ts && ts.won + ts.lost + (ts.tied ?? 0) + (ts.otl ?? 0) > 0) {
				played.push(helpers.calcWinp(ts));
			}
		}
		const last = played.at(-1) ?? 0.5;
		pastWinp.set(t.tid, [played.length > 1 ? played[0]! : last, last]);
	}
	let playoffLine: number | undefined;
	{
		const shares = [...pastWinp.values()].map((x) => x[1]);
		const mean = shares.reduce((a, x) => a + x, 0) / Math.max(1, shares.length);
		const sd = Math.sqrt(
			shares.reduce((a, x) => a + (x - mean) ** 2, 0) /
				Math.max(1, shares.length - 1),
		);
		const { numPlayoffTeams } = await getNumPlayoffTeams(season);
		const missing =
			1 - Math.min(1, numPlayoffTeams / Math.max(1, teams.length));
		if (sd > 0 && missing > 0) {
			// The standard normal's quantile, by halving.
			let lo = -6;
			let hi = 6;
			for (let i = 0; i < 50; i++) {
				const mid = (lo + hi) / 2;
				if (normalCdf(mid) < missing) {
					lo = mid;
				} else {
					hi = mid;
				}
			}
			playoffLine = mean + sd * ((lo + hi) / 2);
		}
	}
	const deadMoney = new Map<number, { amount: number; exp: number }[]>();
	for (const t of teams) {
		deadMoney.set(
			t.tid,
			(await getOwedContracts(t.tid)).map(({ contract }) => {
				const { amount, exp } = contractToSummary(contract);
				return { amount, exp };
			}),
		);
	}
	const rosters = new Map<number, Player[]>();
	const picks = new Map<number, DraftPick[]>();
	let lastPickSeason = season;
	for (const t of teams) {
		rosters.set(
			t.tid,
			await idb.cache.players.indexGetAll("playersByTid", t.tid),
		);
		const teamPicks = await idb.cache.draftPicks.indexGetAll(
			"draftPicksByTid",
			t.tid,
		);
		picks.set(t.tid, teamPicks);
		for (const dp of teamPicks) {
			if (typeof dp.season === "number" && dp.season > lastPickSeason) {
				lastPickSeason = dp.season;
			}
		}
	}

	const remaining = new Map<number, number>();
	for (const t of teams) {
		const r = records.get(t.tid)!;
		remaining.set(
			t.tid,
			inSeason ? Math.max(0, numGames - r.won - r.lost) : numGames,
		);
	}
	const progress =
		teams.reduce((sum, t) => sum + (numGames - remaining.get(t.tid)!), 0) /
		Math.max(1, teams.length * numGames);

	const base = {
		season,
		offset,
		remaining,
		numTeams: teams.length,
		numRounds: g.get("numDraftRounds"),
		lastPickSeason,
		draftPlace: new Map<number, number[]>(),
		rankField: undefined as Map<number, Map<number, number>> | undefined,
		placeKeys: new Map<number, { points: number[]; keys: number[] }>(),
		placeNow: undefined as LeagueOutlook["placeNow"],
		placeBase: new Map<string, number[]>(),
		deadMoney,
		// During free agency too: room not yet spent is worth what it can still
		// buy, so money paid out this coming season is not free.
		firstRefillSeason: season + 1,
		lines: new SeasonLines(),
		pickLines: new Map<string, PickAt | null>(),
		pickYears: new WeakMap<PickLike, PickYears>(),
		futurePicks: new Map<number, FuturePickAt[][]>(),
		retention: new Map<string, number>(),
		stays: new Map<string, number>(),
		moods:
			smartVanillaOn() &&
			teams.some((t) => outlookSettingFor(t.tid, "retentionAtExpiry"))
				? new Map<string, { mood: MoodNow; e: number; added: number }>()
				: undefined,
		ahead: undefined as LeagueOutlook["ahead"],
		pastWinp,
		playoffLine,
		hype,
		records,
		basePoints: undefined as LeagueOutlook["basePoints"],
		meanPoints: [] as number[],
		injuryShift: undefined as LeagueOutlook["injuryShift"],
		progress: inSeason ? progress : 0,
		recordEdge: new Map<number, number>(),
		resultsEdge: new Map<number, number>(),
		winShare: undefined as LeagueOutlook["winShare"],
		slotPicks: outlookSettings.lottery
			? await lotteryOdds(teams.length, season)
			: undefined,
		finalPlace: inSeason ? undefined : await finalPlaces(season),
		cola:
			outlookSettings.lottery && g.get("draftType") === "cola"
				? await colaState(teams)
				: undefined,
		tiered:
			outlookSettings.lottery && g.get("draftType") === "tiered"
				? await tieredState(teams, season)
				: undefined,
		knownClasses:
			outlookSettings.knownClasses || teamOutlookSettings.size > 0
				? await buildKnownClasses({
						season,
						numTeams: teams.length,
						numRounds: g.get("numDraftRounds"),
						lastPickSeason,
					})
				: undefined,
		classBoard: undefined as ClassBoard | undefined,
	};
	for (const t of teams) {
		await ensureRetention(base, rosters.get(t.tid)!, t.tid);
	}
	// Before the race is run: a pick of the draft is a prospect in it too, not
	// whoever that pick lands on average.
	base.classBoard = await buildClassBoard(base);

	const pointsAt = (view: InjuryMode) =>
		withInjuryView(
			view,
			() =>
				new Map(
					teams.map((t) => [
						t.tid,
						teamPoints(base, t.tid, rosters.get(t.tid)!, picks.get(t.tid)!),
					]),
				),
		);

	// Every team's roster priced, each season of the outlook: what its room
	// buys, where its picks land, its points with them. Twice with the
	// re-signing forecast at its contract's end (retentionAtExpiry): its
	// players' chances of staying are forecast from the team's seasons as the
	// first pricing has them.
	const priceRosters = () => {
		// How good each team's roster alone is each season, against the league's,
		// as a share of games won: what its room buys goes by it. Priced first
		// with every team's room worth the league's average, and everything below
		// with it, so a roster priced now and one priced in a deal later are
		// priced alike.
		if (outlookSettings.roomByRecord || teamOutlookSettings.size > 0) {
			const first = new Map(
				teams.map((t) => [
					t.tid,
					rosterOnlyPoints(base, t.tid, rosters.get(t.tid)!),
				]),
			);
			const means = Array.from(
				{ length: OUTLOOK_YEARS + 1 },
				(_, y) =>
					teams.reduce((a, t) => a + first.get(t.tid)![y]!, 0) /
					Math.max(1, teams.length),
			);
			// Seasons out, teams drift back toward the middle as their finishes
			// do (FINISH_KEPT): a bad roster now is not a bad team for good, and
			// its room later is worth more than its roster alone says.
			base.winShare = new Map(
				teams.map((t) => [
					t.tid,
					first
						.get(t.tid)!
						.map(
							(x, y) =>
								0.5 +
								tableAt(FINISH_KEPT, y + 1 - (inSeason ? progress : 0)) *
									(winProbability(x - means[y]!) - 0.5),
						),
				]),
			);
		}

		// Where each team's own pick lands, from its roster alone: worst first -
		// and this season's draft, once games are played, by the record it is
		// heading for, the wins already banked included.
		const rosterOnly = new Map(
			teams.map((t) => [
				t.tid,
				rosterOnlyPoints(base, t.tid, rosters.get(t.tid)!),
			]),
		);
		for (const t of teams) {
			base.draftPlace.set(t.tid, []);
		}
		const meanNow =
			teams.reduce((a, t) => a + rosterOnly.get(t.tid)![0]!, 0) /
			Math.max(1, teams.length);
		if (inSeason) {
			base.placeNow = {
				won: new Map(teams.map((t) => [t.tid, records.get(t.tid)!.won])),
				meanNow,
			};
		}
		for (const t of teams) {
			const points = rosterOnly.get(t.tid)!;
			base.placeKeys.set(t.tid, {
				points,
				keys: placeKeysOf(base, t.tid, points),
			});
		}
		for (const t of teams) {
			base.draftPlace.set(
				t.tid,
				base.placeKeys
					.get(t.tid)!
					.keys.map((key, y) => softPlace(base, t.tid, key, y, new Map())),
			);
		}
		// Picks' lines worked out before then had nowhere to land.
		base.pickYears = new WeakMap();
		base.futurePicks.clear();
		if (outlookSettings.rankedFinish && smartVanillaOn()) {
			base.rankField = rankFieldOf(base);
			base.pickLines = new Map();
		}

		return pointsAt(leagueInjuryMode());
	};
	let points = priceRosters();
	if (base.moods && smartVanillaOn()) {
		const aheadOn = (at: Map<number, number[]>) =>
			new Map(
				teams.map((t) => [
					t.tid,
					seasonsAheadOf(base, t.tid, at.get(t.tid)!, meansOf(teams, at)),
				]),
			);
		base.ahead = aheadOn(points);
		let moved = false;
		for (const t of teams) {
			for (const p of rosters.get(t.tid)!) {
				const key = retentionKey(p.pid, t.tid);
				const r = forecastOf(base, key, t.tid);
				if (r !== undefined && r !== base.retention.get(key)) {
					base.retention.set(key, r);
					moved = true;
				}
			}
		}
		if (moved) {
			points = priceRosters();
			base.ahead = aheadOn(points);
		}
	}
	base.basePoints = points;
	// How each team has played so far this season, in its strength now.
	if (
		inSeason &&
		phase >= PHASE.REGULAR_SEASON &&
		outlookSettings.resultsInRead
	) {
		const meanNow =
			teams.reduce((a, t) => a + points.get(t.tid)![0]!, 0) /
			Math.max(1, teams.length);
		base.resultsEdge = await resultsEdges(
			season,
			teams.map((t) => t.tid),
			(tid) => points.get(tid)![0]! - meanNow,
		);
	}
	// Only in the arena's version-against-version leagues: the average team at
	// the other injury setting.
	const otherMode = teams
		.map((t) => teamInjuryMode(t.tid))
		.find((mode) => mode !== leagueInjuryMode());
	if (otherMode) {
		const other = pointsAt(otherMode);
		const meanOf = (map: Map<number, number[]>, y: number) =>
			teams.reduce((a, t) => a + map.get(t.tid)![y]!, 0) /
			Math.max(1, teams.length);
		base.injuryShift = Array.from(
			{ length: OUTLOOK_YEARS + 1 },
			(_, y) => meanOf(other, y) - meanOf(points, y),
		);
	}

	// With ambition, how far a team goes: the series it wins (and, without
	// seriesOnly, making the playoffs), as a share of a champion's run;
	// otherwise just making them. rounds has one place for missing them and
	// one for each number of series won, none to all.
	const ambition = smartVanillaOn() ? outlookSettings.vanillaAmbition : 0;
	// Each finish's share of a champion's run, to the power runDepth, over
	// the chances of each (rounds: missing, then 0, 1, ... series won).
	const runByDepth = (rounds: readonly number[]) => {
		const most = Math.max(1, rounds.length - 2);
		let run = 0;
		for (let won = 1; won < rounds.length - 1; won++) {
			run += rounds[won + 1]! * (won / most) ** outlookSettings.runDepth;
		}
		return run;
	};
	const playoffMeasure = (r: {
		playoffs: number;
		roundsWon: number;
		rounds: number[];
	}) =>
		ambition === 0
			? r.playoffs
			: outlookSettings.seriesOnly
				? runByDepth(r.rounds)
				: (r.playoffs + r.roundsWon) / Math.max(1, r.rounds.length - 1);
	// THE RACE: each season's title odds with every team this strong, and how a
	// team's own move with its strength. Run again as rosters change
	// (raceAgain), by what the outlook already knows.
	const raceOn = (points: ReadonlyMap<number, number[]>, again: boolean) => {
		const outlooks = new Map<number, TeamOutlook>();
		for (const t of teams) {
			outlooks.set(t.tid, {
				tid: t.tid,
				strength: [],
				title: [],
				playoffs: [],
			});
		}
		const titleCurves: Curve[] = [];
		const playoffCurves: Curve[] = [];
		// Only in the arena's version-against-version leagues.
		const otherCurves = [...teamOutlookSettings.values()].some(
			(x) =>
				x.measuredUncertainty !== undefined &&
				x.measuredUncertainty !== outlookSettings.measuredUncertainty,
		)
			? { title: [] as Curve[], playoff: [] as Curve[] }
			: undefined;
		// Each team's own curves, unless the arena's teams read the league at
		// two settings.
		const ownCurves =
			outlookSettings.ownCurves && !otherCurves
				? new Map(
						teams.map((t) => [
							t.tid,
							{ title: [] as Curve[], playoff: [] as Curve[] },
						]),
					)
				: undefined;
		const runsFor = (y: number) =>
			iterationsFor(y, iterations) *
			(ownCurves && y <= 1 ? Math.max(1, outlookSettings.ownNearRuns) : 1);
		// Each team's chance of each finish, season by season (colaPaths).
		const finishes = new Map<number, number[][]>(teams.map((t) => [t.tid, []]));

		for (let y = 0; y <= OUTLOOK_YEARS; y++) {
			// On the scale the league's rosters were first priced on.
			if (!again) {
				base.meanPoints.push(
					teams.reduce((a, t) => a + points.get(t.tid)![y]!, 0) /
						Math.max(1, teams.length),
				);
			}
			const mean = base.meanPoints[y]!;

			const strengthOf = (tid: number) =>
				points.get(tid)![y]! -
				mean +
				(y === 0 ? (base.resultsEdge.get(tid) ?? 0) : 0);
			const doubt = strengthUncertainty(
				y,
				y === 0 && inSeason ? progress : 0,
				outlookSettings.measuredUncertainty,
			);
			const shifts = ownCurves
				? OWN_SHIFTS.map((f) => f * Math.min(doubt, OWN_SHIFT_MOST))
				: undefined;
			const simWith = (measured: boolean) =>
				simulateSeason({
					teams: teams.map((t) => ({
						tid: t.tid,
						cid: t.cid,
						strength: strengthOf(t.tid),
						won: y === 0 && inSeason ? records.get(t.tid)!.won : 0,
						lost: y === 0 && inSeason ? records.get(t.tid)!.lost : 0,
						gamesRemaining: y === 0 ? remaining.get(t.tid)! : numGames,
					})),
					numGamesPlayoffSeries: g.get("numGamesPlayoffSeries", "current"),
					playIn: g.get("playIn"),
					byConference: g.get("playoffsByConf", "current") ?? true,
					uncertainty: strengthUncertainty(
						y,
						y === 0 && inSeason ? progress : 0,
						measured,
					),
					iterations: runsFor(y),
					seed: season * 1009 + y * 101 + Math.round(progress * 1000),
					shifts:
						measured === outlookSettings.measuredUncertainty
							? shifts
							: undefined,
					playoffScale: outlookSettings.playoffScale,
				});
			const sim = simWith(outlookSettings.measuredUncertainty);
			for (const t of teams) {
				finishes.get(t.tid)!.push(sim.get(t.tid)!.rounds);
			}

			for (const t of teams) {
				const o = outlooks.get(t.tid)!;
				const r = sim.get(t.tid)!;
				o.strength.push(strengthOf(t.tid));
				o.title.push(r.title);
				o.playoffs.push(r.playoffs);
			}
			// Wins banked beyond what the team as it stands would have won in the
			// games played: luck, or a roster that has changed. Worth something in
			// the standings; fit on every team's odds, then put in points.
			if (!again && y === 0 && inSeason && outlookSettings.recordOdds) {
				const luck = (tid: number) => {
					const r = records.get(tid)!;
					return r.won - (r.won + r.lost) * winProbability(strengthOf(tid));
				};
				const [, b, c] = fitLogistic(
					teams.map((t) => ({
						x: [strengthOf(t.tid), luck(t.tid)],
						p: sim.get(t.tid)!.title,
					})),
					[0, 0.3, 0],
				);
				if (b! > 0 && c! > 0) {
					for (const t of teams) {
						base.recordEdge.set(t.tid, (c! / b!) * luck(t.tid));
					}
				}
			}
			const x = (tid: number) =>
				strengthOf(tid) + (y === 0 ? (base.recordEdge.get(tid) ?? 0) : 0);
			titleCurves.push(
				fitCurve(teams.map((t) => ({ x: x(t.tid), p: sim.get(t.tid)!.title }))),
			);
			playoffCurves.push(
				fitCurve(
					teams.map((t) => ({
						x: x(t.tid),
						p: playoffMeasure(sim.get(t.tid)!),
					})),
				),
			);
			if (ownCurves && shifts) {
				const runs = runsFor(y);
				// A finish's chances as playoffMeasure reads them.
				const measureOf = (rounds: readonly number[]) =>
					playoffMeasure({
						playoffs: 1 - rounds[0]!,
						roundsWon: rounds.reduce(
							(a, p, i) => a + (i > 0 ? (i - 1) * p : 0),
							0,
						),
						rounds: [...rounds],
					});
				const all = [0, ...shifts];
				for (const t of teams) {
					const r = sim.get(t.tid)!;
					const finishes = [r.rounds, ...(r.shifted ?? [])];
					const own = ownCurves.get(t.tid)!;
					if (finishes.length !== all.length) {
						own.title.push(titleCurves[y]!);
						own.playoff.push(playoffCurves[y]!);
						continue;
					}
					own.title.push(
						ownCurve(
							titleCurves[y]!,
							x(t.tid),
							all,
							finishes.map((f) => f.at(-1)!),
							r.title * runs,
						),
					);
					const measured = finishes.map(measureOf);
					own.playoff.push(
						ownCurve(
							playoffCurves[y]!,
							x(t.tid),
							all,
							measured,
							measured[0]! * runs,
						),
					);
				}
			}
			if (otherCurves) {
				const other = simWith(!outlookSettings.measuredUncertainty);
				otherCurves.title.push(
					fitCurve(
						teams.map((t) => ({ x: x(t.tid), p: other.get(t.tid)!.title })),
					),
				);
				otherCurves.playoff.push(
					fitCurve(
						teams.map((t) => ({
							x: x(t.tid),
							p: playoffMeasure(other.get(t.tid)!),
						})),
					),
				);
			}
		}

		return {
			teams: outlooks,
			titleCurves,
			playoffCurves,
			otherCurves,
			ownCurves,
			finishes,
		};
	};
	const { finishes, ...race } = raceOn(points, false);

	if (
		base.cola &&
		(outlookSettings.colaPath ||
			[...teamOutlookSettings.values()].some((x) => x.colaPath))
	) {
		const holds = new Set<string>();
		for (const list of picks.values()) {
			for (const dp of list) {
				if (dp.round === 1 && dp.tid === dp.originalTid) {
					holds.add(`${dp.originalTid}:${dp.season}`);
				}
			}
		}
		base.cola.pathFrom = {
			finishes,
			holds,
			season,
			first: outlookSeason(base, 0),
			lastDraft: Math.max(lastPickSeason, outlookSeason(base, OUTLOOK_YEARS)),
			numPlayoffRounds: g.get("numGamesPlayoffSeries", "current").length,
		};
		base.cola.path = colaPaths({ cola: base.cola, ...base.cola.pathFrom });
		// The team's own picks past the last draft that exists were worked
		// out for its points before it had a path, and kept: a deal priced
		// on a view of the outlook with them worked out again (placesAfter)
		// gained or lost what the path moves them.
		base.futurePicks.clear();
	}
	if (
		base.tiered &&
		(outlookSettings.tieredBonus ||
			[...teamOutlookSettings.values()].some((x) => x.tieredBonus))
	) {
		base.tiered.path = tieredPaths({
			tiered: base.tiered,
			finishes,
			placeOf: (tid, d) =>
				expectedPlace(base, { originalTid: tid, season: d, round: 1, pick: 0 }),
			numTeams: teams.length,
			first: outlookSeason(base, 0),
			lastDraft: Math.max(lastPickSeason, outlookSeason(base, OUTLOOK_YEARS)),
			numPlayoffRounds: g.get("numGamesPlayoffSeries", "current").length,
		});
		base.futurePicks.clear();
	}

	let deadline: DeadlineView | undefined;
	if (phase === PHASE.REGULAR_SEASON) {
		// In classic days, on a calendar too (game/classicDaysLeft.ts): how
		// likely a deal is to still be on offer at the deadline was measured
		// in them (stillOnOffer).
		let daysToDeadline: number | undefined;
		try {
			daysToDeadline = await classicDaysLeft("tradeDeadline");
		} catch {
			// No deadline left this season.
		}
		const daysLeft = await classicDaysLeft();
		if (daysToDeadline !== undefined && daysToDeadline > 0 && daysLeft > 0) {
			const uncertaintyAt = (p: number) => 1.5 + 2 * (1 - p);
			const progressAtDeadline =
				progress + (1 - progress) * (daysToDeadline / daysLeft);

			deadline = buildDeadlineView({
				teams: teams.map((t) => ({
					tid: t.tid,
					cid: t.cid,
					strength: race.teams.get(t.tid)!.strength[0]!,
					won: records.get(t.tid)!.won,
					lost: records.get(t.tid)!.lost,
					gamesRemaining: remaining.get(t.tid)!,
				})),
				numGamesPlayoffSeries: g.get("numGamesPlayoffSeries", "current"),
				playIn: g.get("playIn"),
				byConference: g.get("playoffsByConf", "current") ?? true,
				playoffScale: outlookSettings.playoffScale,
				uncertaintyNow: uncertaintyAt(progress),
				uncertaintyAtDeadline: uncertaintyAt(progressAtDeadline),
				measuredNow: measuredStrengthUncertainty(0, progress),
				measuredAtDeadline: measuredStrengthUncertainty(0, progressAtDeadline),
				daysToDeadline,
				daysLeft,
				seed: season * 7919 + Math.round(progress * 1000),
			});
		}
	}

	const playoffWeight =
		deadline &&
		deadline.curve.regular > 0 &&
		deadline.curve.playoff > 0 &&
		outlookSettings.playoffInjuries
			? deadline.curve.playoff /
				(deadline.curve.regular + deadline.curve.playoff)
			: undefined;
	const outlook: LeagueOutlook = {
		...base,
		...race,
		race: {
			points: new Map(points),
			ranOn: new Map(points),
			rosters: new Map(
				teams.map((t) => [
					t.tid,
					rosterKey(rosters.get(t.tid)!, picks.get(t.tid)!),
				]),
			),
			pointsOf: (tid, players, picks) => {
				base.classBoard = outlook.classBoard;
				return withInjuryView(leagueInjuryMode(), () =>
					teamPoints(base, tid, players, picks),
				);
			},
			run: (points) => raceOn(points, true),
		},
		deadline,
		playoffWeight,
		...(ambition > 0 ? { ambition } : {}),
		playoffGames: playoffGamesNow(),
	};
	if (outlookSettings.buildWithAdded && smartVanillaOn()) {
		outlook.building = buildersOf(outlook, rosters, picks);
	}
	return outlook;
};

// What this season alone is worth at this strength, in the same units as
// franchiseValue.
// The seasons a team builds toward, with the players it will have added
// (LeagueOutlook.building), for strengths worked out by teamStrengths.
const builtOf = new WeakMap<
	readonly number[],
	readonly ((() => number) | undefined)[]
>();
export const seasonValue = (
	outlook: LeagueOutlook,
	y: number,
	s: number,
	tid?: number,
) => {
	const { title, playoff } = curvesFor(outlook, tid);
	return PATIENCE ** y * worthAt(outlook, title[y]!, playoff[y]!, y, s, tid);
};

// A season's title and playoff chances at this strength, as a team counts
// them (seasonValue, franchiseValue): building toward it (buildToward), a
// team far behind counts each point it is short of an even share of the
// title at no less than a point is worth there.
const BUILD_SEASONS = 2;
const raceCache = new WeakMap<
	Curve,
	{
		playoff: Curve;
		weight: number;
		numTeams: number;
		at: number;
		worth: number;
		slope: number;
	}
>();
const raceOf = (
	outlook: Pick<LeagueOutlook, "ambition" | "numTeams">,
	title: Curve,
	playoff: Curve,
	weight: number,
) => {
	let race = raceCache.get(title);
	if (
		!race ||
		race.playoff !== playoff ||
		race.weight !== weight ||
		race.numTeams !== outlook.numTeams
	) {
		const share = 1 / Math.max(2, outlook.numTeams);
		const at = (Math.log(share / (1 - share)) - title.a) / title.b;
		const t = curveAt(title, at);
		const p = curveAt(playoff, at);
		race = {
			playoff,
			weight,
			numTeams: outlook.numTeams,
			at,
			worth: t + weight * p,
			slope: title.b * t * (1 - t) + weight * playoff.b * p * (1 - p),
		};
		raceCache.set(title, race);
	}
	return race;
};
const worthAt = (
	outlook: Pick<LeagueOutlook, "ambition" | "numTeams">,
	title: Curve,
	playoff: Curve,
	y: number,
	s: number,
	tid?: number,
) => {
	const weight = playoffWeightOf(outlook);
	const worth = curveAt(title, s) + weight * curveAt(playoff, s);
	if (
		y === 0 ||
		tid === undefined ||
		!(title.b > 0) ||
		!smartVanillaOn() ||
		!outlookSettingFor(tid, "buildToward")
	) {
		return worth;
	}
	const race = raceOf(outlook, title, playoff, weight);
	if (!(s < race.at)) {
		return worth;
	}
	const building = Math.min(1, y / BUILD_SEASONS);
	return worth + building * (race.worth - race.slope * (race.at - s) - worth);
};

// An ordinary player of this overall, to the nearest quarter point.
const ordinaryLines = new Map<number, SeasonLine>();
const ordinaryLine = (overall: number) => {
	const target = Math.round(overall * 4) / 4;
	let line = ordinaryLines.get(target);
	if (!line) {
		const lo = Math.floor(target);
		const a = playerLine(typicalRatings(lo));
		const b = playerLine(typicalRatings(lo + 1));
		const t = target - lo;
		const mix = (x: number, z: number) => x + t * (z - x);
		line = {
			roleFree: mix(a.roleFree, b.roleFree),
			offense: mix(a.offense, b.offense),
			usage: mix(a.usage, b.usage),
			synergy: typicalSynergy(target),
			guard: TYPICAL_GUARD,
			forward: TYPICAL_FORWARD,
			valueNoPot: target,
			availability: 1,
		};
		ordinaryLines.set(target, line);
	}
	return line;
};

// A team of these overalls, each as much better or worse as it takes for
// what a team holds to be this many points better with them (`points`).
export const addedFor = (
	ladder: readonly number[],
	short: number,
	points: (more?: readonly SeasonLine[]) => number,
) => {
	const own = points();
	const withThem = (better: number) =>
		ladder.map((overall) => ordinaryLine(overall + better));
	let lo = -40;
	let hi = 30;
	while (hi - lo > 0.25) {
		const mid = (lo + hi) / 2;
		if (points(withThem(mid)) - own < short) {
			lo = mid;
		} else {
			hi = mid;
		}
	}
	return withThem(hi);
};

// Those who play: past ten men, a man is on the floor 6% of the game or less.
const ADDED_MEN = 10;

// The players each team will have added, each season it builds toward
// (LeagueOutlook.building): an ordinary team's ten men by overall, each as
// much better or worse as brings the team, with what it holds, level with an
// even share of the title - half of the way next season, with one summer to
// build in. The line it is priced on (worthAt) counted those seasons as in the
// race already, but played its roster with the holes it has now: a 60 and a
// 55 filled two of them for a decade, and did as much for Detroit as Luka
// Doncic at 29 (77) - whom the team that gets there keeps one place for
// (owner's league, 2026-12-29: 9 cents on the dollar by BBGM's trade value).
const buildersOf = (
	outlook: LeagueOutlook,
	rosters: ReadonlyMap<number, readonly Player[]>,
	picks: ReadonlyMap<number, readonly PickLike[]>,
) => {
	const ladder = Array.from({ length: ADDED_MEN }, () => 0);
	for (const players of rosters.values()) {
		const overalls = players
			.map((p) => p.ratings.at(-1)!.ovr)
			.sort((a, b) => b - a);
		for (let k = 0; k < ADDED_MEN; k++) {
			ladder[k]! += (overalls[k] ?? REPLACEMENT_OVR) / rosters.size;
		}
	}
	const building: NonNullable<LeagueOutlook["building"]> = new Map();
	for (const [tid, players] of rosters) {
		if (!outlookSettingFor(tid, "buildToward")) {
			continue;
		}
		const { title, playoff } = curvesFor(outlook, tid);
		const rostersAhead: SeasonLine[][] = [];
		const strengths = teamStrengths(
			outlook,
			tid,
			players,
			picks.get(tid)!,
			undefined,
			undefined,
			undefined,
			undefined,
			(y, lines) => {
				rostersAhead[y] = [...lines] as SeasonLine[];
			},
		);
		const added: (readonly SeasonLine[] | undefined)[] = [];
		for (let y = 1; y <= OUTLOOK_YEARS; y++) {
			if (!(title[y]!.b > 0)) {
				continue;
			}
			const { at } = raceOf(
				outlook,
				title[y]!,
				playoff[y]!,
				playoffWeightOf(outlook),
			);
			const short = Math.min(1, y / BUILD_SEASONS) * (at - strengths[y]!);
			if (!(short > 0)) {
				continue;
			}
			const how = howPlayed(tid);
			const ahead = rosterLinesOf(rostersAhead[y], how);
			added[y] = addedFor(ladder, short, (more) =>
				playedPoints(tid, ahead, undefined, rosterLinesOf(more, how)),
			);
		}
		building.set(tid, added);
	}
	return building;
};

// The title and playoff curves a team prices by: its own measuredUncertainty's
// in the arena's version-against-version leagues, otherwise its own
// (ownCurves), or the league's.
export const curvesFor = (
	outlook: Pick<
		LeagueOutlook,
		"titleCurves" | "playoffCurves" | "otherCurves" | "ownCurves"
	>,
	tid?: number,
) =>
	tid !== undefined &&
	outlook.otherCurves &&
	outlookSettingFor(tid, "measuredUncertainty") !==
		outlookSettings.measuredUncertainty
		? outlook.otherCurves
		: ((tid !== undefined ? outlook.ownCurves?.get(tid) : undefined) ?? {
				title: outlook.titleCurves,
				playoff: outlook.playoffCurves,
			});

// The deadline as a team reads it: what it expects to learn by then by its
// own measuredDeadline.
export const deadlineViewFor = (
	outlook: Pick<LeagueOutlook, "deadline">,
	tid: number,
) => {
	const view = outlook.deadline;
	return view &&
		view.revealedMeasured !== undefined &&
		outlookSettingFor(tid, "measuredDeadline")
		? { ...view, revealed: view.revealedMeasured }
		: view;
};

// A run of seasons at these strengths as franchiseValue reads them: how strong
// the team is in each (with the players it will have added in the ones it is
// building toward, unless as its title chances stand), and what they cost in
// money. Kept with a value, it can be read again once the race for the title
// has changed (raceAgain) without working the strengths out again.
export type Seasons = { at: number[]; money: number };
export const seasonsOf = (
	strengths: readonly number[],
	asItStands = false,
): Seasons => {
	const built = asItStands ? undefined : builtOf.get(strengths);
	let money = 0;
	for (const x of moneyOf.get(strengths) ?? []) {
		if (x !== undefined) {
			money += x;
		}
	}
	return { at: strengths.map((s, y) => built?.[y]?.() ?? s), money };
};

// What each season is worth to a franchise (seasonsValue), less the further off
// it is.
export const seasonWorths = (
	outlook: LeagueOutlook,
	{ at }: Seasons,
	tid?: number,
	asItStands = false,
) => {
	const { title, playoff } = curvesFor(outlook, tid);
	return at.map(
		(s, y) =>
			PATIENCE ** y *
			worthAt(
				outlook,
				title[y]!,
				playoff[y]!,
				y,
				s,
				asItStands ? undefined : tid,
			),
	);
};

// What a run of seasons is worth to a franchise, in titles: discounted title
// chances, plus a sliver for making the playoffs.
export const seasonsValue = (
	outlook: LeagueOutlook,
	{ at, money }: Seasons,
	tid?: number,
	// As its title chances stand, not building toward them (buildToward).
	asItStands = false,
) => {
	const { title, playoff } = curvesFor(outlook, tid);
	let value = -money;
	for (const [y, s] of at.entries()) {
		value +=
			PATIENCE ** y *
			worthAt(
				outlook,
				title[y]!,
				playoff[y]!,
				y,
				s,
				asItStands ? undefined : tid,
			);
	}
	return value;
};
export const franchiseValue = (
	outlook: LeagueOutlook,
	strengths: readonly number[],
	tid?: number,
	asItStands = false,
) => seasonsValue(outlook, seasonsOf(strengths, asItStands), tid, asItStands);
