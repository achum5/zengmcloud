import {
	getCollegeSeasonTournaments,
	schoolSeasonNow,
	schoolSeasonsNow,
} from "./read.ts";
import { baseNilBudget, moneyScale } from "./nilMoney.ts";
import { NUM_GAMES } from "./schedule.ts";

export { baseNilBudget };
import type {
	AdGrade,
	School,
	SchoolSeason,
} from "../../../common/collegeTypes.ts";
import { idb } from "../../db/index.ts";
import { g, helpers } from "../../util/index.ts";
import {
	collegeRoundInProse,
	collegeTourneyInProse,
} from "../../util/helpers.ts";
import {
	SCHOOL_TOURNEY_ROUNDS,
	schoolRoundsWonText,
} from "../../util/schoolRoundsWon.ts";
import { schoolRevenue, schoolSpending } from "./budget.ts";

// THE ATHLETIC DIRECTOR (Alex 12-04: like BBGM's owner; 12-05 stage 11
// card: winning moves the NIL budget up to 40% either way). Once the
// national title game is played he grades every program's season against
// what a program of its prestige usually does - its win% and how far it went
// in the postseason - and next season's NIL budget is the prestige budget
// (collegeNilBudget) moved by his last three grades, the latest counting
// most. Prestige still decides who's rich; a Final Four run at a mid-major
// or a losing season at a blue blood shows up in the money.

export const AD_MAX_MOVE = 0.4;
const GRADES_KEPT = 3;
const WEIGHTS = [0.2, 0.3, 0.5]; // oldest to newest
// A win% this far over what's expected is a grade of 1, and so is going
// this many tournament rounds further.
const WINS_SCALE = 0.25;
const POSTSEASON_SCALE = 4;
// With the league's Budget on, he grades the books too, as a BBGM owner
// does: this much profit over what a program its size makes is a grade of 1
// (at the default salary cap; the league's scales it).
const MONEY_SCALE = 5000;

// How far it went: making the national field and each round won there,
// with a little for the second tournament and a conference title.
export const postseasonScore = (ss: SchoolSeason) =>
	(ss.playoffRoundsWon >= 0 ? 1 + ss.playoffRoundsWon : 0) +
	(ss.secondSeed !== undefined ? 0.3 + 0.15 * (ss.secondRoundsWon ?? 0) : 0) +
	(ss.confTourneyWon ? 0.3 : 0);

const profitOf = (ss: SchoolSeason) => schoolRevenue(ss) - schoolSpending(ss);

const winPct = (ss: SchoolSeason) =>
	ss.won + ss.lost > 0 ? ss.won / (ss.won + ss.lost) : 0.5;

// What programs of a prestige usually do, from every program's season: the
// average around it, the nearest counting most. (Before 2026-12-23 a straight
// line through them, but March isn't one: a low-major and a mid-major both
// usually miss the tournament and a blue blood usually makes it, so the line
// asked too much of the programs in the middle, and their coaches were fired
// about eight times as often as a small one's for the same work.)
// Where few are near, as at the very top, it reaches out to PEERS of them, so a
// blue blood isn't asked for just what it did itself.
const PRESTIGE_SPREAD = 6;
const PEERS = 12;
const smooth = (points: [number, number][]) => (x: number) => {
	const away = points.map(([px]) => Math.abs(px - x)).sort((a, b) => a - b);
	const spread = Math.max(
		PRESTIGE_SPREAD,
		away[Math.min(PEERS, away.length) - 1]! / 1.5,
	);
	let total = 0;
	let sum = 0;
	for (const [px, y] of points) {
		const w = Math.exp(-(((px - x) / spread) ** 2) / 2) + 1e-9;
		total += w;
		sum += w * y;
	}
	return sum / total;
};

// Win% and postseasonScore of a program with prestige 0, 10, ... 100, for
// college's first season, with none behind it to go by (5-season probe,
// 2026-12-23).
const USUAL_WINP = [
	0.36, 0.4, 0.44, 0.49, 0.52, 0.54, 0.55, 0.59, 0.65, 0.68, 0.7,
];
const USUAL_POSTSEASON = [
	0.05, 0.1, 0.13, 0.17, 0.23, 0.35, 0.53, 1.06, 1.9, 2.3, 2.4,
];
const between = (table: number[]) => (prestige: number) => {
	const x = helpers.bound(prestige / 10, 0, table.length - 1);
	const i = Math.min(table.length - 2, Math.floor(x));
	return table[i]! + (x - i) * (table[i + 1]! - table[i]!);
};

// What the athletic director expects of a season, by the program's prestige
// as it starts: what programs like it did the season before. Known from
// opening night, and what he grades it against. (Profit: undefined with the
// league's Budget off, or with no season's books to go by yet.)
export const expectations = async (season: number) => {
	const before = (await schoolSeasonsNow(season - 1)).filter(
		(ss) => ss.won + ss.lost > 0 && ss.prestige !== undefined,
	);
	const books = before.filter((ss) => ss.revenues !== undefined);
	return {
		winp:
			before.length > 1
				? smooth(before.map((ss) => [ss.prestige, winPct(ss)]))
				: between(USUAL_WINP),
		postseason:
			before.length > 1
				? smooth(before.map((ss) => [ss.prestige, postseasonScore(ss)]))
				: between(USUAL_POSTSEASON),
		profit:
			g.get("budget") && books.length > 1
				? smooth(books.map((ss) => [ss.prestige, profitOf(ss)]))
				: undefined,
	};
};

const round3 = (x: number) => Math.round(x * 1000) / 1000;

// His grades weighed into how far the budget moves (-0.4 to +0.4).
export const adMove = (s: Pick<School, "adGrades">) => {
	const grades = s.adGrades ?? [];
	const weights = WEIGHTS.slice(WEIGHTS.length - grades.length);
	let mood = 0;
	for (const [i, row] of grades.entries()) {
		mood += weights[i]! * row.grade;
	}
	return AD_MAX_MOVE * Math.tanh(mood);
};

// The school's NIL budget for next season (thousands): what's committed to
// returners, signees and transfers can't go past it.
export const nilBudgetOf = (s: Pick<School, "prestige" | "adGrades">) =>
	Math.round((baseNilBudget(s.prestige) * (1 + adMove(s))) / 10) * 10;

// Grades every program on the season just played, once.
export const gradeSeasons = async (season: number) => {
	const schools = await idb.cache.schools.getAll();
	const rows = new Map<number, SchoolSeason>();
	for (const s of schools) {
		const ss = await schoolSeasonNow(s.sid, season);
		if (ss && ss.won + ss.lost > 0) {
			rows.set(s.sid, ss);
		}
	}
	if (rows.size < 2) {
		return;
	}
	// Expected of a program its size: prestige as the season started.
	const expected = await expectations(season);
	const withMoney = [...rows.values()].filter(
		(ss) => ss.revenues !== undefined,
	);
	// (College's first season has no books behind it: against its own.)
	const expectedMoney =
		expected.profit ??
		(g.get("budget") && withMoney.length > 1
			? smooth(withMoney.map((ss) => [ss.prestige, profitOf(ss)]))
			: undefined);
	for (const s of schools) {
		const ss = rows.get(s.sid);
		if (!ss || s.adGrades?.some((row) => row.season === season)) {
			continue;
		}
		const wins = winPct(ss) - expected.winp(ss.prestige);
		const postseason = postseasonScore(ss) - expected.postseason(ss.prestige);
		const money =
			expectedMoney && ss.revenues !== undefined
				? Math.round(profitOf(ss) - expectedMoney(ss.prestige))
				: undefined;
		const grade: AdGrade = {
			season,
			wins: round3(wins),
			postseason: round3(postseason),
			grade: round3(
				wins / WINS_SCALE +
					postseason / POSTSEASON_SCALE +
					(money ?? 0) / (MONEY_SCALE * moneyScale()),
			),
		};
		if (money !== undefined) {
			grade.money = money;
		}
		s.adGrades = [...(s.adGrades ?? []), grade].slice(-GRADES_KEPT);
		await idb.cache.schools.put(s);
	}
};

// --- What he asks of a coach -------------------------------------------------

// How far in March he asks for, by the postseasonScore expected of the
// program (1: in the national field, plus 1 a round won): nothing where
// programs like it mostly miss it.
type PostseasonGoal = "field" | "win" | "regional";
const postseasonGoal = (expected: number): PostseasonGoal | undefined =>
	expected >= 2.5
		? "regional"
		: expected >= 1.6
			? "win"
			: expected >= 0.75
				? "field"
				: undefined;
const GOAL_ROUNDS: Record<PostseasonGoal, number> = {
	field: 0,
	win: 1,
	regional: 2,
};
const regionalInProse = () =>
	collegeRoundInProse(SCHOOL_TOURNEY_ROUNDS - 1 - GOAL_ROUNDS.regional) ??
	"regional semifinals";

// Its season is over: left out of the national field, or beaten in it.
const outOfTournament = async (ss: SchoolSeason, season: number) => {
	const national = (await getCollegeSeasonTournaments(season)).find(
		(row) => row.college.kind === "ncaa",
	);
	return (
		!!national &&
		(ss.playoffRoundsWon < 0 ||
			national.series.some((round) =>
				round.some(
					({ home, away }) =>
						(home.tid === ss.tid && (away?.won ?? 0) > 0) ||
						(away?.tid === ss.tid && home.won > 0),
				),
			))
	);
};

// A program's games in a season: the regular season, and about two after it.
const SEASON_GAMES = NUM_GAMES + 2;

// The goals for a coach of a program of this prestige.
export const goalsAt = (
	expected: Awaited<ReturnType<typeof expectations>>,
	prestige: number,
) => ({
	wins: Math.round(expected.winp(prestige) * SEASON_GAMES),
	postseason: postseasonGoal(expected.postseason(prestige)),
	profit: expected.profit ? Math.round(expected.profit(prestige)) : undefined,
});

// This season's goals for the coach of a school, and how he's doing against
// them so far (its record, its run in March, its books). met is undefined
// while a goal's still open.
export const adGoals = async (sid: number, season = g.get("season")) => {
	const ss = await schoolSeasonNow(sid, season);
	if (!ss) {
		return;
	}
	const goals = goalsAt(await expectations(season), ss.prestige);
	const over = await outOfTournament(ss, season);
	const met = (done: boolean) => done || (over ? false : undefined);
	const profit = Math.round(profitOf(ss));
	return {
		wins: { goal: goals.wins, now: ss.won, met: met(ss.won >= goals.wins) },
		postseason: goals.postseason
			? {
					goal: goals.postseason,
					text: {
						field: `Make the ${collegeTourneyInProse()}`,
						win: `Win a ${collegeTourneyInProse()} game`,
						regional: `Make the ${regionalInProse()}`,
					}[goals.postseason],
					met: met(ss.playoffRoundsWon >= GOAL_ROUNDS[goals.postseason]),
				}
			: undefined,
		profit:
			goals.profit === undefined
				? undefined
				: { goal: goals.profit, now: profit, met: met(profit >= goals.profit) },
	};
};
const money = (amount: number) =>
	`${amount < 0 ? "-" : ""}${helpers.formatCurrency(Math.abs(amount) / 1000, "M")}`;

// The start of his letter once the season's over (carousel.ts): what he
// asked for and what he got.
export const seasonReview = async (sid: number, season: number) => {
	const ss = await schoolSeasonNow(sid, season);
	const goals = await adGoals(sid, season);
	if (!ss || !goals) {
		return;
	}
	const and = (parts: string[]) =>
		parts.length > 1
			? `${parts.slice(0, -1).join(", ")} and ${parts.at(-1)}`
			: parts[0];
	const tourney = collegeTourneyInProse();
	const asked = [`${goals.wins.goal} wins`];
	const got = [`went ${ss.won}-${ss.lost}`];
	if (goals.postseason) {
		asked.push(
			{
				field: `a ${tourney} bid`,
				win: `a ${tourney} win`,
				regional: `a trip to the ${regionalInProse()}`,
			}[goals.postseason.goal],
		);
	}
	const run = schoolRoundsWonText(ss);
	if (run !== "") {
		// ("made regional finals", "won Invitational", "national champions")
		got.push(
			/^(made|won) /.test(run)
				? run.replace(" ", " the ")
				: "won the national title",
		);
	} else if (goals.postseason) {
		got.push(`missed the ${tourney}`);
	}
	if (goals.profit) {
		asked.push(
			goals.profit.goal >= 0
				? `a ${money(goals.profit.goal)} profit`
				: `no more than ${money(-goals.profit.goal)} in losses`,
		);
		got.push(
			goals.profit.now >= 0
				? `made ${money(goals.profit.now)}`
				: `lost ${money(-goals.profit.now)}`,
		);
	}
	return `I asked for ${and(asked)}. You ${and(got)}.`;
};

// How safe a coach's job is, from his athletic director's running mood
// (carousel.ts): fired at a Total of -1.
type JobSecurity = "new" | "secure" | "warm" | "hot";
export const jobSecurity = async (
	sid: number,
	season = g.get("season"),
): Promise<JobSecurity | undefined> => {
	const s = await idb.cache.schools.get(sid);
	const ss = await schoolSeasonNow(sid, season);
	if (!s || !ss) {
		return;
	}
	if (season < (s.gracePeriodEnd ?? season + 2)) {
		return "new";
	}
	const mood = ss.ownerMood;
	const total = mood ? mood.wins + mood.playoffs + mood.money : 0;
	return total >= 0 ? "secure" : total > -0.5 ? "warm" : "hot";
};
