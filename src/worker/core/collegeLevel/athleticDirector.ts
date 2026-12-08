import { schoolSeasonNow } from "./read.ts";
import { baseNilBudget, moneyScale } from "./nilMoney.ts";

export { baseNilBudget };
import type {
	AdGrade,
	School,
	SchoolSeason,
} from "../../../common/collegeTypes.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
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

// Least squares line of y on x.
const fitLine = (points: [number, number][]) => {
	const n = points.length;
	const mx = points.reduce((sum, [x]) => sum + x, 0) / n;
	const my = points.reduce((sum, [, y]) => sum + y, 0) / n;
	let sxy = 0;
	let sxx = 0;
	for (const [x, y] of points) {
		sxy += (x - mx) * (y - my);
		sxx += (x - mx) ** 2;
	}
	const slope = sxx > 0 ? sxy / sxx : 0;
	return (x: number) => my + slope * (x - mx);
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
	const all = [...rows.values()];
	const expectedWins = fitLine(all.map((ss) => [ss.prestige, winPct(ss)]));
	const expectedPost = fitLine(
		all.map((ss) => [ss.prestige, postseasonScore(ss)]),
	);
	const withMoney = all.filter((ss) => ss.revenues !== undefined);
	const expectedMoney =
		g.get("budget") && withMoney.length >= 2
			? fitLine(withMoney.map((ss) => [ss.prestige, profitOf(ss)]))
			: undefined;
	for (const s of schools) {
		const ss = rows.get(s.sid);
		if (!ss || s.adGrades?.some((row) => row.season === season)) {
			continue;
		}
		const wins = winPct(ss) - expectedWins(ss.prestige);
		const postseason = postseasonScore(ss) - expectedPost(ss.prestige);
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
