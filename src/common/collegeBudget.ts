import {
	DEFAULT_LEVEL,
	MAX_LEVEL,
	levelToAmount,
	levelToEffect,
} from "./budgetLevels.ts";
import { SALARY_CAP_SCALE_LEGACY } from "./constants.ts";
import { helpers } from "./helpers.ts";

// A SCHOOL'S BUDGET (Alex 12-05: BBGM's finances for schools too, under the
// league's Budget setting). The same four expense levels as a pro team's,
// 1 to 100 with 34 neutral, the same 3-season average deciding their
// effects, and a ticket price - in real college basketball money (2024-25
// programs: Kentucky about $33M revenue and $30M spent, Utah $18.5M and
// $11.2M, the thriftiest low-majors under $1M spent).
//
// Every amount is thousands of dollars a season unless it says otherwise.

export const SCHOOL_BUDGET_KEYS = [
	"coaching",
	"facilities",
	"health",
	"scouting",
] as const;
export type SchoolBudgetKey = (typeof SCHOOL_BUDGET_KEYS)[number];

export type SchoolBudget = Record<SchoolBudgetKey, number> & {
	// Dollars.
	ticketPrice: number;
};

export type SchoolRevenues = {
	ticket: number;
	media: number;
	donations: number;
	tourney: number;
};
export type SchoolExpenses = Record<SchoolBudgetKey, number> & {
	nil: number;
};

// A program's level when nobody sets it, and every program's with the
// Budget setting off: the biggest programs (facilities about 72 and up) at
// the neutral level, as pro teams, smaller ones lower (a low-major about 7%
// worse player development a season). A small part of why big programs stay
// big.
export const autoSchoolLevel = (facilities: number) =>
	helpers.bound(
		Math.round(DEFAULT_LEVEL + 0.4 * Math.min(0, facilities - 72)),
		1,
		MAX_LEVEL,
	);

// What a program of this prestige spends on one expense at the neutral level:
// about $3.7M at a blue blood, under $1M at a low-major. Every amount here is
// at the default salary cap; `scale` is the league's (common/collegeNil.ts
// collegeMoneyScale), as BBGM's money follows its cap.
const expenseScale = (prestige: number) => 100 + 38 * prestige;

// A level's cost a season, BBGM's curve (1 is three quarters of neutral, 100
// one and a half times) scaled to the program.
export const schoolExpenseAmount = (
	level: number,
	prestige: number,
	scale = 1,
) =>
	Math.round(
		(scale *
			expenseScale(prestige) *
			levelToAmount(level, SALARY_CAP_SCALE_LEGACY)) /
			levelToAmount(DEFAULT_LEVEL, SALARY_CAP_SCALE_LEGACY) /
			10,
	) * 10;

// Ticket price (dollars) that about fills the building most nights.
export const autoSchoolTicketPrice = (prestige: number, scale = 1) =>
	Math.round(scale * (8 + 0.45 * prestige) * 100) / 100;

// Conference media money a season, by conference tier (power to low-major).
export const SCHOOL_MEDIA_BY_TIER: Record<1 | 2 | 3 | 4, number> = {
	1: 9000,
	2: 3500,
	3: 1000,
	4: 300,
};

// Boosters and sponsors a season: $8M at the very top, a few hundred
// thousand at a small school, more after winning.
export const schoolDonations = (prestige: number, winPct: number) =>
	80 * (prestige / 10) ** 2 * (0.8 + 0.4 * winPct);

// The share of a program's NIL budget its collective and boosters give (the
// rest is the school's revenue sharing, out of its own money): in 2025-26
// third-party NIL was about 60% of a power-conference roster's cost.
export const NIL_COLLECTIVE_SHARE = 0.6;

// Money for a national tournament game played (the real unit, about $2M,
// is paid out over six years and shared with the conference), and for a
// second tournament game.
export const SCHOOL_TOURNEY_GAME = 1500;
export const SCHOOL_SECOND_TOURNEY_GAME = 100;

// A home crowd: a share of the building by prestige and this season's
// winning, the facilities level's ticket demand (BBGM's effect, times 4 -
// college crowds follow the arena more), and the ticket price against the
// auto one.
export const schoolAttendance = ({
	facilitiesLevel,
	prestige,
	stadiumCapacity,
	ticketPrice,
	winPct,
	scale = 1,
}: {
	facilitiesLevel: number;
	prestige: number;
	stadiumCapacity: number;
	ticketPrice: number;
	winPct: number;
	scale?: number;
}) => {
	let share = 0.3 + (0.6 * prestige) / 100 + 0.4 * (winPct - 0.5);
	share *= 1 + 4 * 0.0375 * levelToEffect(facilitiesLevel);
	const auto = autoSchoolTicketPrice(prestige, scale);
	share *= (auto / Math.max(1, ticketPrice)) ** 1.5;
	return Math.round(helpers.bound(share, 0.05, 1) * stadiumCapacity);
};

// Scouting: how much faster (or slower) a coach's work sharpens recruits'
// ratings than at the program's own size's level (up to about +-50%).
export const schoolScoutingEffect = (level: number, autoLevel: number) =>
	0.5 * (levelToEffect(level) - levelToEffect(autoLevel));

// Facilities: how much the program's facilities look better or worse to
// recruits (school.facilities points, against the program's own level).
export const schoolFacilitiesEffect = (level: number, autoLevel: number) =>
	25 * (levelToEffect(level) - levelToEffect(autoLevel));

// A school's budget as it stands: its coach's levels (a computer school's
// follow its size), and the ticket price set automatically unless its coach
// sets it himself.
export const schoolBudgetFor = (
	s: {
		facilities: number;
		prestige: number;
		budget?: SchoolBudget;
		autoTicketPrice?: boolean;
	},
	coached: boolean,
	scale = 1,
): SchoolBudget => {
	const budget = s.budget ?? {
		coaching: autoSchoolLevel(s.facilities),
		facilities: autoSchoolLevel(s.facilities),
		health: autoSchoolLevel(s.facilities),
		scouting: autoSchoolLevel(s.facilities),
		ticketPrice: autoSchoolTicketPrice(s.prestige, scale),
	};
	if (s.autoTicketPrice === false && coached) {
		return budget;
	}
	return { ...budget, ticketPrice: autoSchoolTicketPrice(s.prestige, scale) };
};
