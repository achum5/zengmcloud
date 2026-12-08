import { sidOfTid } from "../../../common/college.ts";
import { DEFAULT_LEVEL, MAX_LEVEL } from "../../../common/budgetLevels.ts";
import {
	NIL_COLLECTIVE_SHARE,
	SCHOOL_BUDGET_KEYS,
	SCHOOL_MEDIA_BY_TIER,
	SCHOOL_SECOND_TOURNEY_GAME,
	SCHOOL_TOURNEY_GAME,
	autoSchoolLevel,
	autoSchoolTicketPrice,
	schoolAttendance,
	schoolDonations,
	schoolBudgetFor,
	schoolExpenseAmount,
	type SchoolBudget,
	type SchoolBudgetKey,
} from "../../../common/collegeBudget.ts";
import type {
	CollegeScheduleGame,
	School,
	SchoolSeason,
} from "../../../common/collegeTypes.ts";
import { idb } from "../../db/index.ts";
import { g, helpers, toUI } from "../../util/index.ts";
import { NUM_GAMES } from "./schedule.ts";
import {
	getSchoolSeason,
	getSchoolSeasons,
	schoolSeasonNow,
	schoolSeasonsNow,
} from "./read.ts";
import { NUM_PRIOR_SEASONS_TEAM_SEASONS } from "../../db/Cache.ts";
import { baseNilBudget, moneyScale } from "./nilMoney.ts";

// A school's budget at work (common/collegeBudget.ts): its expense levels,
// their 3-season averages that decide what they do, and each game's money.

const NUM_SEASONS = 3;

// Someone coaches it and sets its budget (computer schools' follow their
// size each season).
const coachedSids = () => new Set(g.get("collegeUserSids") ?? []);

export const autoSchoolBudget = (
	s: Pick<School, "facilities" | "prestige">,
): SchoolBudget => {
	const level = autoSchoolLevel(s.facilities);
	return {
		coaching: level,
		facilities: level,
		health: level,
		scouting: level,
		ticketPrice: autoSchoolTicketPrice(s.prestige, moneyScale()),
	};
};

export const schoolBudgetOf = (s: School): SchoolBudget =>
	schoolBudgetFor(s, coachedSids().has(s.sid), moneyScale());

// Each season: computer schools' levels follow their size; a coached
// school keeps its coach's.
export const refreshSchoolBudgets = async () => {
	const coached = coachedSids();
	for (const s of await idb.cache.schools.getAll()) {
		if (coached.has(s.sid) && s.budget) {
			continue;
		}
		s.budget = autoSchoolBudget(s);
		await idb.cache.schools.put(s);
	}
};

// (The cache holds the last three seasons, as a pro team's; older ones are
// on disk.)
const getRow = async (season: number, sid: number) => {
	const cached = await schoolSeasonNow(sid, season);
	if (cached || season >= g.get("season") - NUM_PRIOR_SEASONS_TEAM_SEASONS) {
		return cached;
	}
	const db: typeof idb.league | undefined = idb.league;
	return db ? getSchoolSeason(sid, season) : undefined;
};

// A school's rows for the three seasons through this one (oldest first).
export const lastThreeRows = (sid: number, through = g.get("season")) =>
	Promise.all([through - 2, through - 1, through].map((y) => getRow(y, sid)));

// The level whose effect a school gets: the average over its last three
// seasons' games, as BBGM's getLevelLastThree (seasons not played count at
// its own size's level). With the Budget setting off, levels are what they
// were before schools had budgets: coaching by the program's size, the rest
// neutral (BBGM's own budget-off level).
export const schoolLevelLastThree = async (
	s: School,
	key: SchoolBudgetKey,
	rowsIn?: (SchoolSeason | undefined)[],
) => {
	const auto = autoSchoolLevel(s.facilities);
	if (!g.get("budget")) {
		return key === "coaching" ? auto : DEFAULT_LEVEL;
	}
	const rows = rowsIn ?? (await lastThreeRows(s.sid));
	let sum = 0;
	let games = 0;
	let missing = 0;
	for (const [i, row] of rows.entries()) {
		const levels = row?.expenseLevels;
		if (levels && levels.games > 0) {
			sum += levels[key];
			games += levels.games;
		} else if (row && row.won + row.lost > 0) {
			// Played before budgets were kept.
			sum += auto * (row.won + row.lost);
			games += row.won + row.lost;
		} else if (i < rows.length - 1 || !row) {
			missing += 1;
		}
	}
	missing = Math.min(NUM_SEASONS, missing);
	sum += auto * missing * NUM_GAMES;
	games += missing * NUM_GAMES;
	return games > 0 ? Math.round(sum / games) : auto;
};

// Every school's rows for the three seasons through one, a season's rows
// read at once.
export const lastThreeRowsAll = async (through: number) => {
	const bySid = new Map<number, (SchoolSeason | undefined)[]>();
	const seasons = [through - 2, through - 1, through];
	for (const [i, season] of seasons.entries()) {
		const db: typeof idb.league | undefined = idb.league;
		const rows =
			season >= g.get("season") - NUM_PRIOR_SEASONS_TEAM_SEASONS
				? await schoolSeasonsNow(season)
				: db
					? await getSchoolSeasons(season)
					: [];
		for (const row of rows) {
			let list = bySid.get(sidOfTid(row.tid));
			if (!list) {
				list = [undefined, undefined, undefined];
				bySid.set(sidOfTid(row.tid), list);
			}
			list[i] = row;
		}
	}
	return (sid: number) => bySid.get(sid) ?? [undefined, undefined, undefined];
};

export const schoolLevelsLastThree = async (s: School) => {
	const rows = await lastThreeRows(s.sid);
	const levels = {} as Record<SchoolBudgetKey, number>;
	for (const key of SCHOOL_BUDGET_KEYS) {
		levels[key] = await schoolLevelLastThree(s, key, rows);
	}
	return levels;
};

const tierOf = (cid: number) =>
	g.get("collegeConfs")?.find((c) => c.cid === cid)?.tier ?? 3;

const winPctOf = (ss: SchoolSeason) =>
	ss.won + ss.lost > 0 ? ss.won / (ss.won + ss.lost) : 0.5;

// A home crowd, and its gate (thousands).
export const schoolGate = async (s: School, ss: SchoolSeason) => {
	const budget = schoolBudgetOf(s);
	const att = schoolAttendance({
		facilitiesLevel: await schoolLevelLastThree(s, "facilities"),
		prestige: s.prestige,
		stadiumCapacity: s.stadiumCapacity,
		ticketPrice: budget.ticketPrice,
		winPct: winPctOf(ss),
		scale: moneyScale(),
	});
	return { att, ticket: (att * budget.ticketPrice) / 1000 };
};

// One game's money for one school: its share of the season's media money
// and donations, the gate at home, tournament money, and a game's worth of
// its expenses and NIL (tournament games pay none, as BBGM's playoffs).
// Returns the crowd at a home game (the box score's attendance).
export const schoolGameMoney = async (
	s: School,
	ss: SchoolSeason,
	game: Pick<CollegeScheduleGame, "kind" | "neutralSite">,
	isHome: boolean,
) => {
	const revenues = (ss.revenues ??= {
		ticket: 0,
		media: 0,
		donations: 0,
		tourney: 0,
	});
	const expenses = (ss.expenses ??= {
		coaching: 0,
		facilities: 0,
		health: 0,
		scouting: 0,
		nil: 0,
	});
	const levels = (ss.expenseLevels ??= {
		coaching: 0,
		facilities: 0,
		health: 0,
		scouting: 0,
		games: 0,
	});
	let revenue = 0;
	let spent = 0;
	let att: number | undefined;

	if (isHome && !game.neutralSite) {
		const gate = await schoolGate(s, ss);
		att = gate.att;
		revenues.ticket += gate.ticket;
		revenue += gate.ticket;
		ss.att = (ss.att ?? 0) + gate.att;
		ss.gpHome = (ss.gpHome ?? 0) + 1;
	}

	const scale = moneyScale();
	if (game.kind === "ncaa" || game.kind === "nit") {
		const money =
			scale *
			(game.kind === "ncaa" ? SCHOOL_TOURNEY_GAME : SCHOOL_SECOND_TOURNEY_GAME);
		revenues.tourney += money;
		revenue += money;
	} else {
		const media = (scale * SCHOOL_MEDIA_BY_TIER[tierOf(ss.cid)]) / NUM_GAMES;
		// Boosters, and the collective's part of the NIL budget.
		const donations =
			(scale * schoolDonations(s.prestige, winPctOf(ss)) +
				NIL_COLLECTIVE_SHARE * baseNilBudget(s.prestige)) /
			NUM_GAMES;
		revenues.media += media;
		revenues.donations += donations;
		revenue += media + donations;

		const budget = schoolBudgetOf(s);
		for (const key of SCHOOL_BUDGET_KEYS) {
			const amount =
				schoolExpenseAmount(budget[key], s.prestige, scale) / NUM_GAMES;
			expenses[key] += amount;
			spent += amount;
			levels[key] += budget[key];
		}
		levels.games += 1;
		const nil = (ss.nilPayroll ?? 0) / NUM_GAMES;
		expenses.nil += nil;
		spent += nil;
	}

	ss.cash = (ss.cash ?? 0) + revenue - spent;
	return att;
};

export const schoolRevenue = (ss: SchoolSeason) =>
	ss.revenues
		? ss.revenues.ticket +
			ss.revenues.media +
			ss.revenues.donations +
			ss.revenues.tourney
		: 0;

export const schoolSpending = (ss: SchoolSeason) =>
	ss.expenses
		? ss.expenses.coaching +
			ss.expenses.facilities +
			ss.expenses.health +
			ss.expenses.scouting +
			ss.expenses.nil
		: 0;

// The coach's expense levels and ticket price (the Finances page's form).
export const updateSchoolBudget = async ({
	budgetLevels,
	autoTicketPrice,
}: {
	budgetLevels: SchoolBudget;
	autoTicketPrice: boolean;
}) => {
	const sid = g.get("userSid");
	if (sid === undefined || !coachedSids().has(sid)) {
		return;
	}
	const s = await idb.cache.schools.get(sid);
	if (!s) {
		return;
	}
	const budget = { ...schoolBudgetOf(s) };
	for (const key of SCHOOL_BUDGET_KEYS) {
		const level = budgetLevels[key];
		if (!Number.isNaN(level)) {
			budget[key] = helpers.bound(Math.round(level), 1, MAX_LEVEL);
		}
	}
	if (!Number.isNaN(budgetLevels.ticketPrice)) {
		budget.ticketPrice = Math.max(0, budgetLevels.ticketPrice);
	}
	s.budget = budget;
	s.autoTicketPrice = autoTicketPrice;
	await idb.cache.schools.put(s);
	await toUI("realtimeUpdate", [["teamFinances"]]);
};

// A home crowd at this ticket price, for the form.
export const schoolProjectedAttendance = async (
	sid: number,
	ticketPrice: number,
) => {
	const s = await idb.cache.schools.get(sid);
	if (!s) {
		return 0;
	}
	const ss = await getRow(g.get("season"), sid);
	return schoolAttendance({
		facilitiesLevel: await schoolLevelLastThree(s, "facilities"),
		prestige: s.prestige,
		stadiumCapacity: s.stadiumCapacity,
		ticketPrice,
		winPct: ss ? winPctOf(ss) : 0.5,
		scale: moneyScale(),
	});
};
