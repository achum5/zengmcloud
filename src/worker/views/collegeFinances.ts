import {
	collegeClassLabel,
	collegeYear,
	sidOfTid,
} from "../../common/college.ts";
import { collegeNilBudget } from "../../common/college.ts";
import { PLAYER } from "../../common/constants.ts";
import { idb } from "../db/index.ts";
import { g } from "../util/index.ts";
import { player } from "../core/index.ts";
import { adMove } from "../core/collegeLevel/athleticDirector.ts";
import {
	collegeStayOpen,
	nilBudgetOf,
	nilCommitted,
} from "../core/collegeLevel/stay.ts";
import { getSchools, getSchoolSeasonsOf } from "../core/collegeLevel/read.ts";
import { SCHOOL_TOURNEY_ROUNDS } from "./collegeHistory.ts";
import {
	schoolBudgetOf,
	schoolLevelsLastThree,
} from "../core/collegeLevel/budget.ts";
import {
	autoSchoolLevel,
	autoSchoolTicketPrice,
} from "../../common/collegeBudget.ts";

// A school on the Team Finances page: NIL where a pro team has salaries -
// this season's and next season's, against the NIL budget its athletic
// director sets - and its seasons' wins, prestige and NIL in the charts.

// NIL a roster player or signee is down for next season (thousands), if
// it's settled: an agreed one-year deal, or a signee's.
const nextSeasonNil = (
	p: Parameters<typeof collegeYear>[0] & {
		school?: { year0: number; nil?: number };
		stay?: { answer?: string; offer?: number; ask: number };
		recruit?: unknown;
	},
	season: number,
) => {
	const ps = p.school!;
	if (p.recruit) {
		// In the transfer portal: nothing settled here.
		return undefined;
	}
	if (ps.year0 > season) {
		return ps.nil ?? 0;
	}
	if (collegeStayOpen()) {
		return p.stay?.answer === "yes" ? (p.stay.offer ?? p.stay.ask) : undefined;
	}
	if (g.get("collegePortalRound") !== undefined) {
		// The screen has closed: this is his deal for next season.
		return ps.nil ?? 0;
	}
	return undefined;
};

export const schoolFinances = async (tid: number, show: string) => {
	const sid = sidOfTid(tid);
	const schools = await getSchools();
	const school = schools.get(sid);
	if (!school) {
		return { errorMessage: "Invalid team ID." };
	}
	const season = g.get("season");

	const playersRaw = (
		await idb.cache.players.indexGetAll("playersByTid", PLAYER.COLLEGE)
	).filter(
		(p) =>
			(p.school?.sid === sid && p.school.exit === undefined) ||
			p.recruit?.coached?.[sid]?.offer !== undefined,
	);
	const formatted = await player.formatAll(playersRaw, {
		attrs: ["pid", "firstName", "lastName", "age", "injury", "watch"],
		ratings: ["ovr", "pot", "skills", "pos"],
		season,
		showNoStats: true,
		showRookies: true,
		fuzz: true,
	});
	const rawByPid = new Map(playersRaw.map((p) => [p.pid, p]));

	const players = formatted.map((p) => {
		const raw = rawByPid.get(p.pid)!;
		// A recruit with an offer out: what he'd be paid, not signed.
		const offer = raw.school ? undefined : raw.recruit?.coached?.[sid]?.offer;
		const onRoster = !!raw.school && raw.school.year0 <= season;
		return {
			...p,
			classLabel: raw.school
				? collegeClassLabel({ collegeYear0: raw.school.year0 }, season)
				: "HS",
			classSort: raw.school
				? (collegeYear({ collegeYear0: raw.school.year0 }, season) ?? 0)
				: 0,
			nil: onRoster ? (raw.school!.nil ?? 0) : undefined,
			nextNil: raw.school ? nextSeasonNil(raw, season) : offer,
			offered: offer !== undefined,
		};
	});

	const payroll = players.reduce((sum, p) => sum + (p.nil ?? 0), 0);
	const nilBudget = nilBudgetOf(school);
	const committed = await nilCommitted(sid);

	const schoolSeasons = await getSchoolSeasonsOf(sid);
	const numSeasons =
		show === "all" ? schoolSeasons.length : Number.parseInt(show);
	const M = (x: number | undefined) => (x ?? 0) / 1000;
	const barData = schoolSeasons.slice(-numSeasons).map((ss) => ({
		season: ss.season,
		won: ss.won,
		prestige: ss.prestige,
		pop: school.pop,
		att: ss.gpHome ? (ss.att ?? 0) / ss.gpHome : 0,
		revenuesTicket: M(ss.revenues?.ticket),
		revenuesMedia: M(ss.revenues?.media),
		revenuesDonations: M(ss.revenues?.donations),
		revenuesTourney: M(ss.revenues?.tourney),
		expensesNil: M(ss.expenses?.nil),
		expensesCoaching: M(ss.expenses?.coaching),
		expensesHealth: M(ss.expenses?.health),
		expensesFacilities: M(ss.expenses?.facilities),
		expensesScouting: M(ss.expenses?.scouting),
		cash: M(ss.cash),
		// (Kept from the season the rows were first made: see
		// startCollegeSeason. This season's, if not kept, is today's.)
		nilBudget: (ss.nilBudget ?? (ss.season === season ? nilBudget : 0)) / 1000,
		nilPayroll: (ss.nilPayroll ?? (ss.season === season ? payroll : 0)) / 1000,
		champ: ss.tourneyRoundsWon >= SCHOOL_TOURNEY_ROUNDS,
	}));
	const numGames = Math.max(35, ...barData.map((row) => row.won));

	// The expense levels form, as a pro team's (budget.ts).
	const budget = schoolBudgetOf(school);
	const autoTicketPrice = autoSchoolTicketPrice(school.prestige);
	const otherTicketPrices = [...schools.values()]
		.filter((s) => s.sid !== sid)
		.map((s) => schoolBudgetOf(s).ticketPrice)
		.sort((a, b) => b - a);
	const editable =
		g.get("userSid") === sid &&
		(g.get("collegeUserSids") ?? []).includes(sid) &&
		!g.get("spectator");

	return {
		tid,
		show,
		school: {
			sid,
			region: school.region,
			name: school.name,
			season,
			players,
			payroll,
			nilBudget,
			committed,
			// The prestige budget, and the athletic director's grades that move it.
			baseBudget: collegeNilBudget(school.prestige, g.get("collegeNilScale")),
			adMove: adMove(school),
			adGrades: school.adGrades ?? [],
			barData,
			numGames,
			prestige: school.prestige,
			autoLevel: autoSchoolLevel(school.facilities),
			maxStadiumCapacity: Math.max(
				...[...schools.values()].map((s) => s.stadiumCapacity),
			),
			budget,
			autoTicketPrice,
			autoTicketPriceOn: school.autoTicketPrice !== false || !editable,
			expenseLevelsLastThree: await schoolLevelsLastThree(school),
			otherTicketPrices,
			editable,
		},
	};
};

export type SchoolFinancesData = Extract<
	Awaited<ReturnType<typeof schoolFinances>>,
	{ school: unknown }
>["school"];
