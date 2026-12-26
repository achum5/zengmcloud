import { placeCollegePlayer } from "./players.ts";
import { settleFace } from "../../util/face.ts";
import { putSchoolSeason, schoolSeasonNow } from "./read.ts";
import { getUserSidHistory } from "./userSidHistory.ts";
import {
	autoSchoolLevel,
	schoolFacilitiesEffect,
	schoolScoutingEffect,
} from "../../../common/collegeBudget.ts";
import { schoolLevelLastThree } from "./budget.ts";
import { logSchoolSigning, moveScore, notifyRecruiting } from "./events.ts";
import { nilBudgetOf } from "./athleticDirector.ts";
import {
	classPoints,
	COLLEGE_SEASONS,
	homeState,
	sameRegion,
	isCollegeTid,
	schoolTid,
	SCOUT_FULL,
	scoutProgress,
	shownFuzz,
} from "../../../common/college.ts";
import { PHASE } from "../../../common/constants.ts";
import {
	RECRUIT_WANTS,
	type Recruit,
	type PlayerRecruitment,
	type RecruitCoached,
	type RecruitMove,
	type RecruitPriority,
	type RecruitSuitor,
	type RecruitWant,
	type School,
	type SchoolRecruiting,
} from "../../../common/collegeTypes.ts";
import type { Player, PlayerWithoutKey } from "../../../common/types.ts";
import { realGauss } from "../../../common/random.ts";
import { last } from "../../../common/utils.ts";
import { idb } from "../../db/index.ts";
import { g, helpers } from "../../util/index.ts";
import { league, player } from "../index.ts";
import { cpuNilShare, starsForRank } from "../college/util.ts";
import {
	nilPaidAt,
	nilPayShare,
	recruitNilValue,
} from "../../../common/collegeNil.ts";
import { nilScale } from "./nilMoney.ts";
import { gamma } from "../college/profile.ts";
import {
	calibrateClass,
	classAmongReal,
	classPros,
	classSizeFor,
	genFreshman,
	markClassesFitFrom,
	pickWeighted,
	PROS_PER_CLASS,
	realFilledDraftYears,
	ROSTER_SIZE,
} from "./setup.ts";
import { historyClosedClass } from "../../util/collegeHistoryMode.ts";
import { isCommitted, projectedDraftYears } from "./draftClass.ts";
import {
	cpuTakes,
	RELEASES_PER_PORTAL,
	softmaxOdds,
	type CpuBoardView,
	type CpuTake,
} from "./cpuRecruiting.ts";
import { REGULAR_SEASON_LAST_DAY } from "./schedule.ts";
import { collegeLevelPlayers } from "./players.ts";
import { giveHomeStates } from "./homeStates.ts";
import { addClassRelatives } from "./relatives.ts";
import {
	backToProspects,
	realRecruitsFor,
	realSigneeDraftYear,
} from "./realRecruits.ts";

// RECRUITING (Alex, 2026-12-04: fun, not micro-managing, with control)
//
// Every season the next high school class arrives when the college season
// starts: players like any others (tid PLAYER.COLLEGE, no school yet), each
// carrying a Recruit. A few schools are after each of them, around the level
// of school he'd end up at if the best players simply went to the biggest
// programs most of the time (what college did before recruiting), so the
// computer's recruiting keeps big programs big over long sims.
//
// His interest in a school is how well it fits what he wants (prestige,
// winning, close to home, playing time, NIL), plus the work the school puts
// in (with diminishing returns), an official visit and its NIL offer
// (no promises: Alex 12-07). A computer school works its board as a coach
// does his list: as much each week, most of it on its best targets
// (workBoards). Once he's ready he commits to the school well ahead with an
// offer and a spot for him; a school can still flip him by getting far ahead
// before signing day, at the end of the college season, when the rest sign
// where there's room.
//
// A coached school keeps a short target list instead (about 12), each kid
// High, Medium or Low: its weekly effort is split by those, and the list
// also scouts them (his ratings sharpen week by week, High fastest: Alex's
// pick, 2026-12-04). The coach decides the scholarship offers (NIL) and
// the official visits; a weekly digest says who moved.
//
// Interest is worked out from what's stored rather than stored itself, so a
// week only rewrites the recruits something happened to (a shared league
// sends every record that changes to every device).

export const DAYS_PER_WEEK = 7;
export const LAST_WEEK = Math.floor(REGULAR_SEASON_LAST_DAY / DAYS_PER_WEEK);
export const MAX_TARGETS = 12;
export const VISITS_PER_CLASS = 5;
// The roster limit (real D1: 15). Rosters are built to ROSTER_SIZE.
export const ROSTER_MAX = 15;
export const EFFORT_PER_WEEK = 40;
export const MAX_EFFORT_PER_TARGET = 10;
const PRIORITY_SHARE: Record<RecruitPriority, number> = { 1: 1, 2: 2, 3: 3 };
const COMMIT_MARGIN = 8;
const FLIP_MARGIN = 12;
const FLIP_CHANCE = 0.35;
const COMMITTED_BONUS = 5;
const DIGEST_WEEKS = 25;

// How well a school has scouted him, and the error left in the ratings it
// sees (common/college.ts, where player.format reads it).
export { SCOUT_FULL, scoutProgress, shownFuzz };

// Work put in, with diminishing returns: up to 40 interest. A school puts in
// EFFORT_PER_WEEK a week over the players it's after.
export const effortInterest = (effort: number) =>
	40 * (1 - Math.exp(-effort / 40));

// College Difficulty (Alex 12-07, its own setting): how much a coach's work
// (effort, NIL offer, visit) counts with a recruit, the way BBGM's
// difficulty scales a user team's good mood: 1/(1+d) when harder, (1-d)
// when easier. Normal (0) is 1.
export const collegeWork = () => {
	const d = g.get("collegeDifficulty") ?? 0;
	return d >= 0 ? 1 / (1 + d) : 1 - d;
};

// --- What schools look like to recruits ----------------------------------

export type SchoolCtx = {
	sid: number;
	prestige: number;
	state: string;
	facilities: number;
	// Last season's winning percentage.
	winPct: number;
	// ovr of each player who'll still be there next season, best first, and
	// who they are.
	returningOvrs: number[];
	returningPids?: number[];
	// Scholarships open for this class (a projection: some underclassmen
	// will leave for the draft).
	open: number;
	// Someone coaches it, and isn't leaving recruiting to the computer.
	coached: boolean;
	// The school its new coach left this offseason, whose players know him
	// (coachMove.ts).
	coachFrom?: number;
	abbrev: string;
	name: string;
	region: string;
};

export const fitFor = (
	wants: Record<RecruitWant, number>,
	recruitState: string | undefined,
	ovr: number,
	school: SchoolCtx,
) => {
	const ahead = school.returningOvrs.filter((x) => x >= ovr).length;
	const home =
		recruitState === undefined
			? 0
			: recruitState === school.state
				? 30
				: sameRegion(recruitState, school.state)
					? 12
					: 0;
	return (
		40 +
		wants.prestige * (school.prestige - 50) * 0.8 +
		wants.winning * (school.winPct - 0.5) * 80 +
		wants.home * home +
		wants.playingTime * Math.max(0, 25 - 6 * ahead)
	);
};

// A coached school's standing with him: its own work, not the computer's.
const coachedEntry = (rec: Recruit, sid: number, school?: SchoolCtx) =>
	school?.coached ? (rec.coached?.[sid] ?? { effort: 0, scout: 0 }) : undefined;

// A coached school's NIL offer, as the share of his ask a computer school
// pays counts (cpuNilShare): an offer of what a program its size pays him
// (nilPaidAt) counts as much as a computer school its size's, more or less
// in proportion, up to 1.25.
export const offerShare = (offer: number, ask: number, prestige: number) =>
	Math.min(
		1.25,
		(cpuNilShare(prestige) * offer) / Math.max(1, ask * nilPayShare(prestige)),
	);

// His ask of a program of this prestige (what one its size pays him): the
// figure a coach sees and offers against.
export const askAt = (rec: Pick<Recruit, "ask">, prestige: number) =>
	Math.max(5, nilPaidAt(rec.ask, prestige));

export const interestIn = (
	rec: Recruit,
	suitor: RecruitSuitor,
	week: number,
	school: SchoolCtx | undefined,
) => {
	const prestige = school?.prestige ?? 50;
	const c = coachedEntry(rec, suitor.sid, school);
	let x = suitor.fit + (suitor.knows ?? 0);
	if (c) {
		const work = collegeWork();
		x += work * effortInterest(c.effort);
		if (c.offer !== undefined) {
			x += work * rec.wants.nil * 40 * offerShare(c.offer, rec.ask, prestige);
		}
		if (c.visitWeek !== undefined && c.visitWeek <= week) {
			x += work * (6 + (8 * (school?.facilities ?? 50)) / 100);
		}
	} else {
		x += effortInterest(suitor.rate * week);
		x += rec.wants.nil * 40 * cpuNilShare(prestige);
		if (suitor.visit) {
			x += 6 + (8 * (school?.facilities ?? 50)) / 100;
		}
	}
	if (rec.committed === suitor.sid) {
		x += COMMITTED_BONUS;
	}
	return x;
};

// What his interest in a school is made of, for the page's mood (the same
// sum as interestIn, minus its flat 40): each part in interest points.
export type InterestPart =
	| "prestige"
	| "winning"
	| "home"
	| "playingTime"
	| "feel"
	| "effort"
	| "nil"
	| "visit"
	| "knows"
	| "committed";

export const interestParts = (
	rec: Recruit,
	suitor: RecruitSuitor | undefined,
	week: number,
	school: SchoolCtx,
	ovr: number,
	recruitState: string | undefined,
) => {
	const parts: { key: InterestPart; amount: number }[] = [];
	const ahead = school.returningOvrs.filter((x) => x >= ovr).length;
	const home =
		recruitState === undefined
			? 0
			: recruitState === school.state
				? 30
				: sameRegion(recruitState, school.state)
					? 12
					: 0;
	const fitNow = {
		prestige: rec.wants.prestige * (school.prestige - 50) * 0.8,
		winning: rec.wants.winning * (school.winPct - 0.5) * 80,
		home: rec.wants.home * home,
		playingTime: rec.wants.playingTime * Math.max(0, 25 - 6 * ahead),
	};
	for (const key of helpers.keys(fitNow)) {
		parts.push({ key, amount: fitNow[key] });
	}
	// His fit was set when the school got in on him: what's changed since,
	// plus his own feel for the place.
	if (suitor) {
		parts.push({
			key: "feel",
			amount:
				suitor.fit -
				40 -
				fitNow.prestige -
				fitNow.winning -
				fitNow.home -
				fitNow.playingTime,
		});
	}
	const c = suitor ? coachedEntry(rec, suitor.sid, school) : undefined;
	if (c || (!suitor && school.coached)) {
		const entry = c ?? { effort: 0, scout: 0 };
		const work = collegeWork();
		parts.push({ key: "effort", amount: work * effortInterest(entry.effort) });
		if (entry.offer !== undefined) {
			parts.push({
				key: "nil",
				amount:
					work *
					rec.wants.nil *
					40 *
					offerShare(entry.offer, rec.ask, school.prestige),
			});
		}
		if (entry.visitWeek !== undefined && entry.visitWeek <= week) {
			parts.push({
				key: "visit",
				amount: work * (6 + (8 * school.facilities) / 100),
			});
		}
	} else if (suitor) {
		parts.push(
			{
				key: "effort",
				amount: effortInterest(suitor.rate * week),
			},
			{
				key: "nil",
				amount: rec.wants.nil * 40 * cpuNilShare(school.prestige),
			},
		);
		if (suitor.visit) {
			parts.push({ key: "visit", amount: 6 + (8 * school.facilities) / 100 });
		}
	}
	if (suitor?.knows) {
		parts.push({ key: "knows", amount: suitor.knows });
	}
	if (suitor && rec.committed === suitor.sid) {
		parts.push({ key: "committed", amount: COMMITTED_BONUS });
	}
	return parts;
};

// Would he sign there: a computer school always has an offer out to him, a
// coached one only once its coach makes one.
const hasOffer = (rec: Recruit, sid: number, school: SchoolCtx | undefined) => {
	const c = coachedEntry(rec, sid, school);
	return !c || c.offer !== undefined;
};

// --- Where he'll end up ----------------------------------------------------

// Commitments on a board, by school (the step's commits in boardWeek).
export const commitCounts = (players: Player[]) => {
	const commits = new Map<number, number>();
	for (const p of players) {
		const sid = p.recruit?.committed;
		if (sid !== undefined) {
			commits.set(sid, (commits.get(sid) ?? 0) + 1);
		}
	}
	return commits;
};

// Schools that can still take him: a scholarship left after the commits it
// has (his own commitment not counted), as boardWeek lets a kid commit; a
// computer school, if `cpuTake` is given, only if it wants him now
// (cpuRecruiting.ts, cpuTakerOf).
export const takersOf = (
	rec: Recruit,
	suitors: RecruitSuitor[],
	ctxs: Map<number, SchoolCtx>,
	commits: Map<number, number>,
	cpuTake?: (rec: Recruit, sid: number) => boolean | undefined,
) => {
	const taken = (sid: number) =>
		(commits.get(sid) ?? 0) - (rec.committed === sid ? 1 : 0);
	return new Set(
		suitors
			.filter((x) => {
				const ctx = ctxs.get(x.sid);
				if (rec.committed !== x.sid && !ctx?.coached) {
					const cpu = cpuTake?.(rec, x.sid);
					if (cpu !== undefined) {
						return cpu;
					}
				}
				return taken(x.sid) < (ctx?.open ?? 0);
			})
			.map((x) => x.sid),
	);
};

// Whether each computer school would take a player on a board now, as
// boardWeek decides it (cpuRecruiting.ts), for takersOf. (undefined: not
// one of the board's players as they stand.)
export const cpuTakerOf = <P extends { value: number; recruit?: Recruit }>(
	recruits: P[],
	ctxs: Map<number, SchoolCtx>,
	week: number,
	lastWeek: number,
) => {
	const cpu = cpuBoard(recruits, ctxs, week);
	const byRec = new Map(recruits.map((p) => [p.recruit!, p]));
	return (rec: Recruit, sid: number) => {
		const p = byRec.get(rec);
		return p ? cpuTakes(cpu.view, p, sid, week >= lastWeek).ok : undefined;
	};
};

// His odds of picking among schools, from how far ahead of the rest each
// one's interest is (a school 8 ahead, the lead he commits on, is about 7
// in 8).
const ODDS_SPREAD = 4;
const softOdds = (rows: { sid: number; interest: number }[]) => {
	const odds = new Map<number, number>();
	const top = Math.max(...rows.map((x) => x.interest));
	const w = rows.map((x) => Math.exp((x.interest - top) / ODDS_SPREAD));
	const sum = w.reduce((a, b) => a + b, 0);
	rows.forEach((x, i) => odds.set(x.sid, sum > 0 ? w[i]! / sum : 0));
	return odds;
};

// His chance of ending up at each school after him, by the rules boardWeek
// holds him to. Not committed yet: he picks among the schools with a
// scholarship left for him, by how far ahead each is (one with none can't
// land him). Committed: he stays unless a school with an offer and a
// scholarship left gets FLIP_MARGIN ahead, which flips him FLIP_CHANCE a
// week till the board's last week, so his school's odds are his chance
// nobody gets there (2026-12-08: a 5-star committed to Villanova showed 1%,
// UCLA 53% and Arizona 45%, both out of scholarships). Interest as things
// stand unless interestAt says otherwise (Shot: a coach's work to come).
export const landingOdds = ({
	rec,
	suitors = rec.suitors,
	week,
	lastWeek,
	stepWeeks = 1,
	ctxs,
	commits,
	interestAt = (r, x, w) => interestIn(r, x, w, ctxs.get(x.sid)),
	cpuTake,
}: {
	rec: Recruit;
	suitors?: RecruitSuitor[];
	// The board's week now (last one played), its last, and the weeks a
	// step of it plays (portal rounds are several).
	week: number;
	lastWeek: number;
	stepWeeks?: number;
	ctxs: Map<number, SchoolCtx>;
	commits: Map<number, number>;
	interestAt?: (rec: Recruit, suitor: RecruitSuitor, week: number) => number;
	// Computer schools' choices (cpuTakerOf).
	cpuTake?: (rec: Recruit, sid: number) => boolean | undefined;
}): Map<number, number> => {
	const odds = new Map<number, number>(suitors.map((x) => [x.sid, 0]));
	if (suitors.length === 0) {
		return odds;
	}
	const can = takersOf(rec, suitors, ctxs, commits, cpuTake);
	if (
		rec.committed === undefined ||
		!suitors.some((x) => x.sid === rec.committed)
	) {
		// (Nobody has one: whoever has room once the class has signed,
		// signLeftovers, the schools he likes best first.)
		const rows = suitors
			.filter((x) => can.size === 0 || can.has(x.sid))
			.map((x) => ({ sid: x.sid, interest: interestAt(rec, x, week) }));
		for (const [sid, pct] of softOdds(rows)) {
			odds.set(sid, pct);
		}
		return odds;
	}

	// Committed: a step at a time, where he could be committed by then.
	const flip = 1 - (1 - FLIP_CHANCE) ** stepWeeks;
	let at = new Map([[rec.committed, 1]]);
	for (let w = week + stepWeeks; w <= lastWeek; w += stepWeeks) {
		const next = new Map<number, number>();
		const add = (sid: number, x: number) =>
			next.set(sid, (next.get(sid) ?? 0) + x);
		for (const [now, chance] of at) {
			const r = now === rec.committed ? rec : { ...rec, committed: now };
			const mine = interestAt(
				r,
				suitors.find((x) => x.sid === now)!,
				w,
			);
			let best: { sid: number; interest: number } | undefined;
			for (const x of suitors) {
				if (
					x.sid !== now &&
					can.has(x.sid) &&
					hasOffer(r, x.sid, ctxs.get(x.sid))
				) {
					const interest = interestAt(r, x, w);
					if (!best || interest > best.interest) {
						best = { sid: x.sid, interest };
					}
				}
			}
			if (best && best.interest >= mine + FLIP_MARGIN) {
				add(best.sid, chance * flip);
				add(now, chance * (1 - flip));
			} else {
				add(now, chance);
			}
		}
		at = next;
	}
	for (const [sid, chance] of at) {
		odds.set(sid, chance);
	}
	return odds;
};

// Offseason (the transfer portal, portal.ts): rosters as they stand for
// next season, the players leaving already gone (and `leaving`, the ones
// about to enter the portal).
export const loadSchoolCtxs = async (
	offseason = false,
	leaving: ReadonlySet<number> = new Set(),
) => {
	const season = g.get("season");
	const schools = await idb.cache.schools.getAll();
	const coachedSids = new Set(g.get("collegeUserSids") ?? []);

	const returning = new Map<number, { pid: number; ovr: number }[]>();
	const add = (sid: number, p: Player) => {
		const list = returning.get(sid) ?? [];
		list.push({ pid: p.pid, ovr: last(p.ratings).ovr });
		returning.set(sid, list);
	};
	// Transfers committed to each school: on its roster for next season, but
	// their scholarships are the portal's (boardWeek counts its commits).
	const transferCommits = new Map<number, number>();
	if (offseason) {
		for (const p of await collegeLevelPlayers()) {
			if (p.recruit?.transfer && p.recruit.committed !== undefined) {
				add(p.recruit.committed, p);
				transferCommits.set(
					p.recruit.committed,
					(transferCommits.get(p.recruit.committed) ?? 0) + 1,
				);
			} else if (onRosterNextSeason(p) && !leaving.has(p.pid)) {
				add(p.school!.sid, p);
			}
		}
	} else {
		// Who'll be back next season: not out of eligibility, and not one of
		// the players expected to leave for the draft.
		const collegePlayers = (await collegeLevelPlayers()).filter(
			(p) => p.school && !p.recruit && p.school.year0 <= season,
		);
		const projected = projectedDraftYears(
			collegePlayers,
			season,
			PROS_PER_CLASS(),
		);
		for (const p of collegePlayers) {
			const year = season - p.school!.year0 + 1;
			if (year >= COLLEGE_SEASONS || projected.get(p)?.draftYear === season) {
				continue;
			}
			add(p.school!.sid, p);
		}
	}
	// Already committed for next season (made-up draft classes moved to
	// college when it was turned on; in the offseason, onRosterNextSeason
	// has them with the signees).
	if (!offseason) {
		for (const p of await collegeLevelPlayers()) {
			if (isCommitted(p) && p.school!.year0 === season + 1) {
				add(p.school!.sid, p);
			}
		}
	}

	const ctxs = new Map<number, SchoolCtx>();
	for (const s of schools) {
		// Last season's record: in the offseason, the one just played.
		let prev = await schoolSeasonNow(s.sid, season - 1);
		if (offseason) {
			const now = await schoolSeasonNow(s.sid, season);
			if (now && now.won + now.lost > 0) {
				prev = now;
			}
		}
		const gp = prev ? prev.won + prev.lost : 0;
		const back = (returning.get(s.sid) ?? []).sort((a, b) => b.ovr - a.ovr);
		ctxs.set(s.sid, {
			sid: s.sid,
			prestige: s.prestige,
			state: s.state,
			// A coach's facilities spending, over or under a program its size
			// (budget.ts).
			facilities:
				s.facilities +
				(coachedSids.has(s.sid) && g.get("budget")
					? schoolFacilitiesEffect(
							await schoolLevelLastThree(s, "facilities"),
							autoSchoolLevel(s.facilities),
						)
					: 0),
			winPct: gp > 0 ? prev!.won / gp : 0.3 + (0.4 * s.prestige) / 100,
			returningOvrs: back.map((row) => row.ovr),
			returningPids: back.map((row) => row.pid),
			// (Before 2026-12-08 a transfer committed in an earlier portal
			// round was counted here and again as a commit, so schools took
			// about half the transfers they had room for.)
			open: Math.max(
				0,
				ROSTER_SIZE - back.length + (transferCommits.get(s.sid) ?? 0),
			),
			coached: coachedSids.has(s.sid) && !s.recruiting?.auto,
			coachFrom: s.coachFrom?.season === season ? s.coachFrom.sid : undefined,
			abbrev: s.abbrev,
			name: s.name,
			region: s.region,
		});
	}
	return { schools, ctxs };
};

// On a school's roster for next season, in the offseason: everyone at a
// school who isn't in the portal (seniors and draft leavers are gone by
// then), and the high school signees and commits for next season (not a
// commit who starts the season after).
export const onRosterNextSeason = (p: Player, season = g.get("season")) =>
	isCollegeTid(p.tid) &&
	!!p.school &&
	p.school.exit === undefined &&
	!p.recruit &&
	p.school.year0 <= season + 1;

// --- A new class -----------------------------------------------------------

const genWants = (stars: number) => {
	const alpha: Record<RecruitWant, number> = {
		prestige: 0.6 + 0.12 * stars,
		winning: 0.9,
		home: 0.9,
		playingTime: 1.3 - 0.15 * stars,
		nil: 0.6 + 0.1 * stars,
	};
	const raw = RECRUIT_WANTS.map((key) => gamma(alpha[key]));
	const total = raw.reduce((a, b) => a + b, 0);
	const wants = {} as Record<RecruitWant, number>;
	for (const [i, key] of RECRUIT_WANTS.entries()) {
		wants[key] = Math.round((raw[i]! / total) * 1000) / 1000;
	}
	return wants;
};

const READY_MEAN = [0, 5, 6, 8, 10, 12];

// The schools after a recruit: the one he'd most likely have gone to, and
// a few more around its level (more of them for the best players), nearby
// ones more often.
const pickSuitors = (
	baseline: SchoolCtx | undefined,
	stars: number,
	state: string | undefined,
	open: SchoolCtx[],
	lowPrestige: number,
) => {
	const level = baseline?.prestige ?? lowPrestige;
	const n = stars >= 5 ? 5 : stars === 4 ? 4 : 3;
	const picked: SchoolCtx[] = baseline ? [baseline] : [];
	let pool = open.filter((s) => s !== baseline);
	for (let i = 0; i < n && pool.length > 0; i++) {
		const s = pickWeighted(
			pool,
			(s2) =>
				Math.exp(-Math.abs(s2.prestige - level) / 6) *
				(state !== undefined && s2.state === state ? 3 : 1),
		);
		picked.push(s);
		pool = pool.filter((s2) => s2 !== s);
	}
	return picked;
};

// What it's worth to a player that a school's new coach had him, or recruited
// him, at his last one: about what an official visit is.
export const KNOWS_COACH = 10;

// A transfer the school's new coach had at the school they both left.
export const playedForCoach = (
	school: Pick<SchoolCtx, "coachFrom">,
	fromSid: number | undefined,
) => fromSid !== undefined && fromSid === school.coachFrom;

export const newSuitor = (
	sid: number,
	wants: Record<RecruitWant, number>,
	state: string | undefined,
	ovr: number,
	school: SchoolCtx,
): RecruitSuitor => ({
	sid,
	fit:
		Math.round((fitFor(wants, state, ovr, school) + realGauss(0, 6)) * 10) / 10,
	// (Set by workBoards, once every school's board is known.)
	rate: MIDDLING_RATE,
});

// The work a week a computer school puts into a player it takes up on his own
// (one released into an open portal): a Medium of its usual board's.
export const MIDDLING_RATE = 2.5;

// How a computer school splits its week over the players it's after, best
// first: the same EFFORT_PER_WEEK and priorities a coach has. High on as many
// as it has scholarships for, Medium on the next as many, Low on the rest.
// (Before 2026-12-23 it put about 1 a week into everyone, less than half a
// coach's work in all and none of it on its top targets, so a small
// program's coach could land the best players in the country.)
export const splitWeek = (numPlayers: number, open: number) => {
	const priorities = Array.from(
		{ length: numPlayers },
		(_, i): RecruitPriority => (i < open ? 3 : i < 2 * open ? 2 : 1),
	);
	const shares = priorities.reduce((a, x) => a + PRIORITY_SHARE[x], 0);
	return priorities.map((x) =>
		Math.min(
			MAX_EFFORT_PER_TARGET,
			(EFFORT_PER_WEEK * PRIORITY_SHARE[x]) / Math.max(1, shares),
		),
	);
};

// Every school's board, once the schools after each player are picked: what
// each puts into him a week. (Some staffs work harder than others.)
export const workBoards = (
	players: { value: number; recruit?: Recruit }[],
	ctxs: Map<number, SchoolCtx>,
) => {
	const boards = new Map<number, RecruitSuitor[]>();
	for (const p of [...players].sort((a, b) => b.value - a.value)) {
		for (const x of p.recruit!.suitors) {
			const board = boards.get(x.sid) ?? [];
			board.push(x);
			boards.set(x.sid, board);
		}
	}
	for (const [sid, board] of boards) {
		const week = splitWeek(board.length, ctxs.get(sid)?.open ?? 0);
		for (const [i, x] of board.entries()) {
			x.rate =
				Math.round(100 * week[i]! * Math.max(0.4, realGauss(1, 0.3))) / 100;
		}
	}
};

// This season's recruits (next season's freshmen).
export const getRecruits = async (season = g.get("season")) =>
	(await collegeLevelPlayers()).filter(
		(p) => p.recruit?.season === season && !p.recruit.transfer,
	);

// The high school class, when the college season starts (startCollegeSeason).
export const startRecruitingClass = async () => {
	const season = g.get("season");
	if ((await getRecruits(season)).length > 0) {
		return;
	}
	const { schools, ctxs } = await loadSchoolCtxs();
	if (schools.length === 0) {
		return;
	}
	const year0 = season + 1;

	// Already on their way to a school for next season: part of the class
	// all the same, ranked with it for their stars below.
	const arrivals = (await collegeLevelPlayers()).filter(
		(p) => isCommitted(p) && p.school!.year0 === year0,
	);

	// High schoolers from the draft classes (realRecruits.ts: real ones, and
	// those still in high school when college arrived), in place of newly
	// made-up ones; nearly all of them pros.
	// (The draft years real classes fill, before they join.)
	const realYears = await realFilledDraftYears();
	const real = await realRecruitsFor(year0);
	// (None made up for a class College History doesn't make: history.ts.)
	const classSize = historyClosedClass(year0)
		? real.length
		: classSizeFor(schools.length);
	const players: PlayerWithoutKey[] = [];
	for (let i = 0; i < classSize - real.length; i++) {
		players.push(await genFreshman(year0, 0));
	}
	// As good as freshman classes have always been, next to the real draft
	// classes (setup.ts calibrateClass).
	await calibrateClass(
		players,
		classPros(year0),
		false,
		classAmongReal(year0, realYears, [...arrivals, ...real]),
	);
	await markClassesFitFrom(year0);
	// Sons and brothers of players before them, as BBGM gives each draft
	// class (draft/genPlayers.ts): before the home states, since a son is
	// from his father's. (Rolled for the class's pros to come: none in a
	// class whose drafts were all made without college, College History's.)
	await addClassRelatives(players, classPros(year0));
	giveHomeStates(players);
	players.push(...real);
	const freshmanOvr = new Map(players.map((p) => [p, last(p.ratings).ovr]));
	const recruits = new Set<PlayerWithoutKey>(players);
	const order = [...players, ...arrivals]
		.map((p) => ({ p, publicValue: p.value + realGauss(0, 3) }))
		.sort((a, b) => b.publicValue - a.publicValue)
		.map((row) => row.p);
	// Those already on their way: their stars by their place in it.
	for (const [i, p] of order.entries()) {
		if (!recruits.has(p) && p.school) {
			p.school.stars = starsForRank(i + 1, order.length);
			await idb.cache.players.put(p as Player);
		}
	}
	const rankOf = new Map(order.map((p, i) => [p, i + 1]));
	const ranked = order.filter((p) => recruits.has(p));

	// Where each would have gone before recruiting: the best players to the
	// biggest programs, more often than not (setup.ts placeClass).
	const ctxList = [...ctxs.values()];
	const openLeft = new Map(ctxList.map((s) => [s.sid, s.open]));
	const withOpen = ctxList.filter((s) => s.open > 0);
	const prestiges = ctxList.map((s) => s.prestige).sort((a, b) => a - b);
	const lowPrestige = prestiges[Math.floor(prestiges.length * 0.15)] ?? 20;
	const scale = nilScale();

	for (const p of ranked) {
		const rank = rankOf.get(p)!;
		const stars = starsForRank(rank, order.length);
		const state = homeState(p.born.loc);
		const ovr = freshmanOvr.get(p)!;
		const openNow = ctxList.filter((s) => openLeft.get(s.sid)! > 0);
		const baseline =
			openNow.length > 0
				? pickWeighted(openNow, (s) => Math.exp(s.prestige / 15))
				: undefined;
		if (baseline) {
			openLeft.set(baseline.sid, openLeft.get(baseline.sid)! - 1);
		}
		const wants = genWants(stars);
		const suitors = pickSuitors(
			baseline,
			stars,
			state,
			withOpen,
			lowPrestige,
		).map((s) => newSuitor(s.sid, wants, state, ovr, s));
		const rec: Recruit = {
			season,
			rank,
			stars,
			wants,
			ask: Math.max(1, Math.round(recruitNilValue(rank, order.length) * scale)),
			fuzz: Math.round(helpers.bound(realGauss(0, 4), -10, 10) * 10) / 10,
			ready: Math.round(
				helpers.bound(realGauss(READY_MEAN[stars]!, 5), -3, LAST_WEEK),
			),
			suitors,
		};
		p.recruit = rec;
		// His ratings are the freshman's he'll be (he doesn't develop again
		// before his first college season: collegePreseason), so a recruited
		// class is as good as one made up at the preseason. Their row stays
		// dated that season (genFreshman, realRecruitsFor), as BBGM dates a
		// draft prospect's by his draft: before 2026-12-08 it was relabeled
		// this season, so a high schooler showed a year's growth early (a real
		// one's ovr jumped ~4 when college was turned on) and anything that
		// moves ratings by their row's season (an unsigned real recruit sent
		// back to his draft class) gave him a season too many.
	}

	// The coached schools' lists start with the kids they're already in on,
	// best first, which their coaches can change.
	const startingLists = new Map<number, PlayerWithoutKey[]>();
	for (const s of schools) {
		const ctx = ctxs.get(s.sid)!;
		if (!ctx.coached) {
			continue;
		}
		const targets = ranked
			.filter((p) => p.recruit!.suitors.some((x) => x.sid === s.sid))
			.slice(0, Math.min(MAX_TARGETS, ctx.open * 2 + 2));
		for (const p of targets) {
			p.recruit!.coached = {
				...p.recruit!.coached,
				[s.sid]: { effort: 0, scout: 0 },
			};
		}
		startingLists.set(s.sid, targets);
	}

	// Some made up their minds before their senior season, where they'd be
	// taken (cpuRecruiting.ts: not by a coached school, which hasn't offered
	// anyone yet).
	for (const p of ranked) {
		await player.updateValues(p as Player);
	}
	workBoards(ranked, ctxs);
	const cpu = cpuBoard(ranked, ctxs, 0);
	for (const p of [...ranked].sort((a, b) => b.value - a.value)) {
		const rec = p.recruit!;
		if (rec.ready > 0) {
			continue;
		}
		const best = rec.suitors
			.filter((x) => {
				const ctx = ctxs.get(x.sid);
				return (
					!ctx?.coached &&
					cpu.commitCount(x.sid) < cpu.openOf(x.sid) &&
					cpuTakes(cpu.view, p, x.sid, false).ok
				);
			})
			.sort(
				(a, b) =>
					interestIn(rec, b, 0, ctxs.get(b.sid)) -
					interestIn(rec, a, 0, ctxs.get(a.sid)),
			)[0];
		if (best) {
			cpu.commitTo(p, best.sid, undefined);
			logRecruitMove(rec, { week: 0, type: "commit", sid: best.sid });
		}
	}

	for (const p of ranked) {
		if ((p as Player).pid !== undefined) {
			await idb.cache.players.put(p as Player);
		} else {
			await idb.cache.players.add(p);
			settleFace(p);
		}
	}
	for (const s of schools) {
		const list = startingLists.get(s.sid);
		if (list) {
			s.recruiting = {
				season,
				targets: list.map((p) => ({ pid: (p as Player).pid, priority: 2 })),
				auto: s.recruiting?.auto,
				digest: [],
			};
			await idb.cache.schools.put(s);
		}
	}
	await league.setGameAttributes({ collegeRecruitWeek: 0 });
};

// --- The weeks ---------------------------------------------------------------

const label = (p: Player) =>
	`${p.firstName} ${p.lastName} (${p.recruit?.stars ?? 0}★ ${last(p.ratings).pos})`;

// A school's place among those after him, as his odds order them (the
// recruiting board): the schools that can still take him first, then by
// interest.
const rankAt = (
	rec: Recruit,
	sid: number,
	week: number,
	ctxs: Map<number, SchoolCtx>,
	commits: Map<number, number>,
) => {
	const mine = rec.suitors.find((x) => x.sid === sid);
	if (!mine) {
		return undefined;
	}
	const can = takersOf(rec, rec.suitors, ctxs, commits);
	const key = (x: RecruitSuitor) =>
		(can.size === 0 || can.has(x.sid) ? 1000 : 0) +
		interestIn(rec, x, week, ctxs.get(x.sid));
	const own = key(mine);
	return 1 + rec.suitors.filter((x) => x.sid !== sid && key(x) > own).length;
};

const ordinal = (n: number) =>
	`${n}${n === 1 ? "st" : n === 2 ? "nd" : n === 3 ? "rd" : "th"}`;

export const addDigest = (
	rs: SchoolRecruiting | undefined,
	week: number,
	lines: string[],
) => {
	if (!rs || lines.length === 0) {
		return;
	}
	rs.digest = [
		{ week, lines },
		...rs.digest.filter((d) => d.week !== week),
	].slice(0, DIGEST_WEEKS);
};

// A board of players being recruited: the high school class (a week at a
// time) or the transfer portal (a round, several weeks, at a time: portal.ts).
export type Board = {
	players: Player[];
	// A coached school's list for this board.
	listOf: (s: School) => SchoolRecruiting | undefined;
	season: number;
	week: number;
	lastWeek: number;
	// Weeks of work this step stands for.
	weeks: number;
	// Computer schools bring the best in for official visits.
	cpuVisits: boolean;
	// The transfer portal: computer schools' players for next season they
	// could release to make room (cpuRecruiting.ts), and putting one in the
	// portal.
	rosters?: Map<number, Player[]>;
	release?: (p: Player) => Promise<void>;
};

const recruitingWeek = async (week: number) => {
	const season = g.get("season");
	const recruits = await getRecruits(season);
	if (recruits.length === 0) {
		return;
	}
	await boardWeek({
		players: recruits,
		listOf: (s) => s.recruiting,
		season,
		week,
		lastWeek: LAST_WEEK,
		weeks: 1,
		cpuVisits: true,
	});
};

// The computer schools' side of a board (cpuRecruiting.ts): each school's
// commits, and each undecided player's odds of picking each school after
// him that has offered and has a spot, as the week starts.
// (The portal: `rosters`, each computer school's players for next season
// it could release, and it releases them.)
export const cpuBoard = <P extends { value: number; recruit?: Recruit }>(
	recruits: P[],
	ctxs: Map<number, SchoolCtx>,
	week: number,
	rosters?: Map<number, P[]>,
) => {
	const commitsBy = new Map<number, P[]>();
	const after = new Map<number, P[]>();
	for (const p of recruits) {
		const sid = p.recruit!.committed;
		if (sid !== undefined) {
			commitsBy.set(sid, [...(commitsBy.get(sid) ?? []), p]);
		}
		for (const x of p.recruit!.suitors) {
			after.set(x.sid, [...(after.get(x.sid) ?? []), p]);
		}
	}
	const commitCount = (sid: number) => commitsBy.get(sid)?.length ?? 0;
	const openOf = (sid: number) => ctxs.get(sid)?.open ?? 0;
	const odds = new Map<P, Map<number, number>>();
	for (const p of recruits) {
		const rec = p.recruit!;
		if (rec.committed !== undefined) {
			continue;
		}
		// (Among the schools with an offer out and a spot left: one that's
		// full can't take him.)
		const offers = rec.suitors.filter(
			(x) =>
				hasOffer(rec, x.sid, ctxs.get(x.sid)) &&
				commitCount(x.sid) < openOf(x.sid),
		);
		if (offers.length > 0) {
			odds.set(
				p,
				softmaxOdds(
					offers.map((x) => ({
						sid: x.sid,
						interest: interestIn(rec, x, week, ctxs.get(x.sid)),
					})),
				),
			);
		}
	}
	const released = new Map<number, number>();
	for (const p of recruits) {
		const t = p.recruit!.transfer;
		if (t?.released) {
			released.set(t.fromSid, (released.get(t.fromSid) ?? 0) + 1);
		}
	}
	const view: CpuBoardView<P> = {
		worth: (p) => p.value,
		land: (p, sid) => odds.get(p)?.get(sid) ?? 0,
		openOf,
		commitsOf: (sid) => commitsBy.get(sid) ?? [],
		boardOf: (sid) =>
			(after.get(sid) ?? []).filter((q) => q.recruit!.committed === undefined),
		...(rosters
			? {
					rosterOf: (sid: number) => rosters.get(sid) ?? [],
					releasesLeft: (sid: number) =>
						RELEASES_PER_PORTAL - (released.get(sid) ?? 0),
				}
			: {}),
	};
	// He commits to sid (from wherever he was), and its commit `drop` is let
	// go to make room: back on the market. (A player it releases to make
	// room: off its roster, which the caller puts in the portal.)
	const commitTo = (p: P, sid: number, drop: P | undefined, release?: P) => {
		if (release) {
			rosters?.set(
				sid,
				(rosters.get(sid) ?? []).filter((q) => q !== release),
			);
			released.set(sid, (released.get(sid) ?? 0) + 1);
		}
		const from = p.recruit!.committed;
		if (from !== undefined) {
			commitsBy.set(
				from,
				(commitsBy.get(from) ?? []).filter((q) => q !== p),
			);
		}
		if (drop) {
			drop.recruit!.committed = undefined;
			commitsBy.set(
				sid,
				(commitsBy.get(sid) ?? []).filter((q) => q !== drop),
			);
		}
		p.recruit!.committed = sid;
		commitsBy.set(sid, [...(commitsBy.get(sid) ?? []), p]);
	};
	return { view, commitCount, openOf, commitTo };
};

export const boardWeek = async (board: Board) => {
	const { players: recruits, listOf, season, week, lastWeek, weeks } = board;
	const { schools, ctxs } = await loadSchoolCtxs(
		recruits.some((p) => p.recruit?.transfer),
	);
	const schoolBySid = new Map(schools.map((s) => [s.sid, s]));
	const byPid = new Map(recruits.map((p) => [p.pid, p]));
	const changed = new Set<Player>();
	const lines = new Map<number, string[]>();
	const say = (sid: number, line: string) => {
		const list = lines.get(sid) ?? [];
		list.push(line);
		lines.set(sid, list);
	};
	// News that can't wait for the digest: it pops up for its coach too.
	const tell = async (sid: number, line: string, p: Player) => {
		say(sid, line);
		await notifyRecruiting(p, sid, line);
	};

	const commits = commitCounts(recruits);
	const cpu = cpuBoard(recruits, ctxs, week, board.rosters);
	const { commitCount, openOf } = cpu;

	// Coached schools' standing with their targets before this week.
	const coachedSchools = schools.filter(
		(s) => ctxs.get(s.sid)!.coached && listOf(s)?.season === season,
	);
	const rankBefore = new Map<string, number | undefined>();
	for (const s of coachedSchools) {
		for (const t of listOf(s)!.targets) {
			const p = byPid.get(t.pid);
			if (p) {
				rankBefore.set(
					`${s.sid}-${t.pid}`,
					rankAt(p.recruit!, s.sid, week - weeks, ctxs, commits),
				);
			}
		}
	}

	// The coaches' work: effort split by priority, which also scouts.
	for (const s of coachedSchools) {
		const targets = listOf(s)!.targets.filter((t) => byPid.has(t.pid));
		// Its scouting level speeds it up or slows it down (budget.ts).
		const scoutRate = g.get("budget")
			? Math.max(
					0.25,
					1 +
						schoolScoutingEffect(
							await schoolLevelLastThree(s, "scouting"),
							autoSchoolLevel(s.facilities),
						),
				)
			: 1;
		const shares = targets.reduce((a, t) => a + PRIORITY_SHARE[t.priority], 0);
		for (const t of targets) {
			const p = byPid.get(t.pid)!;
			const rec = p.recruit!;
			const c: RecruitCoached = rec.coached?.[s.sid] ?? { effort: 0, scout: 0 };
			c.effort +=
				weeks *
				Math.min(
					MAX_EFFORT_PER_TARGET,
					(EFFORT_PER_WEEK * PRIORITY_SHARE[t.priority]) / Math.max(1, shares),
				);
			c.effort = Math.round(c.effort * 100) / 100;
			c.scout = Math.min(
				SCOUT_FULL,
				Math.round((c.scout + t.priority * weeks * scoutRate) * 100) / 100,
			);
			rec.coached = { ...rec.coached, [s.sid]: c };
			if (!rec.suitors.some((x) => x.sid === s.sid)) {
				// (Added before the class's suitors were set; shouldn't happen.)
				continue;
			}
			if (
				c.visitWeek !== undefined &&
				c.visitWeek <= week &&
				c.visitWeek > week - weeks
			) {
				say(s.sid, `${label(p)} took his official visit.`);
				logRecruitMove(rec, { week: c.visitWeek, type: "visit", sid: s.sid });
			}
			changed.add(p);
		}
	}

	const commitTo = async (p: Player, sid: number, take?: CpuTake<Player>) => {
		const drop = take?.ok ? take.drop : undefined;
		const release = take?.ok ? take.release : undefined;
		const from = p.recruit!.committed;
		cpu.commitTo(p, sid, drop, release);
		if (from !== undefined) {
			logRecruitMove(p.recruit!, { week, type: "decommit", sid: from });
		}
		logRecruitMove(p.recruit!, { week, type: "commit", sid });
		if (drop) {
			logRecruitMove(drop.recruit!, { week, type: "drop", sid });
		}
		changed.add(p);
		if (release) {
			await board.release?.(release);
		}
		if (drop) {
			changed.add(drop);
			for (const s of coachedSchools) {
				if (
					drop.recruit!.coached?.[s.sid] &&
					drop.recruit!.suitors.some((x) => x.sid === s.sid)
				) {
					await tell(s.sid, `${label(drop)} reopened his recruitment.`, drop);
				}
			}
		}
		await announceCommit(p, sid, from, coachedSchools, listOf, ctxs, tell);
	};

	// The best players first: a school's choice between two of them that
	// are ready the same week goes to the better one.
	const inOrder = [...recruits].sort((a, b) => b.value - a.value);
	for (const p of inOrder) {
		const rec = p.recruit!;
		const interest = (sid: number) => {
			const x = rec.suitors.find((y) => y.sid === sid)!;
			return interestIn(rec, x, week, ctxs.get(sid));
		};

		// Computer schools bring the best players in for visits as they get
		// close to deciding.
		if (board.cpuVisits && rec.stars >= 4 && week >= rec.ready - 2) {
			const cpu = rec.suitors
				.filter((x) => !ctxs.get(x.sid)?.coached)
				.sort((a, b) => interest(b.sid) - interest(a.sid))
				.slice(0, 2);
			for (const x of cpu) {
				if (!x.visit) {
					x.visit = true;
					logRecruitMove(rec, { week, type: "visit", sid: x.sid });
					changed.add(p);
				}
			}
		}

		if (rec.committed === undefined && week < rec.ready) {
			continue;
		}
		// The schools that would take him now: a coached one with an offer
		// out and a scholarship left, a computer one that wants him
		// (cpuRecruiting.ts), and whoever he's committed to.
		const takes = new Map<number, CpuTake<Player>>();
		const eligible = rec.suitors
			.filter((x) => {
				const ctx = ctxs.get(x.sid);
				if (!hasOffer(rec, x.sid, ctx)) {
					return false;
				}
				if (rec.committed === x.sid) {
					return true;
				}
				if (ctx?.coached) {
					return commitCount(x.sid) < openOf(x.sid);
				}
				const take = cpuTakes(cpu.view, p, x.sid, week >= lastWeek);
				if (take.ok) {
					takes.set(x.sid, take);
				}
				return take.ok;
			})
			.map((x) => ({ sid: x.sid, interest: interest(x.sid) }))
			.sort((a, b) => b.interest - a.interest);

		if (rec.committed === undefined) {
			if (eligible.length === 0) {
				continue;
			}
			// A coached school he likes best that hasn't offered, with a
			// scholarship left: he waits a while for its offer.
			const top = rec.suitors
				.map((x) => ({ sid: x.sid, interest: interest(x.sid) }))
				.sort((a, b) => b.interest - a.interest)[0]!;
			const topCtx = ctxs.get(top.sid);
			if (
				top.sid !== eligible[0]!.sid &&
				topCtx?.coached &&
				!hasOffer(rec, top.sid, topCtx) &&
				commitCount(top.sid) < openOf(top.sid)
			) {
				if (week - weeks < rec.ready) {
					await tell(
						top.sid,
						`${label(p)} is ready to commit and waiting on your offer.`,
						p,
					);
				}
				if (top.interest - eligible[0]!.interest > 3) {
					continue;
				}
			}
			const margin = Math.max(0, COMMIT_MARGIN - (week - rec.ready));
			const gap = eligible[0]!.interest - (eligible[1]?.interest ?? -Infinity);
			if (gap >= margin || week >= lastWeek) {
				const sid = eligible[0]!.sid;
				await commitTo(p, sid, takes.get(sid));
				if (ctxs.get(sid)?.coached && commitCount(sid) === openOf(sid)) {
					say(sid, "That fills all your open scholarships.");
				}
			}
		} else {
			// Flipped by a school that got well ahead.
			const now = rec.committed;
			const best = eligible.find((x) => x.sid !== now);
			if (
				best &&
				best.interest >= interest(now) + FLIP_MARGIN &&
				Math.random() < 1 - (1 - FLIP_CHANCE) ** weeks
			) {
				await commitTo(p, best.sid, takes.get(best.sid));
			}
		}
	}

	// Who moved, for the coached schools' targets.
	const commitsAfter = commitCounts(recruits);
	for (const s of coachedSchools) {
		for (const t of listOf(s)!.targets) {
			const p = byPid.get(t.pid);
			if (!p || p.recruit!.committed !== undefined) {
				continue;
			}
			const before = rankBefore.get(`${s.sid}-${t.pid}`);
			const after = rankAt(p.recruit!, s.sid, week, ctxs, commitsAfter);
			if (before === undefined || after === undefined || before === after) {
				continue;
			}
			if (after === 1) {
				say(s.sid, `You moved into 1st for ${label(p)}.`);
			} else if (before === 1) {
				say(s.sid, `You fell to ${ordinal(after)} for ${label(p)}.`);
			}
		}
	}

	for (const p of changed) {
		await idb.cache.players.put(p);
	}
	for (const [sid, list] of lines) {
		const s = schoolBySid.get(sid);
		if (s) {
			addDigest(listOf(s), week, list);
			await idb.cache.schools.put(s);
		}
	}
};

// He picked a school: the news for the coaches after him, and the ones he
// turned down move on (moveOn).
const announceCommit = async (
	p: Player,
	sid: number,
	from: number | undefined,
	coachedSchools: School[],
	listOf: (s: School) => SchoolRecruiting | undefined,
	ctxs: Map<number, SchoolCtx>,
	tell: (sid: number, line: string, p: Player) => Promise<void>,
) => {
	const name = (x: number) => ctxs.get(x)?.region ?? "?";
	for (const s of coachedSchools) {
		const rs = listOf(s)!;
		if (s.sid === sid) {
			await tell(
				s.sid,
				from === undefined
					? `${label(p)} committed to you!`
					: `${label(p)} flipped to you from ${name(from)}!`,
				p,
			);
		} else if (s.sid === from) {
			await tell(s.sid, `${label(p)} flipped to ${name(sid)}.`, p);
			moveOn(p, s.sid, rs);
		} else if (rs.targets.some((t) => t.pid === p.pid)) {
			await tell(s.sid, `${label(p)} committed to ${name(sid)}.`, p);
			moveOn(p, s.sid, rs);
		}
	}
};

// A target who picked another school comes off a coach's list, and the NIL
// offered him is the coach's again. (He can go back after him, to flip him.)
const moveOn = (p: Player, sid: number, rs: SchoolRecruiting) => {
	rs.targets = rs.targets.filter((t) => t.pid !== p.pid);
	const c = p.recruit!.coached?.[sid];
	if (c?.offer !== undefined) {
		c.lost = c.offer;
		delete c.offer;
	}
};

// After each college day: any recruiting weeks that ended.
export const recruitingTick = async (lastDay: number) => {
	const done = g.get("collegeRecruitWeek");
	if (done === undefined) {
		return;
	}
	const upTo = Math.min(LAST_WEEK, Math.floor(lastDay / DAYS_PER_WEEK));
	for (let week = done + 1; week <= upTo; week++) {
		await recruitingWeek(week);
		await league.setGameAttributes({ collegeRecruitWeek: week });
	}
};

// --- His recruitment, kept ---------------------------------------------------

// A move in his recruitment, on p.recruit while it goes on.
export const logRecruitMove = (rec: Recruit, move: RecruitMove) => {
	rec.moves = [...(rec.moves ?? []), move];
};

// His recruitment is over, signed or not: kept for good as a row of
// p.recruitments, as BBGM keeps a season's salary or an injury on the
// player. The schools after him in the order he ended up liking them (at the
// board's last week; the one he signed with first), what each offered, his
// moves, and where he signed.
export const keepRecruitment = (
	p: Player,
	ctxs: Map<number, SchoolCtx>,
	lastWeek: number,
	signed?: { sid: number; nil: number; late?: boolean },
) => {
	const rec = p.recruit;
	if (!rec) {
		return;
	}
	const schools = rec.suitors
		.map((x) => {
			const ctx = ctxs.get(x.sid);
			const c = coachedEntry(rec, x.sid, ctx);
			const offer = hasOffer(rec, x.sid, ctx)
				? (c?.offer ?? cpuNil(rec, ctx?.prestige ?? 50))
				: c?.lost;
			const visitWeek = rec.coached?.[x.sid]?.visitWeek;
			const row: PlayerRecruitment["schools"][number] = { sid: x.sid };
			if (offer !== undefined) {
				row.offer = Math.round(offer);
			}
			if (x.visit || (visitWeek !== undefined && visitWeek <= lastWeek)) {
				row.visit = true;
			}
			return {
				row,
				key:
					(x.sid === signed?.sid ? 1e6 : 0) + interestIn(rec, x, lastWeek, ctx),
			};
		})
		.sort((a, b) => b.key - a.key)
		.map(({ row }) => row);
	const kept: PlayerRecruitment = {
		season: rec.season,
		rank: rec.rank,
		stars: rec.stars,
		ask: rec.ask,
		schools,
		moves: rec.moves ?? [],
	};
	if (rec.transfer) {
		kept.transfer = rec.transfer;
	}
	if (signed) {
		kept.sid = signed.sid;
		kept.nil = signed.nil;
		if (signed.late) {
			kept.late = true;
		}
	}
	p.recruitments = [
		...(p.recruitments ?? []).filter(
			(row) => row.season !== kept.season || !row.transfer !== !kept.transfer,
		),
		kept,
	];
};

// --- Signing day -------------------------------------------------------------

// The college season is over and the players leaving are gone
// (collegeSeasonEnd): commits sign, then everyone else where there's room -
// with the schools after him he likes best, or wherever has a spot. Those
// left over never play college basketball.
// (leaving: the players about to enter the transfer portal, whose spots are
// open.)
export const signingDay = async (leaving = new Set<number>()) => {
	const season = g.get("season");
	const recruits = await getRecruits(season);
	if (recruits.length === 0) {
		await league.setGameAttributes({ collegeRecruitWeek: undefined });
		return;
	}
	const { schools, ctxs } = await loadSchoolCtxs();
	const roster = await rosterCounts(season, leaving);

	const signed = new Map<number, Player[]>();
	const byValue = [...recruits].sort((a, b) => b.value - a.value);
	const sign = async (p: Player, sid: number) => {
		await signRecruit(p, sid, season + 1, ctxs, LAST_WEEK);
		roster.set(sid, (roster.get(sid) ?? 0) + 1);
		signed.set(sid, [...(signed.get(sid) ?? []), p]);
	};
	const room = (sid: number) => (roster.get(sid) ?? 0) < ROSTER_MAX;
	const undecided = byValue.filter((p) => p.recruit!.committed === undefined);
	for (const p of byValue) {
		const sid = p.recruit!.committed;
		if (sid !== undefined && room(sid)) {
			await sign(p, sid);
		}
	}
	// Never decided, with a coach's offer in hand: he takes it if that's the
	// school he likes best.
	for (const p of undecided) {
		const sid = favorite(p.recruit!, ctxs, room);
		if (sid !== undefined && ctxs.get(sid)?.coached) {
			await sign(p, sid);
		}
	}

	// Each class's points (Class Rankings), for where a coach's came.
	const points = new Map(
		[...signed].map(([sid, list]) => [
			sid,
			classPoints(list.map((p) => p.school!.stars ?? 0)),
		]),
	);
	for (const s of schools) {
		const list = signed.get(s.sid) ?? [];
		const rank =
			1 + [...points.values()].filter((x) => x > points.get(s.sid)!).length;
		if ((g.get("collegeUserSids") ?? []).includes(s.sid) && list.length > 0) {
			const ss = await schoolSeasonNow(s.sid, season);
			if (ss) {
				ss.signed = {
					rank,
					stars: list.map((p) => p.school!.stars ?? 0).sort((a, b) => b - a),
				};
				await putSchoolSeason(ss);
			}
		}
		if (!ctxs.get(s.sid)!.coached || s.recruiting?.season !== season) {
			continue;
		}
		addDigest(s.recruiting, LAST_WEEK + 1, [
			list.length > 0
				? `Signing day: ${list.length} signed with you (${list
						.sort((a, b) => b.value - a.value)
						.map((p) => `${p.firstName} ${p.lastName}`)
						.join(", ")}), the No. ${rank} class in the country.`
				: "Signing day: nobody signed with you.",
		]);
		await idb.cache.schools.put(s);
	}
	await league.setGameAttributes({ collegeRecruitWeek: undefined });
};

// Players on each school's roster for next season (offseason).
export const rosterCounts = async (
	season: number,
	leaving = new Set<number>(),
) => {
	const roster = new Map<number, number>();
	for (const p of await collegeLevelPlayers()) {
		if (onRosterNextSeason(p, season) && !leaving.has(p.pid)) {
			roster.set(p.school!.sid, (roster.get(p.school!.sid) ?? 0) + 1);
		}
	}
	return roster;
};

// NIL a year a computer school pays him: his ask times its money
// (common/collegeNil.ts nilPayShare: about 0.6 at a mid-major, 1.7 at the
// top).
export const cpuNil = (rec: Recruit, prestige: number) =>
	nilPaidAt(rec.ask, prestige);

// NIL a school has left in its yearly budget (thousands): the budget less
// what its players are down for and the offers it has out.
const nilLeft = async (sid: number) => {
	const school = await idb.cache.schools.get(sid);
	if (!school) {
		return 0;
	}
	let used = 0;
	for (const p of await collegeLevelPlayers()) {
		if (p.recruit) {
			used += p.recruit.coached?.[sid]?.offer ?? 0;
		} else if (p.school?.sid === sid && p.school.exit === undefined) {
			used += p.school.nil ?? 0;
		}
	}
	return Math.max(0, Math.floor((nilBudgetOf(school) - used) / 5) * 5);
};

// He signs with a school for the season year0 (a high school senior) or
// joins it from the portal (portal.ts), on its offer.
export const signRecruit = async (
	p: Player,
	sid: number,
	year0: number,
	ctxs: Map<number, SchoolCtx>,
	// The board's last week (his recruitment as it finished), and whether
	// it's after signing day.
	lastWeek: number,
	late?: boolean,
) => {
	const rec = p.recruit!;
	const ctx = ctxs.get(sid);
	const c = coachedEntryAny(rec, sid);
	const offered = !!ctx?.coached && c?.offer !== undefined;
	let nil = offered ? c!.offer! : cpuNil(rec, ctx?.prestige ?? 50);
	if (!offered && (g.get("collegeUserSids") ?? []).includes(sid)) {
		// Someone's school (or one left to the computer) signs him without
		// an offer: only what's left of its NIL budget, a walk-on if nothing.
		nil = Math.min(nil, await nilLeft(sid));
	}
	if (rec.transfer) {
		p.school = {
			...p.school!,
			sid,
			nil,
			from: [...(p.school!.from ?? []), rec.transfer.fromSid],
			joined: rec.season + 1,
		};
	} else {
		p.school = {
			sid,
			year0,
			stars: rec.stars,
			recruited: true,
			nil,
		};
		p.college = "";
		realSigneeDraftYear(p, year0);
	}
	keepRecruitment(p, ctxs, lastWeek, { sid, nil, late });
	delete p.recruit;
	// A transfer is on his new school's roster now; a high schooler once
	// his freshman season starts.
	placeCollegePlayer(p);
	await idb.cache.players.put(p);

	// The signing, as a pro free agent's: a "freeAgent" event kept without
	// its text (util/collegeEventText.ts schoolSigningText writes it), with
	// a heads-up for his school's people. A transfer's school before is its
	// second tid. His deal runs through his first season there. The best
	// players are big news.
	const stars = rec.transfer ? undefined : (rec.stars ?? 0);
	await logSchoolSigning(
		{
			type: "freeAgent",
			pids: [p.pid],
			tids: rec.transfer
				? [schoolTid(sid), schoolTid(rec.transfer.fromSid)]
				: [schoolTid(sid)],
			score:
				stars !== undefined
					? stars >= 5
						? 20
						: stars >= 4
							? 10
							: 0
					: moveScore(p),
			college: {
				pos: p.ratings.at(-1)?.pos ?? "",
				...(stars !== undefined ? { stars } : {}),
				...(nil ? { nil } : {}),
				exp: rec.transfer ? rec.season + 1 : year0,
			},
		},
		{ notify: true },
	);
};

// The school after him he likes best that has offered him and has room.
const favorite = (
	rec: Recruit,
	ctxs: Map<number, SchoolCtx>,
	room: (sid: number) => boolean,
) =>
	rec.suitors
		.filter((x) => room(x.sid) && hasOffer(rec, x.sid, ctxs.get(x.sid)))
		.sort(
			(a, b) =>
				interestIn(rec, b, LAST_WEEK, ctxs.get(b.sid)) -
				interestIn(rec, a, LAST_WEEK, ctxs.get(a.sid)),
		)[0]?.sid;

// A high school senior who didn't sign on signing day, once the transfer
// portal has closed (portal.ts closePortal, the best of them and of the
// transfers left first): with the school after him he likes best that still
// has room, or wherever has a spot. If there's none he never plays college
// basketball. Returns the school he signed with.
export const signLeftover = async (
	p: Player,
	ctxs: Map<number, SchoolCtx>,
	room: (sid: number) => boolean,
) => {
	const rec = p.recruit!;
	const week = LAST_WEEK;
	let sid = favorite(rec, ctxs, room);
	if (sid === undefined) {
		const open = [...ctxs.values()].filter((s) => room(s.sid));
		if (open.length > 0) {
			sid = pickWeighted(open, (s) => Math.exp(s.prestige / 15)).sid;
		}
	}
	if (sid === undefined) {
		if (p.real) {
			// A real one is still a draft prospect.
			keepRecruitment(p, ctxs, week);
			await backToProspects(p);
		} else {
			await idb.cache.players.delete(p.pid);
		}
		return;
	}
	// The season they play their first season in: now, in the preseason.
	await signRecruit(p, sid, rec.season + 1, ctxs, week, true);
	return sid;
};

// All the high school seniors who didn't sign on signing day, best first
// (closePortal places them with the transfers left; this is them alone).
export const signLeftovers = async (recruitSeason: number) => {
	const left = (await getRecruits(recruitSeason)).sort(
		(a, b) => b.value - a.value,
	);
	if (left.length === 0) {
		return;
	}
	const { ctxs } = await loadSchoolCtxs(true);
	const roster = await rosterCounts(recruitSeason);
	const room = (sid: number) => (roster.get(sid) ?? 0) < ROSTER_SIZE;
	const signed = new Map<number, Player[]>();
	for (const p of left) {
		const sid = await signLeftover(p, ctxs, room);
		if (sid !== undefined) {
			roster.set(sid, (roster.get(sid) ?? 0) + 1);
		}
		if (sid !== undefined && ctxs.get(sid)?.coached) {
			signed.set(sid, [...(signed.get(sid) ?? []), p]);
		}
	}
	await leftoverDigest(signed, recruitSeason);
};

// A coached school's digest says who else it got, under signing day.
export const leftoverDigest = async (
	signed: Map<number, Player[]>,
	recruitSeason: number,
) => {
	for (const [sid, list] of signed) {
		const s = await idb.cache.schools.get(sid);
		if (!s?.recruiting || s.recruiting.season !== recruitSeason) {
			continue;
		}
		const day = LAST_WEEK + 1;
		addDigest(s.recruiting, day, [
			...(s.recruiting.digest.find((d) => d.week === day)?.lines ?? []),
			`After the transfer portal closed: ${list.length} signed with you (${list
				.map((p) => `${p.firstName} ${p.lastName}`)
				.join(", ")}).`,
		]);
		await idb.cache.schools.put(s);
	}
};

// A school someone starts coaching while a class is being recruited starts
// with the kids it's already in on, as at the start of a class.
const startListMidClass = async (sid: number) => {
	const season = g.get("season");
	const s = await idb.cache.schools.get(sid);
	if (!s || s.recruiting?.season === season) {
		return;
	}
	const recruits = (await getRecruits(season)).sort(
		(a, b) => a.recruit!.rank - b.recruit!.rank,
	);
	if (recruits.length === 0 || g.get("collegeRecruitWeek") === undefined) {
		return;
	}
	const { ctxs } = await loadSchoolCtxs();
	const open = ctxs.get(sid)?.open ?? 0;
	const targets = recruits
		.filter(
			(p) =>
				p.recruit!.committed === undefined &&
				p.recruit!.suitors.some((x) => x.sid === sid),
		)
		.slice(0, Math.min(MAX_TARGETS, open * 2 + 2));
	for (const p of targets) {
		p.recruit!.coached = {
			...p.recruit!.coached,
			[sid]: p.recruit!.coached?.[sid] ?? { effort: 0, scout: 0 },
		};
		await idb.cache.players.put(p);
	}
	s.recruiting = {
		season,
		targets: targets.map((p) => ({ pid: p.pid, priority: 2 })),
		auto: s.recruiting?.auto,
		digest: [],
	};
	await idb.cache.schools.put(s);
};

const coachedEntryAny = (rec: Recruit, sid: number) => rec.coached?.[sid];

// --- The coach's moves -------------------------------------------------------

export type SchoolRecruitAction =
	| { type: "coach"; sid: number | undefined }
	| { type: "add"; pid: number; priority?: RecruitPriority }
	| { type: "remove"; pid: number }
	| { type: "priority"; pid: number; priority: RecruitPriority }
	| { type: "offer"; pid: number; nil: number }
	| { type: "pull"; pid: number }
	| { type: "visit"; pid: number }
	| { type: "auto"; auto: boolean };

// NIL for a recruiting class, thousands: a share of the school's yearly NIL
// money (athleticDirector.ts nilBudgetOf, about $1M to $21M at the
// default salary cap).
export const classNilBudget = (s: Pick<School, "prestige" | "adGrades">) =>
	Math.round((nilBudgetOf(s) * 0.3) / 10) * 10;

export const visitsUsed = (recruits: Player[], sid: number) =>
	recruits.filter((p) => p.recruit?.coached?.[sid]?.visitWeek !== undefined)
		.length;

export const nilPledged = (recruits: Player[], sid: number) => {
	let total = 0;
	for (const p of recruits) {
		const c = p.recruit?.coached?.[sid];
		if (c?.offer !== undefined) {
			total += c.offer;
		}
	}
	return total;
};

// The rules of a board for the coach's moves: the high school class (here)
// or the transfer portal (portal.ts).
export type BoardRules = {
	listOf: (s: School) => SchoolRecruiting | undefined;
	setList: (s: School, rs: SchoolRecruiting) => void;
	isOn: (rec: Recruit) => boolean;
	players: () => Promise<Player[]>;
	// The week it's at, undefined once it's over.
	week: number | undefined;
	overText: string;
	// NIL the school has left for an offer, counting the one it has out.
	nilRoom: (s: School, current: number) => Promise<number>;
	nilText: string;
	visitWeek: (week: number) => number;
};

const recruitingRules = (season: number): BoardRules => ({
	listOf: (s) => s.recruiting,
	setList: (s, rs) => {
		s.recruiting = rs;
	},
	isOn: (rec) => rec.season === season && !rec.transfer,
	players: () => getRecruits(season),
	week: g.get("collegeRecruitWeek"),
	overText: "Recruiting is over for this class.",
	nilRoom: async (s, current) =>
		classNilBudget(s) - nilPledged(await getRecruits(season), s.sid) + current,
	nilText: "That's more NIL than you have left for this class.",
	visitWeek: (week) => week + 1,
});

export const schoolRecruitAction = async (
	action: SchoolRecruitAction,
	rulesIn?: BoardRules,
): Promise<{ error?: string }> => {
	if (action.type === "coach") {
		const sids = new Set(g.get("collegeUserSids") ?? []);
		const mine = g.get("userSid");
		if (
			action.sid !== undefined &&
			action.sid !== mine &&
			sids.has(action.sid)
		) {
			return { error: "Someone else coaches that school." };
		}
		if (mine !== undefined) {
			sids.delete(mine);
		}
		if (action.sid !== undefined) {
			sids.add(action.sid);
		}
		// Once this season's games are over, a new job starts with next
		// season (this one's record stays the old school's), as BBGM's
		// userTid does.
		const start = g.get("season") + (g.get("phase") >= PHASE.PLAYOFFS ? 1 : 0);
		const history = getUserSidHistory();
		// Following a school given up the same season: its row goes, so
		// it's kept on the follow row, his to go back to (carousel.ts
		// lastCoachedSid).
		const replaced = history.find((row) => row.start === start);
		const left =
			action.sid === undefined ? (mine ?? replaced?.left) : undefined;
		await league.setGameAttributes({
			collegeUserSids: [...sids],
			userSid: action.sid,
			// (Leaving a job, this device follows the school it left.)
			followSid: action.sid ?? mine ?? g.get("followSid"),
			userSidHistory: [
				...history.filter((row) => row.start < start),
				left === undefined
					? { start, sid: action.sid }
					: { start, sid: action.sid, left },
			],
		});
		if (action.sid !== undefined) {
			await startListMidClass(action.sid);
		}
		return {};
	}

	const sid = g.get("userSid");
	const s = sid === undefined ? undefined : await idb.cache.schools.get(sid);
	if (sid === undefined || !s) {
		return { error: "Pick the school you coach first." };
	}
	const season = g.get("season");
	const rules = rulesIn ?? recruitingRules(season);

	if (action.type === "auto") {
		if (!s.recruiting) {
			s.recruiting = { season, targets: [], digest: [] };
		}
		s.recruiting.auto = action.auto;
		await idb.cache.schools.put(s);
		return {};
	}

	const p = await idb.cache.players.get(action.pid);
	const rec = p?.recruit;
	if (!p || !rec || !rules.isOn(rec)) {
		return { error: "He isn't being recruited." };
	}
	if (rules.week === undefined) {
		return { error: rules.overText };
	}
	const week = rules.week;
	let rs = rules.listOf(s);
	if (!rs || rs.season !== rec.season) {
		rs = {
			season: rec.season,
			targets: [],
			auto: s.recruiting?.auto,
			digest: [],
		};
		rules.setList(s, rs);
	}
	const entry = (): RecruitCoached => {
		const c = rec.coached?.[sid] ?? { effort: 0, scout: 0 };
		rec.coached = { ...rec.coached, [sid]: c };
		return c;
	};
	const onList = rs.targets.find((t) => t.pid === p.pid);

	if (action.type === "add") {
		if (onList) {
			return {};
		}
		if (rs.targets.length >= MAX_TARGETS) {
			return { error: `Your list is full (${MAX_TARGETS}).` };
		}
		rs.targets.push({ pid: p.pid, priority: action.priority ?? 2 });
		entry();
		if (!rec.suitors.some((x) => x.sid === sid)) {
			const { ctxs } = await loadSchoolCtxs(!!rec.transfer);
			const ctx = ctxs.get(sid)!;
			// His ovr as a freshman (his ratings are already), for playing time.
			const ovr = last(p.ratings).ovr;
			const suitor = newSuitor(sid, rec.wants, homeState(p.born.loc), ovr, ctx);
			if (playedForCoach(ctx, rec.transfer?.fromSid)) {
				suitor.knows = KNOWS_COACH;
			}
			rec.suitors.push(suitor);
		}
	} else if (action.type === "remove") {
		rs.targets = rs.targets.filter((t) => t.pid !== p.pid);
		// (Done with him: his offer goes too, unless he's taken it.)
		const c = rec.coached?.[sid];
		if (c?.offer !== undefined && rec.committed !== sid) {
			logRecruitMove(rec, { week: week + 1, type: "pull", sid });
			delete c.offer;
		}
	} else if (action.type === "priority") {
		if (!onList) {
			return { error: "He isn't on your list." };
		}
		onList.priority = action.priority;
	} else if (action.type === "offer") {
		if (!onList) {
			return { error: "Add him to your list first." };
		}
		const nil = Math.max(0, Math.round(action.nil));
		const c = entry();
		if (nil > (await rules.nilRoom(s, c.offer ?? 0))) {
			return { error: rules.nilText };
		}
		if (c.offer !== nil) {
			logRecruitMove(rec, { week: week + 1, type: "offer", sid, nil });
		}
		c.offer = nil;
		delete c.lost;
	} else if (action.type === "pull") {
		const c = entry();
		if (c.offer !== undefined) {
			logRecruitMove(rec, { week: week + 1, type: "pull", sid });
		}
		delete c.offer;
		if (rec.committed === sid) {
			delete rec.committed;
			logRecruitMove(rec, { week: week + 1, type: "drop", sid });
		}
	} else if (action.type === "visit") {
		if (!onList) {
			return { error: "Add him to your list first." };
		}
		const c = entry();
		if (c.visitWeek !== undefined) {
			return {};
		}
		if (c.offer === undefined) {
			return { error: "Offer him first." };
		}
		if (visitsUsed(await rules.players(), sid) >= VISITS_PER_CLASS) {
			return { error: `You've used your ${VISITS_PER_CLASS} official visits.` };
		}
		c.visitWeek = rules.visitWeek(week);
	}

	await idb.cache.players.put(p);
	await idb.cache.schools.put(s);
	return {};
};
