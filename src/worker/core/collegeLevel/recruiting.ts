import {
	COLLEGE_SEASONS,
	collegeNilBudget,
	homeState,
	sameRegion,
	schoolTid,
} from "../../../common/college.ts";
import { PLAYER } from "../../../common/constants.ts";
import {
	RECRUIT_WANTS,
	type Recruit,
	type RecruitCoached,
	type RecruitPriority,
	type RecruitPromise,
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
import { askForRank, starsForRank } from "../college/util.ts";
import { gamma } from "../college/profile.ts";
import {
	calibrateClass,
	classSizeFor,
	genFreshman,
	pickWeighted,
	PROS_PER_CLASS,
	ROSTER_SIZE,
} from "./setup.ts";
import { isCommitted, projectedDraftYears } from "./draftClass.ts";
import { REGULAR_SEASON_LAST_DAY } from "./schedule.ts";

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
// in (with diminishing returns), an official visit, its NIL offer and a
// promise. Computer schools put in the same work every week. Once he's ready
// he commits to the school well ahead with an offer and a spot for him; a
// school can still flip him by getting far ahead before signing day, at the
// end of the college season, when the rest sign where there's room.
//
// A coached school keeps a short target list instead (about 12), each kid
// High, Medium or Low: its weekly effort is split by those, and the list
// also scouts them (his ratings sharpen week by week, High fastest: Alex's
// pick, 2026-12-04). The coach decides the scholarship offers (NIL and a
// promise) and the official visits; a weekly digest says who moved.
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
// Weeks of Low priority it takes to scout a kid exactly (High is 3 a week).
export const SCOUT_FULL = 12;
const EFFORT_PER_WEEK = 40;
const MAX_EFFORT_PER_TARGET = 10;
const PRIORITY_SHARE: Record<RecruitPriority, number> = { 1: 1, 2: 2, 3: 3 };
const COMMIT_MARGIN = 8;
const FLIP_MARGIN = 12;
const FLIP_CHANCE = 0.35;
const COMMITTED_BONUS = 5;
const DIGEST_WEEKS = 6;

// How well a school has scouted him, 0 to 1, and the error left in the
// ratings it sees.
export const scoutProgress = (rec: Recruit, sid: number | undefined) =>
	sid === undefined
		? 0
		: Math.min(1, (rec.coached?.[sid]?.scout ?? 0) / SCOUT_FULL);
export const shownFuzz = (rec: Recruit, sid: number | undefined) =>
	Math.round(rec.fuzz * (1 - scoutProgress(rec, sid)) * 10) / 10;

// Work put in, with diminishing returns: up to 40 interest. A computer
// school puts in about 1 a week; a coach about 40 a week over his list.
export const effortInterest = (effort: number) =>
	40 * (1 - Math.exp(-effort / 40));

// --- What schools look like to recruits ----------------------------------

export type SchoolCtx = {
	sid: number;
	prestige: number;
	state: string;
	facilities: number;
	// Last season's winning percentage.
	winPct: number;
	// ovr of each player who'll still be there next season, best first.
	returningOvrs: number[];
	// Scholarships open for this class (a projection: some underclassmen
	// will leave for the draft).
	open: number;
	// Someone coaches it, and isn't leaving recruiting to the computer.
	coached: boolean;
	abbrev: string;
	name: string;
	region: string;
};

// NIL as a computer school offers it, as a share of his ask: the big
// programs have more to spend.
const cpuNilShare = (prestige: number) =>
	helpers.bound(0.5 + prestige / 100, 0.5, 1.2);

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

export const interestIn = (
	rec: Recruit,
	suitor: RecruitSuitor,
	week: number,
	school: SchoolCtx | undefined,
) => {
	const prestige = school?.prestige ?? 50;
	const c = coachedEntry(rec, suitor.sid, school);
	let x = suitor.fit;
	if (c) {
		x += effortInterest(c.effort);
		if (c.offer !== undefined) {
			x += rec.wants.nil * 40 * Math.min(1.25, c.offer / Math.max(1, rec.ask));
		}
		if (c.visitWeek !== undefined && c.visitWeek <= week) {
			x += 6 + (8 * (school?.facilities ?? 50)) / 100;
		}
		if (c.promise) {
			x += rec.wants.playingTime * (c.promise === "starter" ? 30 : 18);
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

// Would he sign there: a computer school always has an offer out to him, a
// coached one only once its coach makes one.
const hasOffer = (rec: Recruit, sid: number, school: SchoolCtx | undefined) => {
	const c = coachedEntry(rec, sid, school);
	return !c || c.offer !== undefined;
};

export const loadSchoolCtxs = async () => {
	const season = g.get("season");
	const schools = await idb.cache.schools.getAll();
	const coachedSids = new Set(g.get("collegeUserSids") ?? []);

	// Who'll be back next season: not out of eligibility, and not one of the
	// players expected to leave for the draft.
	const collegePlayers = (
		await idb.cache.players.indexGetAll("playersByTid", PLAYER.COLLEGE)
	).filter((p) => p.school && p.school.year0 <= season);
	const projected = projectedDraftYears(
		collegePlayers,
		season,
		PROS_PER_CLASS(),
	);
	const returning = new Map<number, number[]>();
	for (const p of collegePlayers) {
		const year = season - p.school!.year0 + 1;
		if (year >= COLLEGE_SEASONS || projected.get(p)?.draftYear === season) {
			continue;
		}
		const list = returning.get(p.school!.sid) ?? [];
		list.push(last(p.ratings).ovr);
		returning.set(p.school!.sid, list);
	}
	// Already committed for next season (made-up draft classes moved to
	// college when it was turned on), and this class's signees.
	for (const p of await idb.cache.players.indexGetAll(
		"playersByTid",
		PLAYER.UNDRAFTED,
	)) {
		if (isCommitted(p) && p.school!.year0 === season + 1) {
			const list = returning.get(p.school!.sid) ?? [];
			list.push(last(p.ratings).ovr);
			returning.set(p.school!.sid, list);
		}
	}

	const ctxs = new Map<number, SchoolCtx>();
	for (const s of schools) {
		const prev = await idb.cache.schoolSeasons.get(`${season - 1}-${s.sid}`);
		const gp = prev ? prev.won + prev.lost : 0;
		const returningOvrs = (returning.get(s.sid) ?? []).sort((a, b) => b - a);
		ctxs.set(s.sid, {
			sid: s.sid,
			prestige: s.prestige,
			state: s.state,
			facilities: s.facilities,
			winPct: gp > 0 ? prev!.won / gp : 0.3 + (0.4 * s.prestige) / 100,
			returningOvrs,
			open: Math.max(0, ROSTER_SIZE - returningOvrs.length),
			coached: coachedSids.has(s.sid) && !s.recruiting?.auto,
			abbrev: s.abbrev,
			name: s.name,
			region: s.region,
		});
	}
	return { schools, ctxs };
};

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

const newSuitor = (
	sid: number,
	wants: Record<RecruitWant, number>,
	state: string | undefined,
	ovr: number,
	school: SchoolCtx,
): RecruitSuitor => ({
	sid,
	fit:
		Math.round((fitFor(wants, state, ovr, school) + realGauss(0, 6)) * 10) / 10,
	rate: Math.round(Math.max(0.4, realGauss(1, 0.3)) * 100) / 100,
});

// This season's recruits (next season's freshmen).
export const getRecruits = async (season = g.get("season")) =>
	(await idb.cache.players.indexGetAll("playersByTid", PLAYER.COLLEGE)).filter(
		(p) => p.recruit?.season === season,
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

	// Already on their way to a school for next season.
	let arrived = 0;
	for (const p of await idb.cache.players.indexGetAll(
		"playersByTid",
		PLAYER.UNDRAFTED,
	)) {
		if (isCommitted(p) && p.school!.year0 === year0) {
			arrived += 1;
		}
	}

	const classSize = classSizeFor(schools.length);
	const players: PlayerWithoutKey[] = [];
	for (let i = 0; i < classSize; i++) {
		players.push(await genFreshman(year0, 0));
	}
	// As good as freshman classes have always been.
	await calibrateClass(players, Math.max(0, PROS_PER_CLASS() - arrived));
	const freshmanOvr = new Map(players.map((p) => [p, last(p.ratings).ovr]));
	const ranked = players
		.map((p) => ({ p, publicValue: p.value + realGauss(0, 3) }))
		.sort((a, b) => b.publicValue - a.publicValue)
		.map((row) => row.p);

	// Where each would have gone before recruiting: the best players to the
	// biggest programs, more often than not (setup.ts placeClass).
	const ctxList = [...ctxs.values()];
	const openLeft = new Map(ctxList.map((s) => [s.sid, s.open]));
	const withOpen = ctxList.filter((s) => s.open > 0);
	const prestiges = ctxList.map((s) => s.prestige).sort((a, b) => a - b);
	const lowPrestige = prestiges[Math.floor(prestiges.length * 0.15)] ?? 20;
	const nilScale = g.get("collegeNilScale");

	for (const [i, p] of ranked.entries()) {
		const rank = i + 1;
		const stars = starsForRank(rank, ranked.length);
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
			ask: Math.max(1, Math.round(askForRank(stars, rank) * nilScale)),
			fuzz: Math.round(helpers.bound(realGauss(0, 4), -10, 10) * 10) / 10,
			ready: Math.round(
				helpers.bound(realGauss(READY_MEAN[stars]!, 5), -3, LAST_WEEK),
			),
			suitors,
		};
		p.recruit = rec;
		// Shown as a high school senior now. His ratings are the freshman's
		// he'll be (he doesn't develop again before his first college season:
		// collegePreseason), so a recruited class is as good as one made up at
		// the preseason.
		last(p.ratings).season = season;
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

	// Some made up their minds before their senior season.
	const commits = new Map<number, number>();
	for (const p of ranked) {
		const rec = p.recruit!;
		if (rec.ready > 0) {
			continue;
		}
		const best = rec.suitors
			.filter((x) => {
				const ctx = ctxs.get(x.sid);
				return !ctx?.coached && (commits.get(x.sid) ?? 0) < (ctx?.open ?? 0);
			})
			.sort(
				(a, b) =>
					interestIn(rec, b, 0, ctxs.get(b.sid)) -
					interestIn(rec, a, 0, ctxs.get(a.sid)),
			)[0];
		if (best) {
			rec.committed = best.sid;
			commits.set(best.sid, (commits.get(best.sid) ?? 0) + 1);
		}
	}

	for (const p of ranked) {
		await player.updateValues(p as Player);
		await idb.cache.players.add(p);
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

const rankAt = (
	rec: Recruit,
	sid: number,
	week: number,
	ctxs: Map<number, SchoolCtx>,
) => {
	const mine = rec.suitors.find((x) => x.sid === sid);
	if (!mine) {
		return undefined;
	}
	const own = interestIn(rec, mine, week, ctxs.get(sid));
	return (
		1 +
		rec.suitors.filter(
			(x) => x.sid !== sid && interestIn(rec, x, week, ctxs.get(x.sid)) > own,
		).length
	);
};

const ordinal = (n: number) =>
	`${n}${n === 1 ? "st" : n === 2 ? "nd" : n === 3 ? "rd" : "th"}`;

const addDigest = (s: School, week: number, lines: string[]) => {
	if (!s.recruiting || lines.length === 0) {
		return;
	}
	s.recruiting.digest = [
		{ week, lines },
		...s.recruiting.digest.filter((d) => d.week !== week),
	].slice(0, DIGEST_WEEKS);
};

const recruitingWeek = async (week: number) => {
	const season = g.get("season");
	const recruits = await getRecruits(season);
	if (recruits.length === 0) {
		return;
	}
	const { schools, ctxs } = await loadSchoolCtxs();
	const schoolBySid = new Map(schools.map((s) => [s.sid, s]));
	const byPid = new Map(recruits.map((p) => [p.pid, p]));
	const changed = new Set<Player>();
	const lines = new Map<number, string[]>();
	const say = (sid: number, line: string) => {
		const list = lines.get(sid) ?? [];
		list.push(line);
		lines.set(sid, list);
	};

	const commits = new Map<number, number>();
	for (const p of recruits) {
		const sid = p.recruit!.committed;
		if (sid !== undefined) {
			commits.set(sid, (commits.get(sid) ?? 0) + 1);
		}
	}

	// Coached schools' standing with their targets before this week.
	const coachedSchools = schools.filter(
		(s) => ctxs.get(s.sid)!.coached && s.recruiting?.season === season,
	);
	const rankBefore = new Map<string, number | undefined>();
	for (const s of coachedSchools) {
		for (const t of s.recruiting!.targets) {
			const p = byPid.get(t.pid);
			if (p) {
				rankBefore.set(
					`${s.sid}-${t.pid}`,
					rankAt(p.recruit!, s.sid, week - 1, ctxs),
				);
			}
		}
	}

	// The coaches' work: effort split by priority, which also scouts.
	for (const s of coachedSchools) {
		const targets = s.recruiting!.targets.filter((t) => byPid.has(t.pid));
		const shares = targets.reduce((a, t) => a + PRIORITY_SHARE[t.priority], 0);
		for (const t of targets) {
			const p = byPid.get(t.pid)!;
			const rec = p.recruit!;
			const c: RecruitCoached = rec.coached?.[s.sid] ?? { effort: 0, scout: 0 };
			c.effort += Math.min(
				MAX_EFFORT_PER_TARGET,
				(EFFORT_PER_WEEK * PRIORITY_SHARE[t.priority]) / Math.max(1, shares),
			);
			c.effort = Math.round(c.effort * 100) / 100;
			c.scout = Math.min(SCOUT_FULL, c.scout + t.priority);
			rec.coached = { ...rec.coached, [s.sid]: c };
			if (!rec.suitors.some((x) => x.sid === s.sid)) {
				// (Added before the class's suitors were set; shouldn't happen.)
				continue;
			}
			if (c.visitWeek === week) {
				say(s.sid, `${label(p)} took his official visit.`);
			}
			changed.add(p);
		}
	}

	for (const p of recruits) {
		const rec = p.recruit!;
		const interest = (sid: number) => {
			const x = rec.suitors.find((y) => y.sid === sid)!;
			return interestIn(rec, x, week, ctxs.get(sid));
		};

		// Computer schools bring the best players in for visits as they get
		// close to deciding.
		if (rec.stars >= 4 && week >= rec.ready - 2) {
			const cpu = rec.suitors
				.filter((x) => !ctxs.get(x.sid)?.coached)
				.sort((a, b) => interest(b.sid) - interest(a.sid))
				.slice(0, 2);
			for (const x of cpu) {
				if (!x.visit) {
					x.visit = true;
					changed.add(p);
				}
			}
		}

		const eligible = rec.suitors
			.filter((x) => {
				const ctx = ctxs.get(x.sid);
				return (
					hasOffer(rec, x.sid, ctx) &&
					(rec.committed === x.sid ||
						(commits.get(x.sid) ?? 0) < (ctx?.open ?? 0))
				);
			})
			.map((x) => ({ sid: x.sid, interest: interest(x.sid) }))
			.sort((a, b) => b.interest - a.interest);

		if (rec.committed === undefined) {
			if (week < rec.ready || eligible.length === 0) {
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
				(commits.get(top.sid) ?? 0) < topCtx.open
			) {
				if (week === rec.ready) {
					say(
						top.sid,
						`${label(p)} is ready to commit and waiting on your offer.`,
					);
				}
				if (top.interest - eligible[0]!.interest > 3) {
					continue;
				}
			}
			const margin = Math.max(0, COMMIT_MARGIN - (week - rec.ready));
			const gap = eligible[0]!.interest - (eligible[1]?.interest ?? -Infinity);
			if (gap >= margin || week >= LAST_WEEK) {
				const sid = eligible[0]!.sid;
				rec.committed = sid;
				commits.set(sid, (commits.get(sid) ?? 0) + 1);
				changed.add(p);
				announceCommit(p, sid, undefined, coachedSchools, ctxs, say);
				if (
					ctxs.get(sid)?.coached &&
					commits.get(sid) === ctxs.get(sid)!.open
				) {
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
				Math.random() < FLIP_CHANCE
			) {
				rec.committed = best.sid;
				commits.set(now, (commits.get(now) ?? 1) - 1);
				commits.set(best.sid, (commits.get(best.sid) ?? 0) + 1);
				changed.add(p);
				announceCommit(p, best.sid, now, coachedSchools, ctxs, say);
			}
		}
	}

	// Who moved, for the coached schools' targets.
	for (const s of coachedSchools) {
		for (const t of s.recruiting!.targets) {
			const p = byPid.get(t.pid);
			if (!p || p.recruit!.committed !== undefined) {
				continue;
			}
			const before = rankBefore.get(`${s.sid}-${t.pid}`);
			const after = rankAt(p.recruit!, s.sid, week, ctxs);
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
			addDigest(s, week, list);
			await idb.cache.schools.put(s);
		}
	}
};

const announceCommit = (
	p: Player,
	sid: number,
	from: number | undefined,
	coachedSchools: School[],
	ctxs: Map<number, SchoolCtx>,
	say: (sid: number, line: string) => void,
) => {
	const name = (x: number) => {
		const ctx = ctxs.get(x);
		return ctx ? `${ctx.region}` : "?";
	};
	for (const s of coachedSchools) {
		const onList = s.recruiting!.targets.some((t) => t.pid === p.pid);
		if (s.sid === sid) {
			say(
				s.sid,
				from === undefined
					? `${label(p)} committed to you!`
					: `${label(p)} flipped to you from ${name(from)}!`,
			);
		} else if (s.sid === from) {
			say(s.sid, `${label(p)} flipped to ${name(sid)}.`);
		} else if (onList) {
			say(s.sid, `${label(p)} committed to ${name(sid)}.`);
		}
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

// --- Signing day -------------------------------------------------------------

// The college season is over and the players leaving are gone
// (collegeSeasonEnd): commits sign, then everyone else where there's room -
// with the schools after him he likes best, or wherever has a spot. Those
// left over never play college basketball.
export const signingDay = async () => {
	const season = g.get("season");
	const recruits = await getRecruits(season);
	if (recruits.length === 0) {
		await league.setGameAttributes({ collegeRecruitWeek: undefined });
		return;
	}
	const { schools, ctxs } = await loadSchoolCtxs();
	const roster = new Map(schools.map((s) => [s.sid, 0]));
	for (const p of await idb.cache.players.indexGetAll(
		"playersByTid",
		PLAYER.COLLEGE,
	)) {
		if (p.school && p.school.exit === undefined) {
			roster.set(p.school.sid, (roster.get(p.school.sid) ?? 0) + 1);
		}
	}
	for (const p of await idb.cache.players.indexGetAll(
		"playersByTid",
		PLAYER.UNDRAFTED,
	)) {
		if (isCommitted(p) && p.school!.year0 === season + 1) {
			roster.set(p.school!.sid, (roster.get(p.school!.sid) ?? 0) + 1);
		}
	}

	const signed = new Map<number, Player[]>();
	const sign = async (p: Player, sid: number) => {
		const rec = p.recruit!;
		const c = coachedEntryAny(rec, sid);
		p.school = {
			sid,
			year0: season + 1,
			stars: rec.stars,
			recruited: true,
		};
		p.college = "";
		if (c?.promise) {
			p.collegePromises = [
				{
					type: c.promise,
					tid: schoolTid(sid),
					season: season + 1,
					value: c.promise === "minutes" ? 20 : undefined,
				},
			];
		}
		delete p.recruit;
		roster.set(sid, (roster.get(sid) ?? 0) + 1);
		const list = signed.get(sid) ?? [];
		list.push(p);
		signed.set(sid, list);
		await idb.cache.players.put(p);
	};

	const byValue = [...recruits].sort((a, b) => b.value - a.value);
	const left: Player[] = [];
	for (const p of byValue) {
		const sid = p.recruit!.committed;
		if (sid !== undefined && (roster.get(sid) ?? 0) < ROSTER_MAX) {
			await sign(p, sid);
		} else {
			left.push(p);
		}
	}

	const ctxList = [...ctxs.values()];
	const week = LAST_WEEK;
	for (const p of left) {
		const rec = p.recruit!;
		const room = (sid: number) => (roster.get(sid) ?? 0) < ROSTER_SIZE;
		const best = rec.suitors
			.filter((x) => room(x.sid) && hasOffer(rec, x.sid, ctxs.get(x.sid)))
			.sort(
				(a, b) =>
					interestIn(rec, b, week, ctxs.get(b.sid)) -
					interestIn(rec, a, week, ctxs.get(a.sid)),
			)[0];
		if (best) {
			await sign(p, best.sid);
			continue;
		}
		const open = ctxList.filter((s) => room(s.sid));
		if (open.length > 0) {
			await sign(p, pickWeighted(open, (s) => Math.exp(s.prestige / 15)).sid);
		} else {
			await idb.cache.players.delete(p.pid);
		}
	}

	for (const s of schools) {
		if (!ctxs.get(s.sid)!.coached || s.recruiting?.season !== season) {
			continue;
		}
		const list = signed.get(s.sid) ?? [];
		addDigest(s, LAST_WEEK + 1, [
			list.length > 0
				? `Signing day: ${list.length} signed with you (${list
						.sort((a, b) => b.value - a.value)
						.map((p) => `${p.firstName} ${p.lastName}`)
						.join(", ")}).`
				: "Signing day: nobody signed with you.",
		]);
		await idb.cache.schools.put(s);
	}
	await league.setGameAttributes({ collegeRecruitWeek: undefined });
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
	| { type: "offer"; pid: number; nil: number; promise?: RecruitPromise }
	| { type: "pull"; pid: number }
	| { type: "visit"; pid: number }
	| { type: "auto"; auto: boolean };

// NIL for a recruiting class, thousands: a share of the school's yearly NIL
// money (common/college.ts collegeNilBudget, about $0.9M to $12M).
export const classNilBudget = (prestige: number) =>
	Math.round(
		(collegeNilBudget(prestige, g.get("collegeNilScale")) * 0.3) / 10,
	) * 10;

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

export const schoolRecruitAction = async (
	action: SchoolRecruitAction,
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
		await league.setGameAttributes({
			collegeUserSids: [...sids],
			userSid: action.sid,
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
	if (!s.recruiting || s.recruiting.season !== season) {
		s.recruiting = {
			season,
			targets: [],
			auto: s.recruiting?.auto,
			digest: [],
		};
	}
	const rs: SchoolRecruiting = s.recruiting;

	if (action.type === "auto") {
		rs.auto = action.auto;
		await idb.cache.schools.put(s);
		return {};
	}

	const p = await idb.cache.players.get(action.pid);
	const rec = p?.recruit;
	if (!p || !rec || rec.season !== season) {
		return { error: "He isn't being recruited." };
	}
	if (g.get("collegeRecruitWeek") === undefined) {
		return { error: "Recruiting is over for this class." };
	}
	const week = g.get("collegeRecruitWeek")!;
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
			const { ctxs } = await loadSchoolCtxs();
			const ctx = ctxs.get(sid)!;
			// His ovr as a freshman (his ratings are already), for playing time.
			const ovr = last(p.ratings).ovr;
			rec.suitors.push(
				newSuitor(sid, rec.wants, homeState(p.born.loc), ovr, ctx),
			);
		}
	} else if (action.type === "remove") {
		rs.targets = rs.targets.filter((t) => t.pid !== p.pid);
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
		const recruits = await getRecruits(season);
		const room =
			classNilBudget(s.prestige) - nilPledged(recruits, sid) + (c.offer ?? 0);
		if (nil > room) {
			return { error: "That's more NIL than you have left for this class." };
		}
		c.offer = nil;
		c.promise = action.promise;
	} else if (action.type === "pull") {
		const c = entry();
		delete c.offer;
		delete c.promise;
		if (rec.committed === sid) {
			delete rec.committed;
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
		const recruits = await getRecruits(season);
		if (visitsUsed(recruits, sid) >= VISITS_PER_CLASS) {
			return { error: `You've used your ${VISITS_PER_CLASS} official visits.` };
		}
		c.visitWeek = week + 1;
	}

	await idb.cache.players.put(p);
	await idb.cache.schools.put(s);
	return {};
};
