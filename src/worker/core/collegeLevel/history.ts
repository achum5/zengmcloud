import {
	COLLEGE_SEASONS,
	collegeTidOf,
	isCollegeTid,
	isSchoolTid,
} from "../../../common/college.ts";
import type {
	CollegeHistoryCareer,
	CollegeHistoryPlan,
	School,
} from "../../../common/collegeTypes.ts";
import { PHASE, PLAYER } from "../../../common/constants.ts";
import type {
	GameAttributesLeague,
	Phase,
	Player,
} from "../../../common/types.ts";
import { idb } from "../../db/index.ts";
import { setCollegeHistorySeason } from "../../util/collegeHistoryMode.ts";
import { catchUpFace } from "../../util/face.ts";
import g from "../../util/g.ts";
import { player } from "../index.ts";
import gameAttributesToUI from "../league/gameAttributesToUI.ts";
import { healOverOffseason } from "../phase/newPhaseBeforeDraft.ts";
import { collegeDeaths } from "./deaths.ts";
import { collegeLevelPlayers, placeCollegePlayers } from "./players.ts";
import { leaveCollege } from "./portal.ts";
import {
	collegeLevelOn,
	collegeOffseasonTick,
	collegePreseason,
	collegeSeasonEnd,
	finishCollegeRegularSeason,
	playCollegeSeasonAlone,
	putSchoolSeasonRows,
	startCollegeSeason,
} from "./season.ts";
import {
	classSizeFor,
	FRESHMAN_AGE,
	genRosters,
	ownSchoolSid,
	ratingsAsOf,
	scoutClassesInSchool,
	seedStartingNil,
	starsForArrivalClasses,
} from "./setup.ts";

// COLLEGE HISTORY (Alex, 2026-12-11: "make college catch up since the very
// beginning of the league rather than just the current season"): the
// seasons from the league's first (or a later one picked) to the one before
// the schools arrived, each played by the college engine as that season -
// rosters, recruiting, every game, the tournaments, polls, awards, the Hall
// of Fame, Stay or Leave, the portal - exactly as a season of the league's
// own is played, one season a press (so it can stop and pick up again, and
// a shared league sends each season on its own).
//
// The league's own seasons are left as they are: its pros, its drafts, its
// college season now. While a season of history is played, the league's
// players, games and schedule stay on disk (Cache.fill's collegeHistory)
// and its game state is put back after; the history's own players are put
// away between its seasons (PLAYER.COLLEGE_HISTORY) and its seasons' rows
// (school seasons and stats, tournaments, awards, players' lines) are kept
// as any past season's are. Box scores are not (slim while played, gone
// after), as a league that doesn't save old box scores has none.
//
// Careers already written (CollegeHistoryCareer) are played out on the way:
// - the pros drafted in those seasons whose College line is a school, at
//   that school from the season they were 19 (no more than five seasons)
//   to their draft, ending on their draft-day ratings;
// - the league's college players whose classes were at school when the
//   schools arrived (its four oldest classes), their seasons before then,
//   ending on their ratings as they arrived.
// They play every season of it at their school (PlayerSchool.written): what
// each season adds to them (its ratings row, its lines, injuries, awards,
// NIL) is put on the player himself, and nothing else of his changes. Those
// four classes are made of those players only: the history makes up no one
// in them but walk-ons, who leave college when it ends.

// What a press does: plays the history's next season. Returns the plan as it
// stands after.
export type CollegeHistoryInfo = {
	// The first season it can start from, and the last it plays.
	first: number;
	to: number;
	plan?: CollegeHistoryPlan;
};

export const collegeHistoryInfo = (): CollegeHistoryInfo | undefined => {
	const draftFrom = g.get("collegeDraftFrom");
	if (
		!collegeLevelOn() ||
		g.get("college") ||
		draftFrom === undefined ||
		g.get("collegeLevelPending")
	) {
		return;
	}
	const first = g.get("startingSeason");
	const to = draftFrom - 1;
	if (first > to) {
		return;
	}
	return { first, to, plan: g.get("collegeHistory") };
};

// THE CAREERS IT WRITES. A pro's seasons: from the one he's 19 in (a
// freshman, setup.ts FRESHMAN_AGE) to his draft; one 24 or 25 at his draft
// was a fifth-year senior who sat a season (setup.ts pastCollegeAge), at
// school from five seasons before it; one older had his five seasons and
// left before his draft (overseas, the G League).
const proCareer = (
	p: Player,
	sid: number,
	to: number,
): CollegeHistoryCareer | undefined => {
	const draftYear = p.draft.year;
	const at19 = p.born.year + FRESHMAN_AGE;
	if (at19 > draftYear) {
		return;
	}
	const toDraft = draftYear - at19 <= COLLEGE_SEASONS + 1;
	const year0 = toDraft
		? Math.max(at19, draftYear - COLLEGE_SEASONS + 1)
		: at19;
	const last = toDraft ? draftYear : year0 + COLLEGE_SEASONS - 1;
	const row = p.ratings.find((r) => r.season === draftYear) ?? p.ratings[0];
	if (!row || last > to) {
		return;
	}
	return {
		pid: p.pid,
		sid,
		year0,
		last,
		target: row.season,
		...(toDraft ? { until: draftYear } : {}),
	};
};

const careersFor = async (from: number, to: number) => {
	const sids = new Set((await idb.cache.schools.getAll()).map((s) => s.sid));
	const careers: CollegeHistoryCareer[] = [];
	// The league's college players in the classes at school when the schools
	// arrived (closed classes, collegeHistoryMode.ts), wherever they are now.
	const closedFrom = to - COLLEGE_SEASONS + 2;
	for (const p of await idb.merged.players.getAll({ collegePlayers: true })) {
		const school = p.school;
		if (
			!school ||
			school.year0 < closedFrom ||
			school.year0 > to ||
			school.recruited
		) {
			continue;
		}
		const row = p.ratings.find((r) => r.season > to) ?? p.ratings.at(-1)!;
		careers.push({
			pid: p.pid,
			sid: school.from?.[0] ?? school.sid,
			year0: school.year0,
			last: to,
			target: Math.max(row.season, to + 1),
		});
	}
	// The pros drafted in its seasons (or whose classes they were, not
	// drafted) whose College line is a school of the league's.
	for (let draftYear = from; draftYear <= to; draftYear++) {
		for (const p of await idb.merged.players.getAll({ draftYear })) {
			if (p.school) {
				continue;
			}
			const sid = ownSchoolSid(p, sids);
			if (sid === undefined) {
				continue;
			}
			const career = proCareer(p, sid, to);
			if (career && career.last >= from) {
				careers.push(career);
			}
		}
	}
	return careers;
};

// HIS COPY FOR THE SEASON: the player as he was at the end of the history's
// last season (his seasons of it so far, on him), at his school or
// committed to it, his ratings path to where his career ends.
const careerView = async (
	c: CollegeHistoryCareer,
	season: number,
	first: boolean,
) => {
	const orig = await idb.league.get("players", c.pid);
	if (!orig) {
		return;
	}
	const v: Player = structuredClone(orig);
	const targetRow =
		orig.ratings.find((r) => r.season === c.target) ??
		orig.ratings.find((r) => r.season > c.target) ??
		orig.ratings.at(-1)!;
	const target: Record<string, number> = {};
	for (const [key, value] of Object.entries(targetRow)) {
		if (typeof value === "number") {
			target[key] = value;
		}
	}
	v.collegeRealTarget = { season: c.target, ratings: target };
	v.ratings = orig.ratings.filter(
		(r) => r.season < season && r.season < c.target,
	) as Player["ratings"];
	v.stats = orig.stats.filter((r) => r.season < season && isSchoolTid(r.tid));
	v.statsTids = [...new Set(v.stats.map((r) => r.tid))];
	v.injuries = orig.injuries.filter((i) => i.season < season);
	v.awards = orig.awards.filter((a) => a.season < season);
	v.injury = { type: "Healthy", gamesRemaining: 0 };
	v.retiredYear = Infinity;
	delete v.diedYear;
	delete (v as any).stay;
	delete v.recruit;
	delete (v as any).rosterOrder;
	v.ptModifier = 1;
	// His number: his last season's at school, or the one he's known by
	// (a pro's first), kept if his school has it free as a player keeps his
	// in BBGM.
	const jerseyNumber =
		v.stats.at(-1)?.jerseyNumber ??
		orig.stats.find((r) => r.jerseyNumber !== undefined)?.jerseyNumber ??
		orig.jerseyNumber;
	if (jerseyNumber !== undefined) {
		v.jerseyNumber = jerseyNumber;
	} else {
		delete v.jerseyNumber;
	}
	v.school = {
		sid: c.sid,
		year0: c.year0,
		written: true,
		...(c.until !== undefined ? { until: c.until } : {}),
		...(orig.school?.stars !== undefined ? { stars: orig.school.stars } : {}),
		...(c.nil !== undefined ? { nil: c.nil } : {}),
		paid: (orig.school?.paid ?? []).filter((row) => row.season < season),
	};
	if (v.ratings.length === 0) {
		// His first season of it: his ratings as of then (a high schooler
		// committed for next season: his freshman ones, as a recruit's are).
		v.ratings = [{ ...targetRow, season: c.target }];
		await ratingsAsOf(v, Math.max(season, c.year0));
	}
	v.tid = collegeTidOf(v, first ? season : season - 1);
	await player.updateValues(v);
	return v;
};

// What a season adds to his own record: the season's ratings row, lines,
// injuries, awards and NIL, and (a pro drafted from it) his school.
const mergeSeason = async (
	c: CollegeHistoryCareer,
	season: number,
): Promise<Player | undefined> => {
	const v = await idb.cache.players.get(c.pid);
	const orig = await idb.league.get("players", c.pid);
	if (!v || !orig) {
		return;
	}
	const bySeason = <T extends { season: number }>(
		own: T[],
		added: T[],
		keep: (row: T) => boolean,
	) => [
		...own.filter((row) => row.season < season),
		...added,
		...own.filter((row) => row.season > season || keep(row)),
	];
	orig.ratings = bySeason(
		orig.ratings,
		v.ratings.filter((r) => r.season === season && season < c.target),
		(r) => r.season === season && season >= c.target,
	) as Player["ratings"];
	orig.stats = bySeason(
		orig.stats,
		v.stats.filter((r) => r.season === season && isSchoolTid(r.tid)),
		(r) => r.season === season && !isSchoolTid(r.tid),
	);
	orig.statsTids = [...new Set([...orig.statsTids, ...v.statsTids])];
	orig.injuries = bySeason(
		orig.injuries,
		v.injuries.filter((i) => i.season === season),
		() => false,
	);
	orig.awards = bySeason(
		orig.awards,
		v.awards.filter((a) => a.season === season),
		() => false,
	);
	if (v.collegeHof !== undefined) {
		orig.collegeHof = v.collegeHof;
	}
	const paid = bySeason(
		orig.school?.paid ?? [],
		(v.school?.paid ?? []).filter((row) => row.season === season),
		() => false,
	);
	if (orig.school) {
		orig.school.paid = paid;
	} else {
		orig.school = {
			sid: c.sid,
			year0: c.year0,
			...(v.school?.stars !== undefined ? { stars: v.school.stars } : {}),
			paid,
			exit: c.until !== undefined ? "draft" : "graduated",
		};
	}
	c.nil = v.school?.nil;
	return orig;
};

// The history's school state carried from season to season (the league's
// own schools are put back after each).
const SCHOOL_KEYS = ["prestige", "prestigeHistory", "adGrades"] as const;

const schoolState = (s: School) => {
	const state: CollegeHistoryPlan["schools"][number] = {
		prestige: s.prestige,
	};
	if (s.prestigeHistory !== undefined) {
		state.prestigeHistory = s.prestigeHistory;
	}
	if (s.adGrades !== undefined) {
		state.adGrades = s.adGrades;
	}
	return state;
};

// Game state its first season starts without (the league's own season's),
// put back after with everything else. Its later seasons start from its own
// (plan.state).
const FRESH_STATE: Partial<GameAttributesLeague> = {
	collegeBracketology: undefined,
	collegeCarousel: undefined,
	collegePortalRound: undefined,
	collegeRecruitWeek: undefined,
	collegeStayOpen: undefined,
	collegeUserSids: [],
	collegeRealignment: false,
	schoolPolls: undefined,
	schoolPollBallots: undefined,
	userSid: undefined,
};

// Kept from a season of it (the rest of the game state is put back).
const KEPT = new Set<string>([
	"collegeHistory",
	"collegeHistoryCareers",
	"collegeFirstSeason",
]);

const NOT_STATE = new Set<string>([
	"get",
	"getRaw",
	"setWithoutSavingToDB",
	"lid",
]);

const snapshotState = () => {
	const state: Record<string, unknown> = {};
	for (const key of Object.keys(g)) {
		if (!NOT_STATE.has(key)) {
			state[key] = structuredClone((g as any)[key]);
		}
	}
	return state;
};

const setPhase = (phase: Phase) => {
	g.setWithoutSavingToDB("phase", phase);
};

// ONE SEASON OF IT, `season` (plan.next). `progress`: its nights played, of
// how many.
const playHistorySeason = async (
	plan: CollegeHistoryPlan,
	careers: CollegeHistoryCareer[],
	progress?: (done: number, of: number) => Promise<void>,
) => {
	const season = plan.next;
	const first = season === plan.from;
	const last = season === plan.to;

	// The league's schools, to put back.
	const ownSchools = structuredClone(await idb.cache.schools.getAll());

	g.setWithoutSavingToDB("season", season);
	setPhase(PHASE.PRESEASON);
	for (const [key, value] of Object.entries({
		...FRESH_STATE,
		...plan.state,
	})) {
		g.setWithoutSavingToDB(key as any, value as any);
	}
	await idb.cache.fill(season, { collegeHistory: true });

	// Its schools as the history left them (its first season: at each
	// program's own level, prestigeHistory, where its prestige is pulled back
	// to).
	for (const s of await idb.cache.schools.getAll()) {
		const state = plan.schools[s.sid] ?? {
			prestige: s.prestigeHistory ?? s.prestige,
			...(s.prestigeHistory !== undefined
				? { prestigeHistory: s.prestigeHistory }
				: {}),
		};
		for (const key of SCHOOL_KEYS) {
			delete s[key as "adGrades"];
		}
		Object.assign(s, state);
		delete s.recruiting;
		delete s.portal;
		await idb.cache.schools.put(s);
	}

	// Its players where they were.
	for (const p of await idb.cache.players.indexGetAll(
		"playersByTid",
		PLAYER.COLLEGE_HISTORY,
	)) {
		p.tid = collegeTidOf(p, season - 1);
		await idb.cache.players.put(p);
	}
	const playing = careers.filter(
		(c) => c.year0 <= season + 1 && c.last >= season,
	);
	const views = new Map<number, CollegeHistoryCareer>();
	for (const c of playing) {
		const v = await careerView(c, season, first);
		if (v) {
			await idb.cache.players.put(v);
			views.set(c.pid, c);
		}
	}

	if (first) {
		await firstRosters(season);
	} else {
		await collegePreseason();
	}

	setPhase(PHASE.REGULAR_SEASON);
	await startCollegeSeason();
	await playCollegeSeasonAlone(progress);
	setPhase(PHASE.PLAYOFFS);
	await finishCollegeRegularSeason();
	setPhase(PHASE.DRAFT_LOTTERY);
	await collegeSeasonEnd();
	await idb.cache.players.putAll(
		(await collegeLevelPlayers()).filter(healOverOffseason),
	);
	setPhase(PHASE.DRAFT);
	await collegeOffseasonTick();
	await collegeDeaths(season);
	for (const phase of [
		PHASE.AFTER_DRAFT,
		PHASE.RESIGN_PLAYERS,
		PHASE.FREE_AGENCY,
	]) {
		setPhase(phase);
		await collegeOffseasonTick();
	}

	// Its last season: whoever would play on (walk-ons in the classes it
	// doesn't make, transfers in the portal) leaves college.
	const left = (await collegeLevelPlayers()).filter((p) => !views.has(p.pid));
	if (last) {
		for (const p of left) {
			if (p.school && p.school.exit === undefined) {
				await leaveCollege(p, "quit", season);
			} else {
				await player.retire(p, undefined, { logRetiredEvent: false });
				await idb.cache.players.put(p);
			}
		}
	}

	// No box scores kept.
	for (const gid of Object.keys(await idb.cache.collegeGamesByKey())) {
		await idb.cache.games.delete(Number(gid));
	}

	// The careers' players: their own again, with the season on them.
	for (const c of views.values()) {
		const merged = await mergeSeason(c, season);
		if (merged) {
			await idb.cache.players.put(merged);
		}
	}

	// The history's players put away till its next season.
	if (!last) {
		for (const p of left) {
			if (isCollegeTid(p.tid)) {
				p.tid = PLAYER.COLLEGE_HISTORY;
				await idb.cache.players.put(p);
			}
		}
	}

	// Its schools' state kept for the next season, the league's put back
	// (with any number it retired).
	const schools: CollegeHistoryPlan["schools"] = {};
	const retired = new Map<number, School["retiredJerseyNumbers"]>();
	for (const s of await idb.cache.schools.getAll()) {
		schools[s.sid] = schoolState(s);
		retired.set(s.sid, s.retiredJerseyNumbers);
	}
	for (const s of ownSchools) {
		const numbers = retired.get(s.sid);
		if (numbers !== undefined) {
			s.retiredJerseyNumbers = numbers;
		}
		await idb.cache.schools.put(s);
	}
	return schools;
};

// The first season's rosters: every class made as the schools' arrival
// makes them (setup.ts genRosters), around the careers already at school.
const firstRosters = async (season: number) => {
	const schools = await idb.cache.schools.getAll();
	const taken = new Map<number, Map<number, number>>();
	for (const p of await collegeLevelPlayers()) {
		if (p.school && p.school.year0 <= season) {
			const bySid = taken.get(p.school.year0) ?? new Map<number, number>();
			bySid.set(p.school.sid, (bySid.get(p.school.sid) ?? 0) + 1);
			taken.set(p.school.year0, bySid);
		}
	}
	const players = await genRosters(schools, taken);
	for (const p of players) {
		await player.updateValues(p as Player);
		await idb.cache.players.add(p);
		catchUpFace(p, FRESHMAN_AGE);
		await idb.cache.players.put(p as Player);
	}
	await placeCollegePlayers();
	const everyone = (await collegeLevelPlayers()) as Player[];
	const stars = starsForArrivalClasses(
		everyone,
		season,
		classSizeFor(schools.length),
	);
	for (const p of everyone) {
		const s = stars.get(p.pid);
		if (s !== undefined && p.school) {
			p.school.stars = s;
			await idb.cache.players.put(p);
		}
	}
	await scoutClassesInSchool();
	await seedStartingNil();
	await putSchoolSeasonRows();
};

// PLAYS THE NEXT SEASON OF IT: starting it (from `from`) if it hasn't been.
// The league's own state is put back however it ends.
export const playCollegeHistorySeason = async (
	from: number | undefined,
	progress?: (done: number, of: number) => Promise<void>,
) => {
	const info = collegeHistoryInfo();
	if (!info) {
		throw new Error("This league has no college seasons to go back to");
	}
	let plan = info.plan;
	let careers = g.get("collegeHistoryCareers");
	if (plan && plan.next > plan.to) {
		return plan;
	}
	const today = {
		season: g.get("season"),
		phase: g.get("phase"),
	};
	// Players' values are measured against the pros' spread of ratings
	// (player.updateValues), worked out from the pros in the cache - which
	// the history's cache doesn't have. Worked out now, from the league's,
	// as they are for its college players.
	await player.updateOvrMeanStd();
	await idb.cache.flush();
	if (!plan) {
		const start = Math.max(info.first, Math.min(info.to, from ?? info.first));
		plan = { from: start, to: info.to, next: start, schools: {} };
		careers = await careersFor(start, info.to);
	}
	const state = snapshotState();
	const restoreState = () => {
		for (const key of Object.keys(g)) {
			if (!NOT_STATE.has(key) && !Object.hasOwn(state, key)) {
				delete (g as any)[key];
			}
		}
		for (const [key, value] of Object.entries(state)) {
			g.setWithoutSavingToDB(key as any, value as any);
		}
	};

	setCollegeHistorySeason({ season: plan.next, to: plan.to });
	let schools: CollegeHistoryPlan["schools"];
	try {
		schools = await playHistorySeason(plan, careers ?? [], progress);
	} catch (error) {
		// Nothing of it kept: the league as it was.
		setCollegeHistorySeason(undefined);
		restoreState();
		idb.cache.discardForRestore();
		await idb.cache.fill(today.season);
		throw error;
	}
	setCollegeHistorySeason(undefined);

	// The game state as it was, but for what the history keeps; its own
	// kept for its next season.
	const changed: Record<string, unknown> = {};
	const own: Record<string, unknown> = {};
	for (const key of new Set([
		...Object.keys(g),
		...Object.keys(state),
		...Object.keys(FRESH_STATE),
	])) {
		if (
			NOT_STATE.has(key) ||
			KEPT.has(key) ||
			key === "season" ||
			key === "phase"
		) {
			continue;
		}
		const now = (g as any)[key];
		const before = state[key];
		if (JSON.stringify(now) !== JSON.stringify(before)) {
			changed[key] = before;
			own[key] = structuredClone(now);
		} else if (Object.hasOwn(FRESH_STATE, key)) {
			own[key] = structuredClone(now);
		}
	}
	g.setWithoutSavingToDB("season", today.season);
	g.setWithoutSavingToDB("phase", today.phase);
	for (const [key, value] of Object.entries(changed)) {
		await idb.cache.gameAttributes.put({ key: key as any, value });
		g.setWithoutSavingToDB(key as any, value as any);
	}

	const done = plan.next + 1 > plan.to;
	const next: CollegeHistoryPlan = {
		...plan,
		next: plan.next + 1,
		schools,
		...(done ? {} : { state: own }),
	};
	if (done) {
		delete next.state;
	}
	const kept: Partial<GameAttributesLeague> = {
		collegeHistory: next,
		collegeHistoryCareers: done ? undefined : careers,
		collegeFirstSeason: next.from,
	};
	for (const [key, value] of Object.entries(kept)) {
		await idb.cache.gameAttributes.put({ key: key as any, value });
		g.setWithoutSavingToDB(key as any, value as any);
	}

	await idb.cache.flush();
	await idb.cache.fill(today.season);
	await gameAttributesToUI({ ...changed, ...kept } as any);
	return next;
};

// (Exported for tests.)
export const _collegeHistoryInternals = { proCareer };
