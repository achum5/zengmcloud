import { PHASE } from "../../../common/constants.ts";
import { schoolTid, sidOfTid } from "../../../common/college.ts";
import type { AdGrade, School } from "../../../common/collegeTypes.ts";
import type { CollegeCarousel, OwnerMood } from "../../../common/types.ts";
import { idb } from "../../db/index.ts";
import { g, helpers, local } from "../../util/index.ts";
import { league } from "../index.ts";
import { ownerEvaluation } from "../phase/genMessage.ts";
import { getUserSidHistory } from "./userSidHistory.ts";
import {
	getSchoolSeasons,
	getSchoolSeasonsOf,
	putSchoolSeason,
	schoolSeasonNow,
} from "./read.ts";

// THE COACHING CAROUSEL (Alex 12-06). Computer schools have no coaches, but
// the person who coaches a school is judged as BBGM judges a GM: BBGM's
// owner mood on the school's season row (teamSeason.ownerMood: wins,
// playoffs, money, each capped at 1, carried season to season), judged
// after two grace seasons, the athletic director's letter in BBGM's words
// (phase/genMessage.ts ownerEvaluation), fired at a Total of -1. What's
// changed for college is the bar: a season counts against what a program of
// the school's prestige usually does, the AD's grades (athleticDirector.ts),
// so a low-major isn't fired for missing the national tournament and a blue
// blood is. Money counts with the league's Budget on, as in BBGM.
//
// The letter comes once the national title game is played (the pro
// playoffs start), with the offers: schools with an opening this offseason
// that want him (a step up the better he's done), standing until the pro
// draft. A coach who takes one handles his new school's Stay or Leave,
// portal and signing day. A fired coach picks from the openings that would
// still take him before anything else is played, like BBGM's game over.
//
// Only with one person coaching (Alex's 12-06 card): with two or more
// there's no letter, as BBGM has no owner in multi-team mode.

// The AD's grades on BBGM's owner-mood scales. BBGM's wins are
// 0.5 * (win% - .500) and its playoffs -0.2 (missed) to +0.2 (champions);
// against what's expected the spread between programs is gone, so the
// scales are bigger, set so a coach doing what the computer would gets fired
// about as often as a BBGM GM doing what the computer would (12-season probe,
// 12-06: 4.0% of judged seasons vs BBGM's 5.4% with the Budget off, 4.5% vs
// 2.4% with it on): a win% 0.1 over what's expected is +0.125 wins; each
// point of postseason over what's expected (postseasonScore: 1 for making
// the national tournament plus 1 a round won) +0.25 playoffs, within
// +-0.25; profit over what a program its size makes, $20M a point.
export const MOOD_SCALES = {
	wins: 1.25,
	playoffs: 0.25,
	playoffsMax: 0.25,
	money: 20000,
};

// About one job in seven opens up each offseason (real D1: 50-60 of ~360),
// likelier where the AD graded the season badly.
const OPENING_RATE = 0.15;
// BBGM offers 5 teams.
const NUM_OFFERS = 5;

const noMood = (): OwnerMood => ({ money: 0, playoffs: 0, wins: 0 });

// The school the AD judges: the one school someone coaches (not in auto play,
// as BBGM's owner).
export const carouselSid = () => {
	if (
		!g.get("collegeLevel") ||
		__SPORT !== "basketball" ||
		local.autoPlayUntil
	) {
		return;
	}
	const sids = g.get("collegeUserSids") ?? [];
	return sids.length === 1 ? sids[0] : undefined;
};

// The season's change in his mood, from the AD's grade of it.
export const coachMoodDeltas = (
	grade: Pick<AdGrade, "wins" | "postseason" | "money">,
	budget: boolean,
): OwnerMood => ({
	wins: MOOD_SCALES.wins * grade.wins,
	playoffs: helpers.bound(
		MOOD_SCALES.playoffs * grade.postseason,
		-MOOD_SCALES.playoffsMax,
		MOOD_SCALES.playoffsMax,
	),
	money:
		budget && grade.money !== undefined ? grade.money / MOOD_SCALES.money : 0,
});

// Adds the season's change, capped at 1 a part (BBGM: "can't win the game by
// doing only one thing, but you can lose it by neglecting one thing").
export const capDeltas = (mood: OwnerMood, deltas: OwnerMood) => {
	const capped = { ...deltas };
	for (const key of ["money", "playoffs", "wins"] as const) {
		if (mood[key] + capped[key] > 1) {
			capped[key] = 1 - mood[key];
		}
	}
	return capped;
};

// When the AD starts judging a coach who takes over now: two seasons, as
// BBGM (three once this season's games are over).
export const gracePeriodEndFrom = () =>
	g.get("season") + (g.get("phase") >= PHASE.PLAYOFFS ? 3 : 2);

const gracePeriodEndOf = async (s: School) => {
	if (s.gracePeriodEnd === undefined) {
		// Coaching it since before the carousel: two seasons from now.
		s.gracePeriodEnd = g.get("season") + 2;
		await idb.cache.schools.put(s);
	}
	return s.gracePeriodEnd;
};

const pick = <T>(list: T[], n: number) => {
	const left = [...list];
	const out: T[] = [];
	while (out.length < n && left.length > 0) {
		const i = Math.floor(Math.random() * left.length);
		out.push(left.splice(i, 1)[0]!);
	}
	return out;
};

// This offseason's openings: the computer schools whose coach (unseen) was
// fired or moved on, the AD's worst grades likeliest.
export const openings = async (season: number) => {
	const coached = new Set(g.get("collegeUserSids") ?? []);
	const out: School[] = [];
	for (const s of await idb.cache.schools.getAll()) {
		if (coached.has(s.sid)) {
			continue;
		}
		const grade = s.adGrades?.find((row) => row.season === season)?.grade ?? 0;
		const prob = (2 * OPENING_RATE) / (1 + Math.exp(grade));
		if (Math.random() < prob) {
			out.push(s);
		}
	}
	return out;
};

// How far up the openings that want him reach: his program's prestige, and
// more the better he's done against what it expects, this season most.
export const coachStanding = (
	prestige: number,
	moodTotal: number,
	seasonTotal: number,
) => prestige + 30 * helpers.bound(moodTotal / 2 + seasonTotal, -1, 1);

// The schools offering him their job: openings near his standing, none much
// below where he is.
export const jobOffers = (
	all: School[],
	prestige: number,
	standing: number,
) => {
	const fits = all.filter(
		(s) => s.prestige >= prestige - 5 && s.prestige <= standing + 5,
	);
	return pick(fits, NUM_OFFERS).map((s) => s.sid);
};

// A fired coach's options (BBGM: "only able to secure offers from some of
// the worst teams"): openings a step down, then the smallest programs.
export const firedOffers = async (all: School[], prestige: number) => {
	const below = all.filter((s) => s.prestige <= prestige - 10);
	const sids = pick(below, NUM_OFFERS).map((s) => s.sid);
	if (sids.length < NUM_OFFERS) {
		const coached = new Set(g.get("collegeUserSids") ?? []);
		const rest = (await idb.cache.schools.getAll())
			.filter((s) => !coached.has(s.sid) && !sids.includes(s.sid))
			.sort((a, b) => a.prestige - b.prestige);
		for (const s of rest) {
			if (sids.length >= NUM_OFFERS) {
				break;
			}
			sids.push(s.sid);
		}
	}
	return sids;
};

// The national title game has been played and the AD has graded every
// program (athleticDirector.ts gradeSeasons): his mood moves, his letter,
// and the offers - or the end of the job.
export const evaluateCoach = async (season: number) => {
	const sid = carouselSid();
	if (sid === undefined) {
		return;
	}
	const done = g.get("collegeCarousel");
	if (done && done.season === season && done.sid === sid) {
		return;
	}
	const s = await idb.cache.schools.get(sid);
	const grade = s?.adGrades?.find((row) => row.season === season);
	const ts = await schoolSeasonNow(sid, season);
	if (!s || !grade || !ts) {
		return;
	}

	const deltas = coachMoodDeltas(grade, g.get("budget"));
	if (!ts.ownerMood) {
		ts.ownerMood = noMood();
	}
	const ownerMood = ts.ownerMood;
	const cappedDeltas = capDeltas(ownerMood, deltas);
	const gracePeriodEnd = await gracePeriodEndOf(s);
	const judged = season >= gracePeriodEnd;
	if (judged && !g.get("godMode")) {
		ownerMood.money += cappedDeltas.money;
		ownerMood.playoffs += cappedDeltas.playoffs;
		ownerMood.wins += cappedDeltas.wins;
		await putSchoolSeason(ts);
	}

	// His seasons here, the last 10 (BBGM's chart).
	const minSeason = Math.min(season, Math.max(gracePeriodEnd - 2, season - 9));
	const moods = (await getSchoolSeasonsOf(sid))
		.filter((row) => row.season >= minSeason && row.season <= season)
		.sort((a, b) => a.season - b.season)
		.map((row) => row.ownerMood ?? noMood());
	const currentMood = moods.at(-1) ?? noMood();

	const evaluation = ownerEvaluation(currentMood, deltas, cappedDeltas, {
		judged,
		godMode: g.get("godMode"),
		college: true,
	});
	let text = evaluation.text;

	const open = await openings(season);
	let carousel: CollegeCarousel;
	if (evaluation.fired) {
		text += `<p>I hear a few other schools are looking for a new coach. <a href="${helpers.leagueUrl(
			["new_team", "college"],
		)}">Take a look.</a> Please, go run one of those programs into the ground.</p>`;
		carousel = {
			season,
			sid,
			offers: await firedOffers(open, s.prestige),
			fired: true,
		};
	} else {
		const total = currentMood.wins + currentMood.playoffs + currentMood.money;
		const seasonTotal = deltas.wins + deltas.playoffs + deltas.money;
		const wanted =
			!g.get("godMode") &&
			Math.random() < helpers.bound(evaluation.wantedProb + seasonTotal, 0, 1);
		carousel = {
			season,
			sid,
			offers: wanted
				? jobOffers(
						open,
						s.prestige,
						coachStanding(s.prestige, total, seasonTotal),
					)
				: [],
		};
	}

	await idb.cache.messages.add({
		read: false,
		from: "The Athletic Director",
		year: season,
		text,
		subject: "Annual performance evaluation",
		tid: schoolTid(sid),
		ownerMoods: moods,
	});
	await league.setGameAttributes({ collegeCarousel: carousel });
};

// The pro draft: offers not taken are gone (BBGM's run out then too).
export const expireJobOffers = async () => {
	const carousel = g.get("collegeCarousel");
	if (carousel && !carousel.fired && carousel.offers.length > 0) {
		await league.setGameAttributes({
			collegeCarousel: { ...carousel, offers: [] },
		});
	}
};

// The school this device's user coached last, following now (undefined:
// coaching, or never coached). Following isn't quitting: it's his to go
// back to, as BBGM's spectator mode keeps the GM's team (Alex 12-08). A
// mistake in the season it was made leaves no history of its own
// (schoolRecruitAction replaces that season's row, keeping it as "left").
export const lastCoachedSid = () => {
	if (g.get("userSid") !== undefined) {
		return;
	}
	const rows = getUserSidHistory();
	for (let i = rows.length - 1; i >= 0; i--) {
		const sid = rows[i]!.sid ?? rows[i]!.left;
		if (sid !== undefined) {
			return sid;
		}
	}
};

// BBGM's Switch Team for a GM with no team and no God Mode: "Only get
// option of 5 worst" (views/newTeam.ts). The schools no one coaches with
// the worst win% this season (last season's for one that hasn't played
// yet), the smaller program first on a tie.
export const NUM_BOTTOM = 5;
export const bottomSchools = async () => {
	const season = g.get("season");
	const coached = new Set(g.get("collegeUserSids") ?? []);
	const winps = async (season2: number) => {
		const out = new Map<number, number>();
		for (const ss of await getSchoolSeasons(season2)) {
			const gp = ss.won + ss.lost;
			if (gp > 0) {
				out.set(sidOfTid(ss.tid), ss.won / gp);
			}
		}
		return out;
	};
	const now = await winps(season);
	const last = await winps(season - 1);
	const winp = (sid: number) => now.get(sid) ?? last.get(sid) ?? 0.5;
	return (await idb.cache.schools.getAll())
		.filter((s) => !coached.has(s.sid) && !s.disabled)
		.sort(
			(a, b) =>
				winp(a.sid) - winp(b.sid) || a.prestige - b.prestige || a.sid - b.sid,
		)
		.slice(0, NUM_BOTTOM)
		.map((s) => s.sid);
};

// Nothing picked on this device yet (no school coached or followed): the
// first pick is free, as a new league's team is.
export const firstPick = () =>
	g.get("userSid") === undefined &&
	g.get("followSid") === undefined &&
	getUserSidHistory().length === 0;

// Can this device's coach move to school sid (undefined: no school, just
// following one)? As in BBGM: a coach with a school moves only to an offer,
// or anywhere in God Mode; a fired one only to a school that would take him;
// one with no school (following) only to the worst few (bottomSchools), or
// back to his own (Alex 12-08: only bad schools hire you, God Mode aside).
// Following is open any time, and a coach who follows keeps his school to
// go back to (and, fired, his offers). bottom: bottomSchools(), when known.
export const coachMoveError = async (
	sid: number | undefined,
	bottom?: number[],
) => {
	if (sid === undefined) {
		return;
	}
	const userSid = g.get("userSid");
	const carousel = g.get("collegeCarousel");
	const own = userSid ?? lastCoachedSid();
	const ownCarousel =
		g.get("collegeLevel") && carousel && own !== undefined && carousel.sid === own
			? carousel
			: undefined;
	const offers = ownCarousel?.offers ?? [];
	if (ownCarousel?.fired) {
		return offers.includes(sid)
			? undefined
			: "Pick one of the schools that want you.";
	}
	if (sid === own || g.get("godMode") || offers.includes(sid) || firstPick()) {
		return;
	}
	if (userSid === undefined && (bottom ?? (await bottomSchools())).includes(sid)) {
		return;
	}
	return userSid === undefined
		? "Only the worst schools will hire you unless you enable God Mode."
		: "You can't coach a different school now unless you enable God Mode.";
};

// After a coach moves (or turns his offers down): BBGM's switchTo - both
// schools' moods start over this season, the new job's grace period, and
// the carousel done with.
// Just following now (sid undefined): nothing, his school's mood and his
// offers kept for when he's back. Back to the school he left (returning):
// as it was, no fresh start.
export const afterCoachMove = async (
	prevSid: number | undefined,
	sid: number | undefined,
	returning = false,
) => {
	if (sid === undefined) {
		return;
	}
	if (sid !== prevSid && !returning) {
		const season = g.get("season");
		for (const sid2 of [prevSid, sid]) {
			if (sid2 === undefined) {
				continue;
			}
			const ts = await schoolSeasonNow(sid2, season);
			if (ts) {
				ts.ownerMood = noMood();
				await putSchoolSeason(ts);
			}
		}
		if (sid !== undefined) {
			const s = await idb.cache.schools.get(sid);
			if (s) {
				s.gracePeriodEnd = gracePeriodEndFrom();
				await idb.cache.schools.put(s);
			}
		}
	}
	const carousel = g.get("collegeCarousel");
	if (carousel && (carousel.fired || carousel.offers.length > 0)) {
		await league.setGameAttributes({
			collegeCarousel: { ...carousel, offers: [], fired: false },
		});
	}
};

// A coached school's new season row starts with his mood so far (BBGM's
// genSeasonRow carries the user's team's).
export const carriedMood = (
	prev: { ownerMood?: OwnerMood } | undefined,
): OwnerMood => (prev?.ownerMood ? { ...prev.ownerMood } : noMood());
