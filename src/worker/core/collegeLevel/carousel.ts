import { PHASE } from "../../../common/constants.ts";
import { schoolTid, sidOfTid } from "../../../common/college.ts";
import type { AdGrade, School } from "../../../common/collegeTypes.ts";
import type { CollegeCarousel, OwnerMood } from "../../../common/types.ts";
import { realGauss } from "../../../common/random.ts";
import { idb } from "../../db/index.ts";
import { g, helpers, local } from "../../util/index.ts";
import { league } from "../index.ts";
import { ownerEvaluation } from "../phase/genMessage.ts";
import { seasonReview } from "./athleticDirector.ts";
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
// playoffs start), with every job that's opened up and how interested each
// school is in him (Alex 2026-12-23, after EA's College Football 27): a few
// would hire him today, and he can apply to others, long shots included.
// Those decide once the pro playoffs are over, each hiring him with the
// chance its interest says, and by then the sure offers are gone: that's the
// risk. A coach who takes a job handles his new school's Stay or Leave,
// portal and signing day, and his old players and recruits know him
// (coachMove.ts). A fired coach takes an offer or applies somewhere before
// anything else is played, like BBGM's game over; if nobody he applied to
// wants him, he's left with the smallest programs.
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
// Schools certain to want him that call him first.
const OFFER_RATE = 0.6;
// Jobs he can apply for in an offseason.
export const MAX_APPLICATIONS = 3;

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

// Schools hire up: one JOB_STEP (prestige) under his standing is even money
// to want him, and it falls off either side by INTEREST_SPREAD. How much
// schools the same size differ, too. (Set so a coach who does what's expected
// gets a step up about 1 offseason in 5 if he applies for 3, one with a great
// season better than even money: probe, 2026-12-23.)
const JOB_STEP = 6;
const INTEREST_SPREAD = 5;
const INTEREST_NOISE = 3;

// How interested a school is in a coach of this standing, 0 to 1: the odds
// it hires him if he applies.
export const jobInterest = (prestige: number, standing: number) =>
	helpers.bound(
		1 / (1 + Math.exp((prestige - standing + JOB_STEP) / INTEREST_SPREAD)),
		0.01,
		0.99,
	);

// The schools offering him their job without his asking: the likelier the
// more they want him, none much below where he is.
export const jobOffers = (
	list: { s: School; interest: number }[],
	prestige: number,
) =>
	pick(
		list.filter(
			({ s, interest }) =>
				s.prestige >= prestige - 5 &&
				Math.random() < OFFER_RATE * (2 * interest - 1),
		),
		NUM_OFFERS,
	).map(({ s }) => s.sid);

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
	const review = await seasonReview(sid, season);
	let text = `${review ? `<p>${review}</p>` : ""}${evaluation.text}`;

	const total = currentMood.wins + currentMood.playoffs + currentMood.money;
	const seasonTotal = deltas.wins + deltas.playoffs + deltas.money;
	const standing = coachStanding(s.prestige, total, seasonTotal);
	const open = (await openings(season)).map((s) => ({
		s,
		interest: jobInterest(s.prestige, standing + realGauss(0, INTEREST_NOISE)),
	}));
	const carousel: CollegeCarousel = {
		season,
		sid,
		offers: evaluation.fired
			? await firedOffers(
					open.map((row) => row.s),
					s.prestige,
				)
			: jobOffers(open, s.prestige),
		openings: open.map((row) => ({
			sid: row.s.sid,
			interest: Math.round(row.interest * 100) / 100,
		})),
	};
	const jobsUrl = helpers.leagueUrl(["new_team", "college"]);
	if (evaluation.fired) {
		carousel.fired = true;
		text += `<p>I hear a few other schools are looking for a new coach. <a href="${jobsUrl}">Take a look.</a> Please, go run one of those programs into the ground.</p>`;
	} else if (carousel.offers.length > 0) {
		text += `<p>I hear other schools want to hire you. <a href="${jobsUrl}">See who.</a></p>`;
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

// He applies for an opening, or takes his application back.
export const applyForJob = async (sid: number) => {
	const carousel = g.get("collegeCarousel");
	if (
		!carousel?.openings?.some((row) => row.sid === sid) ||
		carousel.sid !== g.get("userSid") ||
		g.get("phase") !== PHASE.PLAYOFFS
	) {
		return { error: "That job isn't open." };
	}
	const applied = carousel.applied ?? [];
	if (!applied.includes(sid) && applied.length >= MAX_APPLICATIONS) {
		return { error: `You can apply for ${MAX_APPLICATIONS} jobs.` };
	}
	await league.setGameAttributes({
		collegeCarousel: {
			...carousel,
			applied: applied.includes(sid)
				? applied.filter((x) => x !== sid)
				: [...applied, sid],
		},
	});
	return {};
};

// The pro playoffs are over: the openings are filled. The schools he applied
// to decide, each hiring him with the chance its interest gave him, and the
// offers he didn't take have gone to someone else. What they say comes in a
// message; the jobs he's won are his to take until the pro draft. (An offer
// and not a move made for him: the device that got here may not be his.)
export const fillOpenings = async () => {
	const carousel = g.get("collegeCarousel");
	if (!carousel?.openings) {
		return;
	}
	const applied = carousel.openings.filter((row) =>
		carousel.applied?.includes(row.sid),
	);
	const hired = applied.filter((row) => Math.random() < row.interest);
	const s = await idb.cache.schools.get(carousel.sid);
	const next: CollegeCarousel = {
		season: carousel.season,
		sid: carousel.sid,
		offers: hired.map((row) => row.sid),
	};
	if (carousel.fired) {
		next.fired = true;
		if (hired.length === 0 && applied.length > 0) {
			next.offers = await firedOffers([], s?.prestige ?? 0);
		} else if (applied.length === 0) {
			// (Still to answer for himself: BBGM's game over waits.)
			next.offers = carousel.offers;
		}
	}
	await league.setGameAttributes({ collegeCarousel: next });

	if (applied.length > 0) {
		const names = new Map(
			(await idb.cache.schools.getAll()).map((s) => [s.sid, s.region]),
		);
		const list = (rows: { sid: number }[], word: string) => {
			const all = rows.map((row) => names.get(row.sid)!);
			return all.length > 1
				? `${all.slice(0, -1).join(", ")} ${word} ${all.at(-1)}`
				: all[0];
		};
		const url = helpers.leagueUrl(["new_team", "college"]);
		const lost = applied.filter((row) => !hired.includes(row));
		await idb.cache.messages.add({
			read: false,
			from: "Your agent",
			year: carousel.season,
			subject: hired.length > 0 ? "You got the job" : "You didn't get the job",
			text: [
				hired.length > 1
					? `<p>${list(hired, "and")} want you as their next head coach. <a href="${url}">Pick one</a> before the draft.</p>`
					: hired.length === 1
						? `<p>${list(hired, "and")} wants you as its next head coach. <a href="${url}">Accept the job</a> before the draft.</p>`
						: "",
				lost.length > 0
					? `<p>${list(lost, "and")} hired someone else.</p>`
					: "",
				next.fired && hired.length === 0
					? `<p>I could still get you a job at <a href="${url}">one of the smallest programs in the country</a>.</p>`
					: "",
			].join(""),
			tid: schoolTid(carousel.sid),
		});
	}
};

// The pro draft: the jobs he won and didn't take are gone (BBGM's run out
// then too).
export const expireJobOffers = async () => {
	const carousel = g.get("collegeCarousel");
	if (
		carousel &&
		!carousel.fired &&
		(carousel.offers.length > 0 || carousel.openings)
	) {
		await league.setGameAttributes({
			collegeCarousel: {
				season: carousel.season,
				sid: carousel.sid,
				offers: [],
			},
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
		g.get("collegeLevel") &&
		carousel &&
		own !== undefined &&
		carousel.sid === own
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
	if (
		userSid === undefined &&
		(bottom ?? (await bottomSchools())).includes(sid)
	) {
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
	if (carousel) {
		await league.setGameAttributes({
			collegeCarousel: {
				season: carousel.season,
				sid: carousel.sid,
				offers: [],
			},
		});
	}
};

// A coached school's new season row starts with his mood so far (BBGM's
// genSeasonRow carries the user's team's).
export const carriedMood = (
	prev: { ownerMood?: OwnerMood } | undefined,
): OwnerMood => (prev?.ownerMood ? { ...prev.ownerMood } : noMood());
