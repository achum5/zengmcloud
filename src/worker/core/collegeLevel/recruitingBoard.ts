import {
	classPoints,
	homeState,
	posGroup,
	schoolTid,
} from "../../../common/college.ts";
import { getCollegeLine } from "./read.ts";

import {
	RECRUIT_WANTS,
	type Recruit,
	type RecruitPriority,
	type RecruitSuitor,
	type RecruitWant,
} from "../../../common/collegeTypes.ts";
import { last } from "../../../common/utils.ts";
import type { MoodTrait, Player } from "../../../common/types.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import { player } from "../index.ts";
import { shownSchoolSid } from "./shownSchool.ts";
import {
	getPortal,
	PORTAL_LAST_WEEK,
	PORTAL_ROUNDS,
	portalOpen,
	portalWeek,
	WEEKS_PER_ROUND,
} from "./portal.ts";
import { nilBudgetOf, nilCommitted } from "./stay.ts";
import { adMove } from "./athleticDirector.ts";
import { draftProjections } from "./draftProjection.ts";
import {
	classNilBudget,
	commitCounts,
	cpuTakerOf,
	EFFORT_PER_WEEK,
	fitFor,
	getRecruits,
	askAt,
	interestIn,
	interestParts,
	type InterestPart,
	landingOdds,
	LAST_WEEK,
	loadSchoolCtxs,
	MAX_EFFORT_PER_TARGET,
	MAX_TARGETS,
	nilPledged,
	scoutProgress,
	takersOf,
	visitsUsed,
	VISITS_PER_CLASS,
} from "./recruiting.ts";

// The recruiting board on a pro league's college level: this season's high
// school class (or, in the offseason, the transfer portal) as the school you
// coach sees it - ratings as sharp as your scouting - each with his mood
// about your school, his NIL ask, and your moves. What BBGM's Free Agents
// page (views/freeAgents.ts, its college page) and a recruit's player page
// show, as player.moodInfos and the contract options are for a pro.

const WANT_LABELS: Record<RecruitWant, string> = {
	prestige: "Prestige",
	winning: "Winning",
	home: "Close to home",
	playingTime: "Playing time",
	nil: "NIL",
};

// His wants as BBGM's mood traits: fame (a big stage, minutes), loyalty
// (home), money (NIL), winning.
const WANT_TRAITS: Record<RecruitWant, MoodTrait> = {
	prestige: "F",
	winning: "W",
	home: "L",
	playingTime: "F",
	nil: "$",
};

// Each part of his interest as a mood line, like BBGM's mood reasons.
const PART_TEXT: Record<InterestPart, [string, string | undefined]> = {
	prestige: ["Likes the program's prestige", "Wants a bigger program"],
	winning: ["Likes how the team wins", "Unhappy with the team's record"],
	home: ["Close to home", undefined],
	playingTime: ["Sees playing time here", undefined],
	feel: ["Likes the campus", "Not sold on the campus"],
	effort: ["Likes how hard you've recruited him", undefined],
	nil: ["Likes the NIL offer", undefined],
	visit: ["Enjoyed his official visit", undefined],
	knows: ["Knows you from your last school", undefined],
	committed: ["Committed", undefined],
};

// Interest points per mood point.
const MOOD_SCALE = 4;

const CLASS_NEXT = ["", "Fr", "So", "Jr", "Sr"];

// onlyPid: just that player's row (his player page), with the school's
// numbers from the whole board. teamSid: one school's recruiting (its team
// pages' Recruiting link): the players it's after, its place for each and
// its commits, read only unless it's the school you coach. Ratings are
// always as sharp as your own scouting.
export const recruitingBoard = async (onlyPid?: number, teamSid?: number) => {
	const season = g.get("season");
	const userSid = g.get("userSid");
	// The school whose board this is: yours, unless another is asked for.
	const forSid = teamSid ?? userSid;
	// Your own board: your list, offers, his mood about you, your shot.
	const coach = userSid !== undefined && forSid === userSid;
	// The offseason: the transfer portal instead of the high school class.
	const portal = portalOpen();
	const week = portal ? portalWeek() : g.get("collegeRecruitWeek");
	const schoolInfoCache = g.get("schoolInfoCache");

	const base = {
		season,
		week,
		lastWeek: portal ? PORTAL_LAST_WEEK : LAST_WEEK,
		portal: portal
			? {
					round: g.get("collegePortalRound") ?? 0,
					rounds: PORTAL_ROUNDS,
					weeksPerRound: WEEKS_PER_ROUND,
				}
			: undefined,
		userSid,
		maxTargets: MAX_TARGETS,
	};

	const recruitsRaw = portal ? await getPortal() : await getRecruits(season);
	const school = coach ? await idb.cache.schools.get(userSid) : undefined;
	const { ctxs } = await loadSchoolCtxs(portal);
	const ctx = coach ? ctxs.get(userSid) : undefined;
	// His ask as this device sees it, on every page that shows it (your
	// Recruiting page, any school's, his own page): what he asks of the
	// school it coaches, or follows, as BBGM's Free Agents page and player
	// page both show a free agent's ask of your team. (Before 2026-12-09 a
	// school's page showed what he'd ask of that school, his page what he'd
	// ask of yours.)
	const askSid = shownSchoolSid();
	const askCtx = askSid === undefined ? undefined : ctxs.get(askSid);
	const rs = portal
		? school?.portal?.season === recruitsRaw[0]?.recruit?.season
			? school?.portal
			: undefined
		: school?.recruiting?.season === season
			? school.recruiting
			: undefined;
	const priorityOf = new Map<number, RecruitPriority>(
		(rs?.targets ?? []).map((t) => [t.pid, t.priority]),
	);
	const abbrevOf = (sid: number) => schoolInfoCache[sid]?.abbrev ?? "";
	const lastWeek = portal ? PORTAL_LAST_WEEK : LAST_WEEK;
	const wk = week ?? lastWeek;
	// Where each will end up, by the rules he goes by (landingOdds).
	const commits = commitCounts(recruitsRaw);
	// (Computer schools hold spots for better players: cpuRecruiting.ts.)
	const cpuTake = cpuTakerOf(recruitsRaw, ctxs, wk, lastWeek);
	const oddsAt = (
		rec: Recruit,
		suitors: RecruitSuitor[],
		atWeek = wk,
		interestAt?: (r: Recruit, x: RecruitSuitor, w: number) => number,
	) =>
		landingOdds({
			rec,
			suitors,
			week: atWeek,
			lastWeek,
			stepWeeks: portal ? WEEKS_PER_ROUND : 1,
			ctxs,
			commits,
			interestAt,
			cpuTake,
		});
	const userTid = userSid === undefined ? -1 : schoolTid(userSid);

	// Another school's board: only the players it's after.
	const shown = recruitsRaw.filter(
		(p) =>
			(onlyPid === undefined || p.pid === onlyPid) &&
			(coach ||
				teamSid === undefined ||
				p.recruit!.committed === teamSid ||
				p.recruit!.suitors.some((x) => x.sid === teamSid)),
	);

	// Each one's projected draft year, when a mock has him.
	const projections = await draftProjections(shown);

	// His ratings the way his player page shows them: through player.format,
	// as well as your school has scouted him (asScoutedBy) and through BBGM's
	// fuzz (none in a shared league or God Mode) and coarse ratings.
	const shownRatings = new Map(
		(
			await player.formatAll(shown as Player[], {
				attrs: ["pid"],
				ratings: ["ovr", "pot", "skills", "pos"],
				fuzz: true,
			})
		).map((pf) => [pf.pid, last(pf.ratings)]),
	);

	// Your list's priorities, for what a week of your recruiting gives each.
	const listShares = (rs?.targets ?? []).reduce((a, t) => a + t.priority, 0);

	const recruits = [];
	for (const p of shown) {
		const rec = p.recruit!;
		const ratings = last(p.ratings);
		const progress = scoutProgress(rec, userSid);
		const shownRow = shownRatings.get(p.pid);
		const state = homeState(p.born.loc);
		// Every school after him, likeliest first, with its odds of landing
		// him.
		const odds = oddsAt(rec, rec.suitors);
		const takers = takersOf(rec, rec.suitors, ctxs, commits, cpuTake);
		const standings = rec.suitors
			.map((x) => {
				const visitWeek = rec.coached?.[x.sid]?.visitWeek;
				return {
					sid: x.sid,
					interest: interestIn(rec, x, wk, ctxs.get(x.sid)),
					odds: odds.get(x.sid) ?? 0,
					// Had him on an official visit.
					visit: !!x.visit || (visitWeek !== undefined && visitWeek <= wk),
				};
			})
			.sort((a, b) => b.odds - a.odds || b.interest - a.interest);
		const placeIndex =
			forSid === undefined ? -1 : standings.findIndex((x) => x.sid === forSid);
		const mySuitor =
			userSid === undefined
				? undefined
				: rec.suitors.find((x) => x.sid === userSid);
		const schools = standings.map((x) => ({
			tid: schoolTid(x.sid),
			abbrev: abbrevOf(x.sid),
			pct: Math.round(100 * x.odds),
			// Every scholarship taken: he can't sign there.
			full: takers.size > 0 && !takers.has(x.sid),
			name: `${schoolInfoCache[x.sid]?.region ?? ""} ${schoolInfoCache[x.sid]?.name ?? ""}`.trim(),
			visit: x.visit,
			you: x.sid === userSid,
		}));
		const c = coach ? rec.coached?.[userSid] : undefined;
		// His ask: what a program the size of yours pays him (askSid).
		const ask = askCtx
			? askAt(rec, askCtx.prestige)
			: Math.round(rec.ask / 5) * 5;
		const topWants = [...RECRUIT_WANTS]
			.sort((a, b) => rec.wants[b] - rec.wants[a])
			.slice(0, 2);

		// His mood about your school: what his interest in you is made of,
		// and his odds of picking you.
		let mood;
		// Your shot at him: your odds when he decides if you go after him -
		// at his priority on your list (High if he isn't on it), with your
		// offer or one at his ask - or, committed, of flipping (or keeping)
		// him by the last week.
		let shot: number | undefined;
		// You among the schools after him (as one, if you aren't yet).
		const meAsSuitor =
			ctx && userSid !== undefined
				? (mySuitor ?? {
						sid: userSid,
						fit: fitFor(rec.wants, state, ratings.ovr, ctx),
						rate: 1,
					})
				: undefined;
		const withMe =
			meAsSuitor && !mySuitor ? [...rec.suitors, meAsSuitor] : rec.suitors;
		if (ctx && userSid !== undefined && meAsSuitor && week !== undefined) {
			const priority = priorityOf.get(p.pid);
			const perWeek = Math.min(
				MAX_EFFORT_PER_TARGET,
				(EFFORT_PER_WEEK * (priority ?? 3)) /
					Math.max(1, listShares + (priority === undefined ? 3 : 0)),
			);
			// Not committed: when he decides. Committed: till the last week,
			// for the chance you flip him (or keep him).
			const atWeek = rec.committed === undefined ? Math.max(wk, rec.ready) : wk;
			const entry = c ?? { effort: 0, scout: 0 };
			const planned = (r: Recruit, w: number): Recruit => ({
				...r,
				coached: {
					...r.coached,
					[userSid]: {
						...entry,
						effort: entry.effort + perWeek * Math.max(0, w - wk),
						offer: entry.offer ?? ask,
					},
				},
			});
			shot =
				oddsAt(rec, withMe, atWeek, (r, x, w) =>
					x.sid === userSid
						? interestIn(planned(r, w), x, w, ctx)
						: interestIn(r, x, w, ctxs.get(x.sid)),
				).get(userSid) ?? 0;
		}

		let offerOdds: { nil: number; pct: number }[] = [];
		if (ctx && userSid !== undefined) {
			const parts = interestParts(rec, mySuitor, wk, ctx, ratings.ovr, state);
			const custom = [];
			for (const part of parts) {
				const amount = Math.round(part.amount / MOOD_SCALE);
				const text = PART_TEXT[part.key][amount >= 0 ? 0 : 1];
				if (amount !== 0 && text) {
					custom.push({ text, amount });
				}
			}
			mood = {
				user: {
					components: {
						marketSize: 0,
						facilities: 0,
						teamPerformance: 0,
						hype: 0,
						loyalty: 0,
						trades: 0,
						playingTime: 0,
						rookieContract: 0,
						difficulty: 0,
						relatives: 0,
						custom,
					},
					probWilling: oddsAt(rec, withMe).get(userSid) ?? 0,
					traits: (["F", "L", "$", "W"] as MoodTrait[]).filter((trait) =>
						topWants.some((key) => WANT_TRAITS[key] === trait),
					),
					willing: true,
				},
			};
			// The negotiation window's offers: his odds at each.
			if (mySuitor) {
				// (A small ask rounds the same: each amount once.)
				const amounts = [
					...new Set(
						[0.5, 0.75, 1, 1.25].map((x) => Math.round((ask * x) / 5) * 5),
					),
				];
				offerOdds = amounts.map((nil) => {
					const entry = c ?? { effort: 0, scout: 0 };
					const recAt = {
						...rec,
						coached: { ...rec.coached, [userSid]: { ...entry, offer: nil } },
					};
					return {
						nil,
						pct: Math.round(
							(oddsAt(recAt, rec.suitors).get(userSid) ?? 0) * 100,
						),
					};
				});
			}
		}

		let stats;
		if (portal) {
			const row = await getCollegeLine(p.pid, season);
			const line = row ? row : undefined;
			const gp = line?.gp ?? 0;
			const per = (x: number) => (gp > 0 ? x / gp : 0);
			stats = {
				min: per(line?.min ?? 0),
				pts: per(line?.pts ?? 0),
				trb: per((line?.orb ?? 0) + (line?.drb ?? 0)),
				ast: per(line?.ast ?? 0),
				per: line?.per ?? 0,
			};
		}

		recruits.push({
			pid: p.pid,
			tid: userTid,
			name: `${p.firstName} ${p.lastName}`,
			firstName: p.firstName,
			lastName: p.lastName,
			age: season - p.born.year,
			hgt: p.hgt,
			bornLoc: p.born.loc,
			state,
			face: p.face,
			imgURL: p.imgURL,
			injury: p.injury,
			watch: p.watch,
			ratings: {
				pos: ratings.pos,
				skills: progress >= 0.5 ? (shownRow?.skills ?? ratings.skills) : [],
				// As sharp as you've scouted him, the same as on his page.
				ovr: shownRow?.ovr ?? ratings.ovr,
				pot: shownRow?.pot ?? ratings.pot,
			},
			scouted: Math.round(progress * 100),
			rank: rec.rank,
			stars: rec.stars,
			wants: topWants.map((key) => WANT_LABELS[key]),
			ask,
			mood,
			offerOdds,
			// The school's place among the schools after him (1 = leading).
			place: placeIndex >= 0 ? placeIndex + 1 : undefined,
			suitors: standings.length,
			schools,
			shot: shot === undefined ? undefined : Math.round(shot * 100),
			// The week he's ready to commit (a portal week in the offseason).
			ready: rec.ready,
			committed:
				rec.committed === undefined
					? undefined
					: {
							tid: schoolTid(rec.committed),
							abbrev: abbrevOf(rec.committed),
						},
			// (To the school whose board this is.)
			committedToYou: rec.committed !== undefined && rec.committed === forSid,
			priority: priorityOf.get(p.pid),
			// A transfer: the school he's leaving, his class next season, and
			// last season's stats.
			transfer: rec.transfer
				? {
						tid: schoolTid(rec.transfer.fromSid),
						abbrev: abbrevOf(rec.transfer.fromSid),
						year:
							CLASS_NEXT[
								Math.min(4, season - (p.school?.year0 ?? season) + 2)
							] ?? "Sr",
					}
				: undefined,
			stats,
			draft: projections.get(p.pid),
			offer: c?.offer,
			visitWeek: c?.visitWeek,
		});
	}
	recruits.sort((a, b) => a.rank - b.rank);

	// The school's class's national rank (Class Rankings), by its commits
	// so far.
	let classRank;
	if (!portal && forSid !== undefined) {
		const starsBySid = new Map<number, number[]>();
		for (const p of recruitsRaw) {
			const sid = p.recruit!.committed;
			if (sid !== undefined) {
				starsBySid.set(sid, [...(starsBySid.get(sid) ?? []), p.recruit!.stars]);
			}
		}
		const mine = starsBySid.get(forSid);
		if (mine) {
			const myPoints = classPoints(mine);
			classRank =
				1 +
				[...starsBySid.values()].filter((x) => classPoints(x) > myPoints)
					.length;
		}
	}

	// Who the coach has for next season, by where they play: the players due
	// back and his commits. What the board's needs are read from.
	const nextSeason = [];
	if (school && ctx && onlyPid === undefined) {
		const have: { p: Player; commit: boolean }[] = [];
		for (const pid of ctx.returningPids ?? []) {
			const p = await idb.cache.players.get(pid);
			// (A transfer who's committed is in both.)
			if (p && p.recruit?.committed !== userSid) {
				have.push({ p, commit: false });
			}
		}
		for (const p of recruitsRaw) {
			if (p.recruit!.committed === userSid) {
				have.push({ p, commit: true });
			}
		}
		for (const { p, commit } of have) {
			const pos = last(p.ratings).pos;
			nextSeason.push({
				pid: p.pid,
				lastName: p.lastName,
				group: posGroup(pos),
				commit,
			});
		}
	}

	const schoolOut =
		school && ctx
			? {
					sid: school.sid,
					tid: schoolTid(school.sid),
					abbrev: school.abbrev,
					region: school.region,
					name: school.name,
					prestige: Math.round(school.prestige),
					state: ctx.state,
					open: ctx.open,
					commits: recruitsRaw.filter((p) => p.recruit!.committed === userSid)
						.length,
					classRank,
					nilBudget: portal ? nilBudgetOf(school) : classNilBudget(school),
					adMove: Math.round(adMove(school) * 100),
					nilPledged: portal
						? await nilCommitted(school.sid)
						: nilPledged(recruitsRaw, school.sid),
					visitsUsed: visitsUsed(recruitsRaw, school.sid),
					visitsMax: VISITS_PER_CLASS,
					auto: !!school.recruiting?.auto,
					digest: (portal ? rs?.digest : school.recruiting?.digest) ?? [],
					colors: school.colors,
					nextSeason,
				}
			: undefined;

	// The school whose board this is, yours or not.
	const info = forSid === undefined ? undefined : schoolInfoCache[forSid];
	const team =
		forSid !== undefined && info
			? {
					tid: schoolTid(forSid),
					abbrev: info.abbrev,
					region: info.region,
					name: info.name,
					commits: recruitsRaw.filter((p) => p.recruit!.committed === forSid)
						.length,
					classRank,
				}
			: undefined;

	return {
		...base,
		school: schoolOut,
		team,
		recruits,
		listCount: rs?.targets.length ?? 0,
		// Everyone in the class (or the portal), not just those shown.
		classSize: recruitsRaw.length,
	};
};

export type RecruitingBoard = Awaited<ReturnType<typeof recruitingBoard>>;
