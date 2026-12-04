import { homeState, schoolTid, scoutedRange } from "../../common/college.ts";
import {
	RECRUIT_WANTS,
	type RecruitPriority,
	type RecruitPromise,
	type RecruitWant,
} from "../../common/collegeTypes.ts";
import { last } from "../../common/utils.ts";
import { idb } from "../db/index.ts";
import { g } from "../util/index.ts";
import {
	classNilBudget,
	getRecruits,
	interestIn,
	LAST_WEEK,
	loadSchoolCtxs,
	MAX_TARGETS,
	nilPledged,
	scoutProgress,
	shownFuzz,
	visitsUsed,
	VISITS_PER_CLASS,
} from "../core/collegeLevel/recruiting.ts";

// The Recruiting page on a pro league's college level: this season's high
// school class as the school you coach sees it (ratings as sharp as your
// scouting), your target list, and the week's news.

const WANT_LABELS: Record<RecruitWant, string> = {
	prestige: "Prestige",
	winning: "Winning",
	home: "Close to home",
	playingTime: "Playing time",
	nil: "NIL",
};

export const schoolRecruiting = async () => {
	const season = g.get("season");
	const userSid = g.get("userSid");
	const week = g.get("collegeRecruitWeek");
	const schoolInfoCache = g.get("schoolInfoCache");
	const coachedSids = new Set(g.get("collegeUserSids") ?? []);

	const schoolsList = schoolInfoCache
		.map((s, sid) => ({
			sid,
			name: `${s.region} ${s.name}`,
			taken: coachedSids.has(sid) && sid !== userSid,
		}))
		.sort((a, b) => a.name.localeCompare(b.name));

	const base = {
		college: false as const,
		collegeLevel: true as const,
		season,
		week,
		lastWeek: LAST_WEEK,
		userSid,
		schoolsList,
		maxTargets: MAX_TARGETS,
	};

	const recruitsRaw = await getRecruits(season);
	const school =
		userSid === undefined ? undefined : await idb.cache.schools.get(userSid);
	const { ctxs } = await loadSchoolCtxs();
	const ctx = userSid === undefined ? undefined : ctxs.get(userSid);
	const rs =
		school?.recruiting?.season === season ? school.recruiting : undefined;
	const priorityOf = new Map<number, RecruitPriority>(
		(rs?.targets ?? []).map((t) => [t.pid, t.priority]),
	);
	const abbrevOf = (sid: number) => schoolInfoCache[sid]?.abbrev ?? "";
	const wk = week ?? LAST_WEEK;

	const recruits = recruitsRaw
		.map((p) => {
			const rec = p.recruit!;
			const ratings = last(p.ratings);
			const progress = scoutProgress(rec, userSid);
			const fuzz = shownFuzz(rec, userSid);
			const standings = rec.suitors
				.map((x) => ({
					sid: x.sid,
					interest: interestIn(rec, x, wk, ctxs.get(x.sid)),
				}))
				.sort((a, b) => b.interest - a.interest);
			const mineIndex =
				userSid === undefined
					? -1
					: standings.findIndex((x) => x.sid === userSid);
			const c = userSid === undefined ? undefined : rec.coached?.[userSid];
			const wants = [...RECRUIT_WANTS]
				.sort((a, b) => rec.wants[b] - rec.wants[a])
				.slice(0, 2)
				.map((key) => WANT_LABELS[key]);
			return {
				pid: p.pid,
				firstName: p.firstName,
				lastName: p.lastName,
				age: season - p.born.year,
				hgt: p.hgt,
				bornLoc: p.born.loc,
				state: homeState(p.born.loc),
				pos: ratings.pos,
				skills: progress >= 0.5 ? ratings.skills : [],
				ovr: scoutedRange(ratings.ovr, fuzz, progress),
				pot: scoutedRange(ratings.pot, fuzz, progress),
				scouted: Math.round(progress * 100),
				rank: rec.rank,
				stars: rec.stars,
				wants,
				// His NIL ask as a range, as schools hear it.
				askRange: [
					Math.round((rec.ask * 0.8) / 5) * 5,
					Math.round((rec.ask * 1.2) / 5) * 5,
				] as [number, number],
				// Your place among the schools after him (1 = leading).
				place: mineIndex >= 0 ? mineIndex + 1 : undefined,
				suitors: standings.length,
				leaders: standings.slice(0, 3).map((x) => ({
					tid: schoolTid(x.sid),
					abbrev: abbrevOf(x.sid),
				})),
				committed:
					rec.committed === undefined
						? undefined
						: {
								tid: schoolTid(rec.committed),
								abbrev: abbrevOf(rec.committed),
							},
				committedToYou:
					rec.committed !== undefined && rec.committed === userSid,
				priority: priorityOf.get(p.pid),
				offer: c?.offer,
				promise: c?.promise as RecruitPromise | undefined,
				visitWeek: c?.visitWeek,
			};
		})
		.sort((a, b) => a.rank - b.rank);

	const schoolOut =
		school && ctx
			? {
					sid: school.sid,
					tid: schoolTid(school.sid),
					abbrev: school.abbrev,
					region: school.region,
					name: school.name,
					prestige: Math.round(school.prestige),
					open: ctx.open,
					commits: recruits.filter((r) => r.committedToYou).length,
					nilBudget: classNilBudget(school.prestige),
					nilPledged: nilPledged(recruitsRaw, school.sid),
					visitsUsed: visitsUsed(recruitsRaw, school.sid),
					visitsMax: VISITS_PER_CLASS,
					auto: !!school.recruiting?.auto,
					digest: school.recruiting?.digest ?? [],
				}
			: undefined;

	return {
		...base,
		school: schoolOut,
		recruits,
	};
};
