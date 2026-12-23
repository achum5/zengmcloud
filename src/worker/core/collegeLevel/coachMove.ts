import { PHASE } from "../../../common/constants.ts";
import { homeState } from "../../../common/college.ts";
import { last } from "../../../common/utils.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import {
	getRecruits,
	KNOWS_COACH,
	LAST_WEEK,
	loadSchoolCtxs,
	logRecruitMove,
	MAX_TARGETS,
	newSuitor,
} from "./recruiting.ts";
import { closeStayFor } from "./stay.ts";

// A COACH'S PEOPLE FOLLOW HIM (Alex 2026-12-23: college coaching fleshed
// out). When a coach takes another job before signing day, the players and
// recruits he had know him: some of his commits reopen their recruitments,
// and every recruit he worked on hears from his new school, the work he put
// in still his. His old school's players are likelier to leave (stay.ts), and
// the ones who enter the portal have his new school after them too
// (portal.ts). All through what recruiting already runs on: a suitor's
// interest, with what knowing the coach is worth added (KNOWS_COACH). His
// old players and recruits still have to be offered, and can pick elsewhere.

// Commits who look around again once the coach they picked is gone.
const REOPEN_CHANCE = 0.5;

export const bringPlayersAlong = async (fromSid: number, sid: number) => {
	// After the season and before signing day (the draft), when the
	// carousel turns; any other move is God Mode's.
	const phase = g.get("phase");
	if (phase !== PHASE.PLAYOFFS && phase !== PHASE.DRAFT_LOTTERY) {
		return;
	}
	const season = g.get("season");
	const school = await idb.cache.schools.get(sid);
	if (!school) {
		return;
	}
	school.coachFrom = { season, sid: fromSid };
	await idb.cache.schools.put(school);

	await closeStayFor(fromSid);

	if (g.get("collegeRecruitWeek") === undefined) {
		return;
	}
	const ctx = (await loadSchoolCtxs()).ctxs.get(sid)!;
	const known = (await getRecruits(season))
		.filter((p) => {
			const rec = p.recruit!;
			const c = rec.coached?.[fromSid];
			return (
				rec.committed === fromSid ||
				(rec.committed === undefined &&
					!!c &&
					(c.effort > 0 || c.offer !== undefined))
			);
		})
		.sort((a, b) => a.recruit!.rank - b.recruit!.rank);
	for (const p of known) {
		const rec = p.recruit!;
		if (rec.committed === fromSid) {
			if (Math.random() >= REOPEN_CHANCE) {
				continue;
			}
			delete rec.committed;
			logRecruitMove(rec, { week: LAST_WEEK, type: "decommit", sid: fromSid });
		}
		let suitor = rec.suitors.find((x) => x.sid === sid);
		if (!suitor) {
			suitor = newSuitor(
				sid,
				rec.wants,
				homeState(p.born.loc),
				last(p.ratings).ovr,
				ctx,
			);
			rec.suitors.push(suitor);
		}
		suitor.knows = KNOWS_COACH;
		const before = rec.coached?.[fromSid];
		const now = rec.coached?.[sid];
		rec.coached = {
			...rec.coached,
			[sid]: {
				...now,
				effort: Math.max(before?.effort ?? 0, now?.effort ?? 0),
				scout: Math.max(before?.scout ?? 0, now?.scout ?? 0),
			},
		};
		await idb.cache.players.put(p);
		const list = school.recruiting;
		if (
			list?.season === season &&
			list.targets.length < MAX_TARGETS &&
			!list.targets.some((row) => row.pid === p.pid)
		) {
			list.targets.push({ pid: p.pid, priority: 2 });
		}
	}
	await idb.cache.schools.put(school);
};
