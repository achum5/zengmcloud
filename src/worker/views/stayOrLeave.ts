import { schoolTid } from "../../common/college.ts";
import { PLAYER } from "../../common/constants.ts";
import { last } from "../../common/utils.ts";
import { idb } from "../db/index.ts";
import { g } from "../util/index.ts";
import { decodeStatsRow } from "../../common/collegeBox.ts";
import {
	isReturning,
	nilBudgetOf,
	nilCommitted,
	willingAt,
} from "../core/collegeLevel/stay.ts";
import { portalOpen } from "../core/collegeLevel/portal.ts";

// The Stay or Leave page (the Retention route on a pro league's college
// level): the school you coach's returning players after the season, each
// with his NIL ask for next season and how likely he is to come back at it,
// as BBGM's re-sign screen shows a pro's mood and asking amount.

const CLASS_NEXT = ["", "Fr", "So", "Jr", "Sr"];

export const stayOrLeave = async () => {
	const season = g.get("season");
	const userSid = g.get("userSid");
	const open = g.get("collegeStayOpen") === season;
	const base = {
		college: false as const,
		collegeLevel: true as const,
		season,
		open,
		portalOpen: portalOpen(),
	};
	const school =
		userSid === undefined ? undefined : await idb.cache.schools.get(userSid);
	if (!school) {
		return { ...base, school: undefined, players: [] };
	}

	const players = open
		? (
				await idb.cache.players.indexGetAll("playersByTid", PLAYER.COLLEGE)
			).filter(
				(p) => p.school?.sid === school.sid && isReturning(p, season) && p.stay,
			)
		: [];

	const rows = [];
	for (const p of players.sort((a, b) => b.value - a.value)) {
		const stay = p.stay!;
		const ratings = last(p.ratings);
		const statsRow = await idb.cache.collegeStats.get(`${season}-${p.pid}`);
		const stats = statsRow ? decodeStatsRow(statsRow) : undefined;
		const gp = stats?.gp ?? 0;
		const per = (x: number) => (gp > 0 ? x / gp : 0);
		rows.push({
			pid: p.pid,
			firstName: p.firstName,
			lastName: p.lastName,
			pos: ratings.pos,
			skills: ratings.skills,
			injury: p.injury,
			ovr: ratings.ovr,
			pot: ratings.pot,
			// His class next season.
			year: CLASS_NEXT[season - p.school!.year0 + 2] ?? "Sr",
			gp,
			min: per(stats?.min ?? 0),
			pts: per(stats?.pts ?? 0),
			trb: per((stats?.orb ?? 0) + (stats?.drb ?? 0)),
			ast: per(stats?.ast ?? 0),
			nil: p.school!.nil,
			ask: stay.ask,
			// Chance he comes back at his ask, and at a raise.
			willing: Math.round(willingAt(stay) * 100),
			willingAt: [1, 1.25, 1.5, 2].map((x) => ({
				nil: Math.round((stay.ask * x) / 5) * 5,
				pct: Math.round(willingAt(stay, stay.ask * x) * 100),
			})),
			reasons: stay.reasons,
			declared: !!stay.declared,
			status: stay.answer ?? (stay.walk ? ("walk" as const) : undefined),
			offer: stay.offer,
		});
	}

	return {
		...base,
		school: {
			sid: school.sid,
			tid: schoolTid(school.sid),
			abbrev: school.abbrev,
			region: school.region,
			name: school.name,
			nilBudget: nilBudgetOf(school.prestige),
			nilCommitted: await nilCommitted(school.sid),
		},
		players: rows,
	};
};
