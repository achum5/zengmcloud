import { PLAYER } from "../../../common/constants.ts";
import type { School } from "../../../common/collegeTypes.ts";
import type { Player } from "../../../common/types.ts";
import {
	sanitizeRotation,
	type TeamRotation,
} from "../../../common/rotation.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import { forgetSchoolAhead } from "./helper.ts";

// A college game's halves (COLLEGE_RULES in sim.ts), which a rotation plan
// is drawn in.
export const COLLEGE_NUM_PERIODS = 2;
export const COLLEGE_PERIOD_LENGTH = 20;

// YOUR LINEUP (Alex 12-05, stage 11 card): the coach of a school sets its
// lineup on its roster page like BBGM's - drag players between the starting
// five and the bench, set playing time, or keep it auto sorted - so keeping
// the promises he made recruits is his call. Kept on the school (lineup,
// playingTime), never on the players, so nothing follows a player to the
// pros or to another school. Computer schools play their best first.

const coached = (s: School | undefined) =>
	!!s &&
	(g.get("collegeUserSids") ?? []).includes(s.sid) &&
	!s.recruiting?.auto;

// The school's players in the order the sim takes them: best first, unless
// its coach set the lineup himself (players new since then go to the end of
// the bench, best first).
export const lineupOrder = <T extends Pick<Player, "pid" | "value">>(
	players: T[],
	school: School | undefined,
): T[] => {
	const byValue = [...players].sort((a, b) => b.value - a.value);
	if (!coached(school) || !school!.lineup) {
		return byValue;
	}
	const at = new Map(school!.lineup.map((pid, i) => [pid, i]));
	return byValue
		.map((p, i) => ({ p, key: at.get(p.pid) ?? 1000 + i }))
		.sort((a, b) => a.key - b.key)
		.map(({ p }) => p);
};

// His playing time setting (BBGM's ptModifier), 1 unless his coach set it.
export const playingTimeOf = (school: School | undefined, pid: number) =>
	coached(school) ? (school!.playingTime?.[pid] ?? 1) : 1;

// His rotation plan (BBGM's Rotation page, when the league runs rotation
// plans), only while he coaches it: a computer school's coach handles it.
export const rotationOf = (school: School | undefined) =>
	coached(school) ? school!.rotation : undefined;

// The school whose lineup this device's user may change.
const ownSchool = async (sid: number) => {
	const s = await idb.cache.schools.get(sid);
	if (!s || g.get("userSid") !== sid || !coached(s)) {
		throw new Error("Not your school");
	}
	return s;
};

const schoolPlayers = async (sid: number) =>
	(await idb.cache.players.indexGetAll("playersByTid", PLAYER.COLLEGE)).filter(
		(p) => p.school?.sid === sid && p.school.year0 <= g.get("season"),
	);

// The roster page's buttons, for a school.
export type SchoolLineupAction =
	| { type: "order"; pids: number[] }
	| { type: "autoSort"; sid: number }
	| { type: "keepSorted"; sid: number; keepSorted: boolean }
	| { type: "playingTime"; pid: number; ptModifier: number }
	| { type: "resetPlayingTime"; sid: number }
	| { type: "rotation"; sid: number; rotation: TeamRotation };

export const schoolLineupAction = async (action: SchoolLineupAction) => {
	if (action.type === "order" || action.type === "playingTime") {
		const pid = action.type === "order" ? action.pids[0] : action.pid;
		const p = pid === undefined ? undefined : await idb.cache.players.get(pid);
		if (!p?.school) {
			throw new Error("Invalid pid");
		}
		const s = await ownSchool(p.school.sid);
		if (action.type === "order") {
			s.lineup = action.pids;
		} else {
			s.playingTime = { ...s.playingTime, [action.pid]: action.ptModifier };
		}
		await idb.cache.schools.put(s);
		forgetSchoolAhead(s.sid);
		return;
	}
	const s = await ownSchool(action.sid);
	if (action.type === "rotation") {
		s.rotation = sanitizeRotation(
			action.rotation,
			new Set((await schoolPlayers(s.sid)).map((p) => p.pid)),
			COLLEGE_NUM_PERIODS,
		);
	} else if (action.type === "resetPlayingTime") {
		delete s.playingTime;
	} else if (action.type === "autoSort") {
		if (s.lineup) {
			s.lineup = lineupOrder(await schoolPlayers(s.sid), undefined).map(
				(p) => p.pid,
			);
		}
	} else if (action.keepSorted) {
		delete s.lineup;
	} else {
		s.lineup = lineupOrder(await schoolPlayers(s.sid), s).map((p) => p.pid);
	}
	await idb.cache.schools.put(s);
	forgetSchoolAhead(s.sid);
};
