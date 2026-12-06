import {
	isSchoolTid,
	schoolTid,
	sidOfTid,
} from "../../../common/college.ts";
import type { School } from "../../../common/collegeTypes.ts";
import type { Player } from "../../../common/types.ts";
import {
	sanitizeRotation,
	type TeamRotation,
} from "../../../common/rotation.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import { forgetSchoolAhead } from "./helper.ts";
import rosterAutoSort from "../team/rosterAutoSort.ts";
import {
	isLegacySchoolLineup,
	moveLegacySchoolLineup,
} from "../../../common/collegeLineup.ts";

// A college game's halves (COLLEGE_RULES in sim.ts), which a rotation plan
// is drawn in.
export const COLLEGE_NUM_PERIODS = 2;
export const COLLEGE_PERIOD_LENGTH = 20;

// YOUR LINEUP (Alex 12-05, stage 11 card), saved as BBGM saves a team's
// (conversion step 9, Alex's "Both exactly like BBGM" card): each player's
// p.rosterOrder and p.ptModifier, and the school's keepRosterSorted. The
// coach of a school sets them on its roster page like BBGM's - drag players
// between the starting five and the bench, set playing time, or keep it
// sorted. A player who leaves (the draft, the portal) starts over at the end
// of his next bench at normal minutes. Computer schools are sorted before
// every game, as BBGM sorts every CPU team (team/checkRosterSizes.ts).

const coached = (s: School | undefined) =>
	!!s &&
	(g.get("collegeUserSids") ?? []).includes(s.sid) &&
	!s.recruiting?.auto;

// Sorted by BBGM's own rule (team.rosterAutoSort): a computer school, or its
// coach's while he keeps it sorted.
export const keepsSchoolSorted = (school: School | undefined) =>
	!coached(school) || school!.keepRosterSorted !== false;

// BBGM's roster sort on a school's players (best now first, two guards and
// two forwards/centers to start), unless its coach set the lineup himself.
export const sortSchoolRoster = async (
	school: School | undefined,
	force = false,
) => {
	if (school && (force || keepsSchoolSorted(school))) {
		await rosterAutoSort(schoolTid(school.sid));
	}
};

// Schools whose rosters changed since they were last sorted (players placed
// on them, players.ts): sorted at the end of the next sweep.
const unsorted = new Set<number>();
export const markSchoolUnsorted = (sid: number) => {
	unsorted.add(sid);
};
export const sortChangedSchools = async () => {
	const sids = [...unsorted];
	unsorted.clear();
	for (const sid of sids) {
		await sortSchoolRoster(await idb.cache.schools.get(sid));
	}
};

// His playing time setting (p.ptModifier), 1 unless his coach runs the
// school (as processTeam resets a CPU team's to 1).
export const playingTimeOf = (
	school: School | undefined,
	p: Pick<Player, "ptModifier">,
) => (coached(school) ? p.ptModifier : 1);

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

const schoolPlayers = (sid: number) =>
	idb.cache.players.indexGetAll("playersByTid", schoolTid(sid));

// The roster page's buttons, for a school: the pro api's own steps
// (reorderRosterDrag, updatePlayingTime, ...), on its players.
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
		const first =
			pid === undefined ? undefined : await idb.cache.players.get(pid);
		if (!first || !isSchoolTid(first.tid)) {
			throw new Error("Invalid pid");
		}
		const s = await ownSchool(sidOfTid(first.tid));
		if (action.type === "order") {
			for (const [rosterOrder, pid2] of action.pids.entries()) {
				const p = await idb.cache.players.get(pid2);
				if (!p || p.tid !== first.tid) {
					throw new Error("Invalid pid");
				}
				if (p.rosterOrder !== rosterOrder) {
					p.rosterOrder = rosterOrder;
					await idb.cache.players.put(p);
				}
			}
			s.keepRosterSorted = false;
			await idb.cache.schools.put(s);
		} else {
			first.ptModifier = action.ptModifier;
			await idb.cache.players.put(first);
		}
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
		await idb.cache.schools.put(s);
	} else if (action.type === "resetPlayingTime") {
		const players = (await schoolPlayers(s.sid)).filter(
			(p) => p.ptModifier !== 1,
		);
		for (const p of players) {
			p.ptModifier = 1;
		}
		await idb.cache.players.putAll(players);
	} else if (action.type === "autoSort") {
		await sortSchoolRoster(s, true);
	} else {
		s.keepRosterSorted = action.keepSorted;
		await idb.cache.schools.put(s);
		if (action.keepSorted) {
			await sortSchoolRoster(s, true);
		}
	}
	forgetSchoolAhead(s.sid);
};

// He leaves a school's roster (for the draft, or the portal): his place in
// its lineup and his minutes stay behind, as a pro's do when he's traded or
// released (processTrade, addToFreeAgents). A new team or school puts him at
// the end of its bench, as it does a rookie (player.generate).
export const leaveSchoolLineup = (p: Pick<Player, "rosterOrder" | "ptModifier">) => {
	p.rosterOrder = 666;
	p.ptModifier = 1;
};

// A league file from an older build (before version 101): its coaches'
// lineups onto the players, the rest sorted.
export const moveLegacySchoolLineups = async () => {
	for (const s of await idb.cache.schools.getAll()) {
		if (!isLegacySchoolLineup(s)) {
			continue;
		}
		await idb.cache.players.putAll(
			moveLegacySchoolLineup(s, await schoolPlayers(s.sid)),
		);
		await idb.cache.schools.put(s);
		await sortSchoolRoster(s);
	}
};
