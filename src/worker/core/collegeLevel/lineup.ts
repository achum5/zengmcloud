import { schoolTid } from "../../../common/college.ts";
import type { School } from "../../../common/collegeTypes.ts";
import type { Player } from "../../../common/types.ts";
import { idb } from "../../db/index.ts";
import { coachesSchool } from "./coached.ts";
import rosterAutoSort from "../team/rosterAutoSort.ts";
import {
	isLegacySchoolLineup,
	moveLegacySchoolLineup,
} from "../../../common/collegeLineup.ts";

// YOUR LINEUP (Alex 12-05, stage 11 card), saved as BBGM saves a team's
// (conversion step 9, Alex's "Both exactly like BBGM" card): each player's
// p.rosterOrder and p.ptModifier, and the school's keepRosterSorted. The
// coach of a school sets them on its roster page like BBGM's - drag players
// between the starting five and the bench, set playing time, or keep it
// sorted. A player who leaves (the draft, the portal) starts over at the end
// of his next bench at normal minutes. Computer schools are sorted before
// every game, as BBGM sorts every CPU team (team/checkRosterSizes.ts).

// Sorted by BBGM's own rule (team.rosterAutoSort): a computer school, or its
// coach's while he keeps it sorted.
export const keepsSchoolSorted = (school: School | undefined) =>
	!coachesSchool(school) || school!.keepRosterSorted !== false;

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
) => (coachesSchool(school) ? p.ptModifier : 1);

const schoolPlayers = (sid: number) =>
	idb.cache.players.indexGetAll("playersByTid", schoolTid(sid));

// (The roster and Rotation pages' buttons are BBGM's own steps on a school's
// row and players: reorderRosterDrag, updatePlayingTime, updateRotation...)

// He leaves a school's roster (for the draft, or the portal): his place in
// its lineup and his minutes stay behind, as a pro's do when he's traded or
// released (processTrade, addToFreeAgents). A new team or school puts him at
// the end of its bench, as it does a rookie (player.generate).
export const leaveSchoolLineup = (
	p: Pick<Player, "rosterOrder" | "ptModifier">,
) => {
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
