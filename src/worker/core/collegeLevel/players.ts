import {
	collegeTidOf,
	isCollegeTid,
	isSchoolTid,
	SCHOOL_TID_OFFSET,
	sidOfTid,
} from "../../../common/college.ts";
import { PHASE, PLAYER } from "../../../common/constants.ts";
import type { Player, PlayerWithoutKey } from "../../../common/types.ts";
import { maxBy } from "../../../common/utils.ts";
import { idb } from "../../db/index.ts";
import g from "../../util/g.ts";
import genJerseyNumber from "../player/genJerseyNumber.ts";
import setJerseyNumber from "../player/setJerseyNumber.ts";
import { markSchoolUnsorted, sortChangedSchools } from "./lineup.ts";

// The college level's players are saved as BBGM saves a team's (conversion
// step 8): one on a school's roster has its tid, everyone else at the
// college level (recruits, signees not enrolled yet, transfers in the
// portal) PLAYER.COLLEGE. See collegeTidOf in common/college.ts.

// Everyone at the college level now: schools' rosters, then the rest.
export const collegeLevelPlayers = async (): Promise<Player[]> => [
	...(await idb.cache.players.indexGetAll("playersByTid", [
		SCHOOL_TID_OFFSET,
		Infinity,
	])),
	...(await idb.cache.players.indexGetAll("playersByTid", PLAYER.COLLEGE)),
];

// Players who joined a school's roster since its numbers were last seen to
// (numberSchoolRosters), by pid.
const joined = new Set<number>();

// His tid from where he is (his school, his recruiting, his class): true if
// it changed, for the caller to put him. A school he joins sorts its roster
// at the next sweep (BBGM sorts a CPU team's after a signing), and he picks
// his number there.
export const placeCollegePlayer = (
	p: Pick<PlayerWithoutKey, "pid" | "tid" | "school" | "recruit">,
	season = g.get("season"),
) => {
	if (!isCollegeTid(p.tid)) {
		return false;
	}
	const tid = collegeTidOf(p, season);
	if (tid === p.tid) {
		return false;
	}
	p.tid = tid;
	if (isSchoolTid(tid)) {
		markSchoolUnsorted(sidOfTid(tid));
		if (p.pid !== undefined) {
			joined.add(p.pid);
		}
	}
	return true;
};

// EVERYONE ON A SCHOOL'S ROSTER WEARS A NUMBER, as everyone on a pro team
// does, picked by BBGM's own rule (player.genJerseyNumber: his own if no
// teammate wears it, otherwise one the league's Jersey Numbers setting gives
// his position; college has allowed 0-99 since 2023-24). One who joined
// picks first, as a pro who signs does (player.sign). Then two teammates in
// one number, or one in a number the school retired, are settled as BBGM's
// preseason settles a pro roster (newPhasePreseason: the better career keeps
// it), and anyone still without one gets one. The number goes on the player
// and on his line for the season at his school (setJerseyNumber), where the
// game, the box score and the roster read it. Rosters by school tid.
const numberRosters = async (rosters: Map<number, Player[]>) => {
	const season = g.get("season");
	const changed = new Set<Player>();
	for (const [tid, roster] of rosters) {
		const newcomers = roster.filter((p) => joined.has(p.pid));
		for (const p of newcomers) {
			joined.delete(p.pid);
		}
		const worn = new Set<string>();
		let settled = newcomers.length === 0;
		for (const p of roster) {
			if (!settled) {
				break;
			}
			if (p.jerseyNumber === undefined || worn.has(p.jerseyNumber)) {
				settled = false;
			} else {
				worn.add(p.jerseyNumber);
			}
		}
		const school = await idb.cache.teams.get(tid);
		const retired = (school?.retiredJerseyNumbers ?? []).map(
			(row) => row.number,
		);
		if (settled && !retired.some((number) => worn.has(number))) {
			continue;
		}
		const wear = async (p: Player) => {
			const taken = roster
				.filter((p2) => p2 !== p && p2.jerseyNumber !== undefined)
				.map((p2) => p2.jerseyNumber!);
			const number = await genJerseyNumber(p, taken, retired);
			if (number !== p.jerseyNumber) {
				// (On his line this season at the school, of whichever kind it
				// is: the college season keeps a calendar of its own.)
				const row = p.stats.at(-1);
				setJerseyNumber(p, number, {
					phase:
						row && row.season === season && row.playoffs
							? PHASE.PLAYOFFS
							: PHASE.REGULAR_SEASON,
				});
				changed.add(p);
			}
		};
		for (const p of newcomers) {
			await wear(p);
		}
		for (const p of roster) {
			const number = p.jerseyNumber;
			if (number === undefined) {
				continue;
			}
			if (retired.includes(number)) {
				await wear(p);
				continue;
			}
			const sharing = roster.filter((p2) => p2.jerseyNumber === number);
			if (sharing.length > 1) {
				const keeps = maxBy(sharing, (p2) => maxBy(p2.ratings, "ovr")!.ovr);
				for (const p2 of sharing) {
					if (p2 !== keeps) {
						await wear(p2);
					}
				}
			}
		}
		for (const p of roster) {
			if (p.jerseyNumber === undefined) {
				await wear(p);
			}
		}
	}
	for (const p of changed) {
		await idb.cache.players.put(p);
	}
};

// Every school's roster numbered (see numberRosters), or these schools'.
export const numberSchoolRosters = async (
	tids?: readonly number[],
	players?: Player[],
) => {
	const rosters = new Map<number, Player[]>();
	if (tids) {
		for (const tid of tids) {
			rosters.set(
				tid,
				await idb.cache.players.indexGetAll("playersByTid", tid),
			);
		}
	} else {
		for (const p of players ?? (await collegeLevelPlayers())) {
			if (isSchoolTid(p.tid)) {
				rosters.getOrInsertComputed(p.tid, () => []).push(p);
			}
		}
	}
	await numberRosters(rosters);
	if (!tids) {
		// (Anyone who joined a school and left it since.)
		joined.clear();
	}
};

// Everyone at the college level where he belongs: run whenever rosters
// change in bulk (signing day, the portal, a new season, turning it on),
// and at the end of every college day. Each school's roster numbered, then
// sorted.
export const placeCollegePlayers = async () => {
	const season = g.get("season");
	const players = await collegeLevelPlayers();
	for (const p of players) {
		if (placeCollegePlayer(p, season)) {
			await idb.cache.players.put(p);
		}
	}
	await numberSchoolRosters(undefined, players);
	await sortChangedSchools();
};
