import { isSchoolTid } from "../../../common/college.ts";
import { PLAYER } from "../../../common/constants.ts";
import type { Player, Team } from "../../../common/types.ts";
import { idb } from "../../db/index.ts";
import { g, helpers } from "../../util/index.ts";
import { userControlsTeam } from "../../util/userControlsTeam.ts";
import {
	bestJerseyNumber,
	getScore,
	MAX_RETIRED_JERSEY_NUMBERS_PER_AI_TEAM,
} from "./checkJerseyNumberRetirement.ts";
import genJerseyNumber from "./genJerseyNumber.ts";
import setJerseyNumber from "./setJerseyNumber.ts";

// PRE-RETIRED JERSEY NUMBERS (Alex 12-18). A team promises to retire a
// player's number when he retires, while he still plays, here or anywhere:
// t.preRetiredJerseyNumbers. Till then nobody else wears it for the team
// (genJerseyNumber.ts heldJerseyNumbers, the preseason number check, the
// edit forms); he may, if he plays for it again. When he retires, the
// team retires it like any number (checkJerseyNumberRetirement.ts),
// whatever the jersey retirement setting. Nothing is logged when it's
// promised. Users promise on Team History; CPU teams for their greats
// (cpuPreRetireJerseyNumbers), as real teams keep a legend's number out of
// circulation (Jordan's 23 after he left, Dirk's 41 before the ceremony).
// Pro teams only.

// The team's promise to retire pid's number, or none (number undefined).
// Only the team row changes (written by the caller).
export const setPreRetiredJerseyNumber = (
	t: Team,
	pid: number,
	number: string | undefined,
) => {
	const rows = (t.preRetiredJerseyNumbers ?? []).filter(
		(row) => row.pid !== pid,
	);
	if (number !== undefined) {
		rows.push({
			number,
			pid,
			season: g.get("season"),
		});
	}
	if (rows.length > 0) {
		t.preRetiredJerseyNumbers = rows;
	} else {
		delete t.preRetiredJerseyNumbers;
	}
};

// Why a team won't let the wearer have a number: retired, or pre-retired
// for someone else.
export const jerseyNumberHold = (
	t: Pick<Team, "retiredJerseyNumbers" | "preRetiredJerseyNumbers"> | undefined,
	number: string,
	wearer: number | undefined,
):
	| { type: "retiredJerseyNumber" }
	| { type: "preRetiredJerseyNumber"; pid: number }
	| undefined => {
	if (t?.retiredJerseyNumbers?.some((row) => row.number === number)) {
		return { type: "retiredJerseyNumber" };
	}
	const row = t?.preRetiredJerseyNumbers?.find(
		(row) => row.number === number && row.pid !== wearer,
	);
	if (row) {
		return { type: "preRetiredJerseyNumber", pid: row.pid };
	}
};

// A pro team retires a player's number once he has retired, not while he
// still plays: till then it can only be pre-retired (Alex 12-24). A
// school's, once he has left it, is retired while he plays in the pros.
export const mustPreRetireJerseyNumber = (
	p: Pick<Player, "tid">,
	tid: number,
) => p.tid !== PLAYER.RETIRED && !isSchoolTid(tid);

// Players on the team wearing a number it holds for someone else get
// another (and the stats row of a season under way follows).
const freeHeldNumbers = async (t: Team) => {
	for (const p of await idb.cache.players.indexGetAll("playersByTid", t.tid)) {
		const jerseyNumber = helpers.getJerseyNumber(p);
		if (
			jerseyNumber === undefined ||
			jerseyNumberHold(t, jerseyNumber, p.pid)?.type !==
				"preRetiredJerseyNumber"
		) {
			continue;
		}
		setJerseyNumber(p, await genJerseyNumber(p));
		await idb.cache.players.put(p);
	}
};

// A user's toggle (Team History): pre-retire pid's number for the team, or
// take it back (number undefined).
export const preRetireJerseyNumber = async ({
	tid,
	pid,
	number,
}: {
	tid: number;
	pid: number;
	number: string | undefined;
}) => {
	if (isSchoolTid(tid)) {
		throw new Error("Pro teams only");
	}
	const t = await idb.cache.teams.get(tid);
	if (!t) {
		throw new Error("Invalid tid");
	}
	const p = await idb.cache.players.get(pid);
	if (number !== undefined && (!p || p.tid < -1)) {
		throw new Error("Only an active player's number can be pre-retired");
	}

	setPreRetiredJerseyNumber(t, pid, number);
	await idb.cache.teams.put(t);
	if (number !== undefined) {
		await freeHeldNumbers(t);
	}
};

// Whether the team has room for one more number out of circulation, as
// its retired list is kept (checkJerseyNumberRetirement.ts).
const hasRoom = (t: Team) =>
	(t.retiredJerseyNumbers?.length ?? 0) +
		(t.preRetiredJerseyNumbers?.length ?? 0) <
	MAX_RETIRED_JERSEY_NUMBERS_PER_AI_TEAM;

// CPU TEAMS PRE-RETIRE (each preseason, before the number check): an active
// player who has already done enough for the team to have his number
// retired when he retires (getScore over 1, the bar the team retires it at)
// gets his number (the one he did most in there) pre-retired. Same gates as
// the CPU's retirements: the setting, teams the AI runs, the cap.
export const cpuPreRetireJerseyNumbers = async (players: Player[]) => {
	if (!g.get("aiJerseyRetirement")) {
		return;
	}

	const teamsByTid = new Map<number, Team>();
	for (const t of await idb.cache.teams.getAll()) {
		if (!t.disabled && !userControlsTeam(t.tid)) {
			teamsByTid.set(t.tid, t);
		}
	}

	const changed = new Set<Team>();
	for (const p of players) {
		if (p.tid < -1 || isSchoolTid(p.tid)) {
			continue;
		}
		for (const tid of new Set(p.stats.map((ps) => ps.tid))) {
			const t = teamsByTid.get(tid);
			if (
				!t ||
				!hasRoom(t) ||
				t.retiredJerseyNumbers?.some((row) => row.pid === p.pid) ||
				t.preRetiredJerseyNumbers?.some((row) => row.pid === p.pid) ||
				getScore(p, tid) <= 1
			) {
				continue;
			}
			const number = bestJerseyNumber(p, tid);
			if (number === undefined) {
				continue;
			}
			setPreRetiredJerseyNumber(t, p.pid, number);
			changed.add(t);
		}
	}

	for (const t of changed) {
		await idb.cache.teams.put(t);
	}
};

// A removed player's promises go with him.
export const dropPreRetiredJerseyNumbers = async (pids: Set<number>) => {
	for (const t of await idb.cache.teams.getAll()) {
		if (t.preRetiredJerseyNumbers?.some((row) => pids.has(row.pid))) {
			t.preRetiredJerseyNumbers = t.preRetiredJerseyNumbers.filter(
				(row) => !pids.has(row.pid),
			);
			if (t.preRetiredJerseyNumbers.length === 0) {
				delete t.preRetiredJerseyNumbers;
			}
			await idb.cache.teams.put(t);
		}
	}
};
