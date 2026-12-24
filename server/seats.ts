// WHOSE TEAM IS WHOSE: each GM's, by the key their device made for it
// (common/leagueServer.ts seatId). The first to ask for a team with nobody has
// it, with that key, till a commissioner lets it go or they take another. A
// GM's device knows no more of the others than their names.

import { seatId, type OwnAttributes } from "../src/common/leagueServer.ts";
import type { OnlineGms } from "../src/common/onlineLeague.ts";
import { league } from "../src/worker/core/index.ts";
import { g } from "../src/worker/util/index.ts";
import { idb } from "../src/worker/db/index.ts";
import { gracePeriodEnd } from "../src/worker/core/team/switchTo.ts";
import { hashOfKey } from "./key.ts";
import { need } from "./moves.ts";

export type Seat = {
	// Nobody has it: "".
	name: string;
	// Its key, hashed. (None yet, in a league from before there were any: its
	// GM's own device makes one, and is known by its uid.)
	key?: string;
	uid?: string;
	// Their school, as they last had it.
	own?: OwnAttributes;
};
export type Seats = Record<string, Seat>;

const LONGEST_NAME = 60;

const isTaken = (seat: Seat | undefined): seat is Seat =>
	seat !== undefined && seat.name !== "";

export const teamOf = (seats: Seats, key: string | undefined) => {
	if (key === undefined) {
		return;
	}
	const hash = hashOfKey(key);
	const found = Object.entries(seats).find(
		([, seat]) => isTaken(seat) && seat.key === hash,
	);
	return found && Number(found[0]);
};

// As everybody in the room sees them.
export const shownSeats = (seats: Seats): OnlineGms =>
	Object.fromEntries(
		Object.entries(seats).map(([tid, { name, key, uid, own }]) => [
			tid,
			{ name, uid, own, seat: key === undefined ? undefined : seatId(key) },
		]),
	);

const teamWithNoGM = (tid: number): Promise<void> =>
	league.setGameAttributes({
		userTids: g.get("userTids").filter((userTid) => userTid !== tid),
	});

// A team for whoever has this key (hashed), and only one: the one they had is
// let go of.
export const takeSeat = async (
	seats: Seats,
	{
		tid,
		name,
		key,
		uid,
	}: { tid: number; name: unknown; key: string; uid?: string },
): Promise<{ seats: Seats } | { takenBy: string }> => {
	const t = Number.isInteger(tid) ? await idb.cache.teams.get(tid) : undefined;
	need(t && !t.disabled && typeof name === "string" && name.trim() !== "");
	const isTheirs = (seat: Seat) =>
		isTaken(seat) &&
		(seat.key === key || (uid !== undefined && seat.uid === uid));
	const there = seats[tid];
	if (isTaken(there) && !isTheirs(there)) {
		return { takenBy: there.name };
	}
	let own = there?.own;
	const after: Seats = {};
	for (const [other, seat] of Object.entries(seats)) {
		if (Number(other) !== tid && isTheirs(seat)) {
			own ??= seat.own;
			await teamWithNoGM(Number(other));
		} else {
			after[other] = seat;
		}
	}
	after[tid] = {
		name: (name as string).trim().slice(0, LONGEST_NAME),
		key,
		uid: uid ?? there?.uid,
		own,
	};
	if (g.get("gameOver") || g.get("otherTeamsWantToHire")) {
		// (The only GM, fired or wanted elsewhere.)
		await league.setGameAttributes({
			gameOver: false,
			otherTeamsWantToHire: false,
			gracePeriodEnd: gracePeriodEnd(),
		});
	}
	if (!g.get("userTids").includes(tid)) {
		await league.setGameAttributes({
			userTids: [...g.get("userTids"), tid].sort((a, b) => a - b),
		});
	}
	return { seats: after };
};

export const freeSeat = async (seats: Seats, tid: number): Promise<Seats> => {
	await teamWithNoGM(tid);
	return { ...seats, [tid]: { name: "" } };
};

// Those of the teams there are. (The league taken back to before one was
// added: whoever had it picks another.)
export const seatsLeft = async (seats: Seats): Promise<Seats> => {
	const left = { ...seats };
	for (const [tid, seat] of Object.entries(seats)) {
		const t = await idb.cache.teams.get(Number(tid));
		if (isTaken(seat) && (!t || t.disabled)) {
			left[tid] = { name: "" };
		}
	}
	return left;
};
