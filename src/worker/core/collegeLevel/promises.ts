import { schoolTid } from "../../../common/college.ts";
import { getCollegeLine } from "./read.ts";
import type { CollegePromise } from "../../../common/college.ts";
import { PLAYER } from "../../../common/constants.ts";
import type { School } from "../../../common/collegeTypes.ts";
import type { Player } from "../../../common/types.ts";
import { idb } from "../../db/index.ts";
import { g, helpers } from "../../util/index.ts";

// PROMISE CHECKS (stage 11). A coach can promise a recruit or a transfer a
// starting job or minutes for his first season, and he sets his own lineup
// (lineup.ts, Alex 12-05), so keeping it is his call. When the season ends
// (the stay-or-leave screen opens), each promise is checked against the
// starts and minutes he really got: a broken one makes him likelier to leave
// (stay.ts) and makes recruits trust the school's promises less; a kept one
// earns a little of that trust back.

// A season this short (he was hurt) proves nothing either way.
const MIN_GP = 5;
// "starter": started at least half his games. "minutes": this many a game.
const STARTER_SHARE = 0.5;
export const PROMISED_MINUTES = 20;

const TRUST_BROKEN = 0.15;
const TRUST_KEPT = 0.05;
const TRUST_MIN = 0.3;

export const promiseTrust = (s: Pick<School, "promiseTrust"> | undefined) =>
	s?.promiseTrust ?? 1;

export const promiseLine = async (pid: number, season: number) => {
	const row = await getCollegeLine(pid, season);
	if (!row) {
		return { gp: 0, gs: 0, mpg: 0 };
	}
	const s = row;
	return { gp: s.gp, gs: s.gs, mpg: s.gp > 0 ? s.min / s.gp : 0 };
};

// How a promise stands so far: kept (on track), or not.
export const promiseOnTrack = (
	promise: CollegePromise,
	line: { gp: number; gs: number; mpg: number },
) =>
	promise.type === "starter"
		? line.gs >= STARTER_SHARE * line.gp
		: line.mpg >= (promise.value ?? PROMISED_MINUTES);

export const promiseLabel = (promise: CollegePromise) =>
	promise.type === "starter"
		? "starter"
		: `${promise.value ?? PROMISED_MINUTES}+ minutes`;

// The promise his school made him for this season, if any.
export const promiseFor = (p: Player, season: number) =>
	p.school
		? (p.collegePromises ?? []).find(
				(row) =>
					row.season === season &&
					row.tid === schoolTid(p.school!.sid) &&
					(row.type === "starter" || row.type === "minutes"),
			)
		: undefined;

const addLine = (s: School, line: string) => {
	const rs = s.recruiting;
	if (!rs) {
		return;
	}
	const week = g.get("collegeRecruitWeek") ?? 0;
	const entry = rs.digest.find((d) => d.week === week);
	if (entry) {
		entry.lines.push(line);
	} else {
		rs.digest.unshift({ week, lines: [line] });
	}
};

// The season is over: every promise made for it is kept or broken.
export const checkPromises = async (season: number) => {
	const schools = new Map<number, School>();
	for (const p of await idb.cache.players.indexGetAll(
		"playersByTid",
		PLAYER.COLLEGE,
	)) {
		const promise = promiseFor(p, season);
		if (!promise || promise.status) {
			continue;
		}
		const line = await promiseLine(p.pid, season);
		if (line.gp < MIN_GP) {
			continue;
		}
		const sid = p.school!.sid;
		const s = schools.get(sid) ?? (await idb.cache.schools.get(sid));
		if (!s) {
			continue;
		}
		schools.set(sid, s);
		const kept = promiseOnTrack(promise, line);
		promise.status = kept ? "kept" : "broken";
		s.promiseTrust = helpers.bound(
			promiseTrust(s) + (kept ? TRUST_KEPT : -TRUST_BROKEN),
			TRUST_MIN,
			1,
		);
		const name = `${p.firstName} ${p.lastName}`;
		const what =
			promise.type === "starter"
				? `${line.gs} of ${line.gp} starts`
				: `${line.mpg.toFixed(1)} minutes a game`;
		addLine(
			s,
			kept
				? `Kept your promise to ${name} (${promiseLabel(promise)}): ${what}.`
				: `Broke your promise to ${name} (${promiseLabel(promise)}): ${what}.`,
		);
		await idb.cache.players.put(p);
	}
	for (const s of schools.values()) {
		await idb.cache.schools.put(s);
	}
};

// The promises made these players for this season, and how they stand, for
// the coach's roster page.
export const promisesShown = async (players: Player[], season: number) => {
	const out = [];
	for (const p of players) {
		const promise = promiseFor(p, season);
		if (!promise) {
			continue;
		}
		const line = await promiseLine(p.pid, season);
		out.push({
			pid: p.pid,
			name: `${p.firstName} ${p.lastName}`,
			label: promiseLabel(promise),
			progress:
				promise.type === "starter"
					? `${line.gs} of ${line.gp} starts`
					: `${line.mpg.toFixed(1)} mpg`,
			onTrack: line.gp === 0 || promiseOnTrack(promise, line),
		});
	}
	return out;
};
