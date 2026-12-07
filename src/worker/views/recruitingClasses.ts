import { classPoints } from "../../common/college.ts";
import { PLAYER } from "../../common/constants.ts";
import type { Player } from "../../common/types.ts";
import { idb } from "../db/index.ts";
import { g } from "../util/index.ts";
import { defineView, type ViewArgs } from "../util/defineView.ts";
import { schoolTid } from "../../common/college.ts";
import { collegeLevelPlayers } from "../core/collegeLevel/players.ts";

// Team recruiting class rankings: this cycle's commitments, and last year's
// signed class.
const updateRecruitingClasses = async ({ updateEvents }: ViewArgs) => {
	if (
		!updateEvents.has("firstRun") &&
		!updateEvents.has("playerMovement") &&
		!updateEvents.has("gameSim") &&
		!updateEvents.has("newPhase")
	) {
		return;
	}
	if (!g.get("college") && !g.get("collegeLevel")) {
		return { college: false as const };
	}

	const season = g.get("season");
	const teamInfoCache = g.get("teamInfoCache");
	const collegeLevel = !!g.get("collegeLevel") && !g.get("college");

	const rank = (byTid: Map<number, number[]>) => {
		const rows = [...byTid].map(([tid, stars]) => ({
			tid,
			abbrev: teamInfoCache[tid]?.abbrev ?? "",
			region: teamInfoCache[tid]?.region ?? "",
			name: teamInfoCache[tid]?.name ?? "",
			count: stars.length,
			fiveStars: stars.filter((s) => s === 5).length,
			fourStars: stars.filter((s) => s === 4).length,
			threeStars: stars.filter((s) => s === 3).length,
			avgStars:
				stars.length > 0 ? stars.reduce((a, b) => a + b, 0) / stars.length : 0,
			points: Math.round(classPoints(stars) * 10) / 10,
		}));
		rows.sort((a, b) => b.points - a.points);
		return rows.map((row, i) => ({ ...row, rank: i + 1 }));
	};

	// A pro league's college level (collegeLevel/recruiting.ts): this
	// class's commits (or signees, after signing day), and the class before,
	// now freshmen.
	if (collegeLevel) {
		const schoolInfoCache = g.get("schoolInfoCache");
		const bySchool = (pairs: [number, number][]) => {
			const out = new Map<number, number[]>();
			for (const [sid, stars] of pairs) {
				out.set(sid, [...(out.get(sid) ?? []), stars]);
			}
			const rows = [...out].map(([sid, stars]) => {
				const info = schoolInfoCache[sid];
				return {
					tid: schoolTid(sid),
					abbrev: info?.abbrev ?? "",
					region: info?.region ?? "",
					name: info?.name ?? "",
					count: stars.length,
					fiveStars: stars.filter((x) => x === 5).length,
					fourStars: stars.filter((x) => x === 4).length,
					threeStars: stars.filter((x) => x === 3).length,
					avgStars: stars.reduce((a, b) => a + b, 0) / stars.length,
					points: Math.round(classPoints(stars) * 10) / 10,
				};
			});
			rows.sort((a, b) => b.points - a.points);
			return rows.map((row, i) => ({ ...row, rank: i + 1 }));
		};
		const current: [number, number][] = [];
		const last: [number, number][] = [];
		// (Signees wait for their first season with the draft prospects.)
		for (const p of [
			...(await collegeLevelPlayers()),
			...(await idb.cache.players.indexGetAll(
				"playersByTid",
				PLAYER.UNDRAFTED,
			)),
		]) {
			const rec = p.recruit;
			if (rec && !rec.transfer && rec.season === season) {
				if (rec.committed !== undefined) {
					current.push([rec.committed, rec.stars]);
				}
			} else if (p.school?.recruited && p.school.stars !== undefined) {
				if (p.school.year0 === season + 1) {
					// Signed on signing day, enrolling next season.
					current.push([p.school.sid, p.school.stars]);
				} else if (p.school.year0 === season) {
					last.push([p.school.sid, p.school.stars]);
				}
			}
		}
		const userSid = g.get("userSid");
		return {
			college: true as const,
			collegeLevel: true as const,
			season,
			current: bySchool(current),
			last: bySchool(last),
			userTid: userSid === undefined ? undefined : schoolTid(userSid),
		};
	}

	// This cycle: high schoolers committed so far.
	const current = new Map<number, number[]>();
	for (const p of await idb.cache.players.indexGetAll(
		"playersByTid",
		PLAYER.UNDRAFTED,
	)) {
		const tid = p.recruiting?.committed;
		if (p.draft.year === season && tid !== undefined) {
			current.set(tid, [...(current.get(tid) ?? []), p.recruiting!.stars]);
		}
	}

	// Last class: this season's freshmen who came out of high school.
	const last = new Map<number, number[]>();
	const rostered: Player[] = await idb.cache.players.indexGetAll(
		"playersByTid",
		[0, Infinity],
	);
	for (const p of rostered) {
		if (p.collegeYear0 === season && p.draft.year === season - 1) {
			last.set(p.tid, [...(last.get(p.tid) ?? []), p.collegeStars ?? 1]);
		}
	}

	return {
		college: true as const,
		collegeLevel: false as const,
		season,
		current: rank(current),
		last: rank(last),
		userTid: g.get("userTid"),
	};
};

export default defineView({
	id: "recruitingClasses",
	load: updateRecruitingClasses,
});
