import { isSchoolTid, sidOfTid } from "./college.ts";
import type { PlayerRecruitment, PlayerSchool } from "./collegeTypes.ts";

// A player's recruitments from before they were kept (league database
// version 107, 2026-12-08), made from what his p.school says: signed out of
// high school (his stars, his first school), and each school he left through
// the transfer portal for the next one, the season he was recruited in
// being the one before his first there (from his NIL and stats rows; the
// last one's from p.school.joined). Rank, ask, the schools after him and
// his moves weren't kept, so none. Undefined if there's nothing to make.
export const recruitmentsFromSchool = (p: {
	school?: PlayerSchool;
	stats?: { tid: number; season: number }[];
}): PlayerRecruitment[] | undefined => {
	const school = p.school;
	if (!school) {
		return undefined;
	}
	const from = school.from ?? [];
	const chain = [...from, school.sid];
	const rows: PlayerRecruitment[] = [];

	// The seasons he was at each school, oldest first.
	const seasonsAt = new Map<number, number[]>();
	const add = (sid: number, season: number) => {
		const list = seasonsAt.get(sid) ?? [];
		if (!list.includes(season)) {
			list.push(season);
			list.sort((a, b) => a - b);
		}
		seasonsAt.set(sid, list);
	};
	for (const row of school.paid ?? []) {
		add(row.sid, row.season);
	}
	for (const row of p.stats ?? []) {
		if (isSchoolTid(row.tid)) {
			add(sidOfTid(row.tid), row.season);
		}
	}

	if (school.recruited) {
		const sid = chain[0]!;
		const row: PlayerRecruitment = {
			season: school.year0 - 1,
			schools: [],
			moves: [],
			sid,
		};
		if (school.stars !== undefined) {
			row.stars = school.stars;
		}
		const paid = school.paid?.find(
			(x) => x.sid === sid && x.season === school.year0,
		);
		if (paid) {
			row.nil = paid.nil;
		}
		rows.push(row);
	}

	let after = school.year0;
	for (const [i, fromSid] of from.entries()) {
		const sid = chain[i + 1]!;
		const last = i === from.length - 1;
		const first =
			last && school.joined !== undefined
				? school.joined
				: seasonsAt.get(sid)?.find((season) => season > after);
		if (first === undefined) {
			continue;
		}
		after = first;
		const row: PlayerRecruitment = {
			season: first - 1,
			transfer: { fromSid },
			schools: [],
			moves: [],
			sid,
		};
		const paid = school.paid?.find((x) => x.sid === sid && x.season === first);
		if (paid) {
			row.nil = paid.nil;
		}
		rows.push(row);
	}

	return rows.length > 0 ? rows : undefined;
};
