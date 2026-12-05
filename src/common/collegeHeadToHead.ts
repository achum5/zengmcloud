import type { HeadToHead } from "./types.ts";

// SCHOOLS' HEAD-TO-HEAD is kept as the pros' is: rows of the headToHeads
// store (since 12-05, league database version 97), one a season, schools by
// their tids. A postseason game is a "series" of one. Its round is the
// game's round in the national tournament's bracket (the opening round is
// 0, the title game COLLEGE_FINAL_ROUND); a conference tournament or second
// tournament game is COLLEGE_OTHER_ROUND, as the pros' play-in is -1.
export const COLLEGE_FINAL_ROUND = 6;
export const COLLEGE_PLAYOFF_ROUNDS = COLLEGE_FINAL_ROUND + 1;
export const COLLEGE_OTHER_ROUND = -1;

// Before that, each school's season row kept its own: [won, lost, pts,
// oppPts] by opponent sid, regular season (h2h) and postseason (h2hPost).
export type LegacySchoolHeadToHead = {
	tid: number;
	season: number;
	playoffRoundsWon: number;
	h2h?: Record<number, number[]>;
	h2hPost?: Record<number, number[]>;
};

export const hasLegacySchoolHeadToHead = (row: object) =>
	"h2h" in row || "h2hPost" in row;

// One season's school rows' records into that season's headToHeads row
// (made if undefined). Each pair is taken from the lower tid's row, as the
// store keeps it; the other's when that one has none. The rows keep their
// fields: the caller deletes them.
export const addLegacySchoolHeadToHeads = (
	headToHead: HeadToHead | undefined,
	season: number,
	rows: LegacySchoolHeadToHead[],
	// sid -> tid
	schoolTid: (sid: number) => number,
): HeadToHead => {
	const out: HeadToHead = headToHead ?? {
		season,
		regularSeason: {},
		playoffs: {},
	};
	const byTid = new Map(rows.map((row) => [row.tid, row]));
	const champion = rows.find(
		(row) => row.playoffRoundsWon >= COLLEGE_FINAL_ROUND,
	)?.tid;
	const runnerUp = rows.find(
		(row) => row.playoffRoundsWon === COLLEGE_FINAL_ROUND - 1,
	)?.tid;

	for (const row of rows) {
		for (const post of [false, true]) {
			const records = post ? row.h2hPost : row.h2h;
			if (!records) {
				continue;
			}
			for (const [oppSid, record] of Object.entries(records)) {
				const opp = schoolTid(Number(oppSid));
				const other = byTid.get(opp);
				const otherHas = !!(post ? other?.h2hPost : other?.h2h);
				// (The lower tid's row, unless it kept none.)
				if (row.tid > opp && otherHas) {
					continue;
				}
				const [won = 0, lost = 0, pts = 0, oppPts = 0] = record;
				if (won + lost === 0) {
					continue;
				}
				const lowFirst = row.tid < opp;
				const t0 = lowFirst ? row.tid : opp;
				const t1 = lowFirst ? opp : row.tid;
				const w = lowFirst ? won : lost;
				const l = lowFirst ? lost : won;
				const p = lowFirst ? pts : oppPts;
				const op = lowFirst ? oppPts : pts;
				if (!post) {
					const r = ((out.regularSeason[t0] ??= {})[t1] ??= {
						won: 0,
						lost: 0,
						tied: 0,
						otl: 0,
						otw: 0,
						pts: 0,
						oppPts: 0,
					});
					r.won += w;
					r.lost += l;
					r.pts += p;
					r.oppPts += op;
				} else {
					const title =
						champion !== undefined &&
						runnerUp !== undefined &&
						[t0, t1].includes(champion) &&
						[t0, t1].includes(runnerUp);
					const r = ((out.playoffs[t0] ??= {})[t1] ??= {
						round: title ? COLLEGE_FINAL_ROUND : COLLEGE_OTHER_ROUND,
						result: undefined,
						won: 0,
						lost: 0,
						pts: 0,
						oppPts: 0,
					});
					r.won += w;
					r.lost += l;
					r.pts += p;
					r.oppPts += op;
					r.result = title
						? champion === t0
							? "won"
							: "lost"
						: r.won > r.lost
							? "won"
							: r.lost > r.won
								? "lost"
								: undefined;
				}
			}
		}
	}
	return out;
};
