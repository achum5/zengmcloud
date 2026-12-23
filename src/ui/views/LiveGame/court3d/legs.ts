// WHO SAVES HIS LEGS: how hard a man goes, next to the mates doing the same
// job at the same moment, by who he is.
//
// 81 SportVU games of 2015-16, every tenth of every one of the ten, each with
// his BBGM ratings that season: next to those beside him, the better a man is
// the less he runs when the play does not need him. Ten points of overall, his
// height the same: 3.4% slower back on defense, 3.2% up the floor without the
// ball, 3% after a loose ball, 2.6% guarding a man off the ball - in what he
// strolls and what he sprints alike. Not when it comes to him: on the man with
// the ball he goes as hard as anybody (0.3%), and with it himself, off a board
// or a steal, 7% quicker. And he is as fast as ever he was - his top speed is
// the same as the next man's.
//
// It is the men who read the game and run the team who do it (passing and
// feel for the game most of all); rebounders, leapers and hard-nosed defenders
// run for everybody. Fitted a job at a time on all his ratings; on games left
// out, the men moved 0.97 to 1.05 of what it says.
//
// Next to his mates and not to the league, so it is the same in any league,
// and a five goes no slower or faster for it all told.

import type { CourtRatings, RatingKey } from "./ratings.ts";

// `up` the floor without the ball, `back` on defense, `loose` with nobody's
// ball (a shot up, a board), `guard` a man off the ball in the half court.
export type Job = "up" | "back" | "loose" | "guard";

// (Of his pace, a rating point more than his mates.)
const WORTH: Record<Job, Partial<Record<RatingKey, number>>> = {
	up: {
		hgt: -0.0012,
		stre: -0.0035,
		spd: -0.0002,
		jmp: 0.0014,
		endu: 0.0008,
		ins: -0.0016,
		dnk: 0.0023,
		ft: 0.0002,
		fg: 0.0007,
		tp: 0.0004,
		oiq: -0.0038,
		diq: 0.001,
		drb: 0.0022,
		pss: -0.0053,
		reb: 0.004,
	},
	back: {
		hgt: -0.0002,
		spd: 0.001,
		jmp: -0.0001,
		endu: -0.0001,
		ins: -0.0007,
		dnk: -0.0006,
		tp: -0.0011,
		oiq: -0.0009,
		diq: 0.0013,
		drb: 0.0001,
		pss: -0.0036,
		reb: 0.0015,
	},
	loose: {
		hgt: -0.0019,
		stre: -0.0045,
		spd: -0.0001,
		jmp: 0.0015,
		endu: 0.0008,
		ins: -0.0008,
		dnk: 0.0037,
		ft: 0.0009,
		fg: 0.0007,
		tp: 0.0007,
		oiq: -0.004,
		diq: 0.003,
		drb: 0.0005,
		pss: -0.004,
		reb: 0.0022,
	},
	guard: {
		hgt: -0.0047,
		stre: -0.0013,
		spd: -0.002,
		jmp: 0.0009,
		endu: 0.0019,
		ins: -0.0008,
		dnk: 0.0002,
		ft: 0.0005,
		fg: -0.0004,
		tp: -0.0009,
		oiq: -0.0023,
		diq: 0.0002,
		drb: 0.0012,
		pss: -0.0022,
		reb: 0.0009,
	},
};
// (No man further off his mates than the NBA's furthest.)
const MOST = 0.2;

// How much more (or, less than 0, less) of his pace than most at that job he
// goes at, of the `five` of them: 0 where any of them has no ratings.
export const legsOf = (
	r: CourtRatings | undefined,
	five: readonly (CourtRatings | undefined)[],
	job: Job,
): number => {
	let sum = 0;
	for (const k in WORTH[job]) {
		const key = k as RatingKey;
		const his = r?.[key];
		if (his === undefined) {
			return 0;
		}
		let all = 0;
		for (const m of five) {
			const v = m?.[key];
			if (v === undefined) {
				return 0;
			}
			all += v;
		}
		sum += WORTH[job][key]! * (his - all / five.length);
	}
	return Math.min(MOST, Math.max(-MOST, sum));
};

// How far off the man with the ball (ft) a defender has to be for the play not
// to need him: none of it nearer than the first, all of it past the second.
const NEEDED = [5, 9] as const;
export const spared = (off: number): number =>
	Math.min(1, Math.max(0, (off - NEEDED[0]) / (NEEDED[1] - NEEDED[0])));
