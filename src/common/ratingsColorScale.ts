import type { RatingsLevel } from "./coarsenRating.ts";

// Where the green/red behind a rating starts and goes full: red under the
// first, fading out by the second; green from the third, full at the fourth.
export type RatingsColorThresholds = readonly [number, number, number, number];

export const PRO_RATINGS_COLOR: RatingsColorThresholds = [25, 45, 55, 75];

// College players are coloured against college players, so a top college
// player reads as green as a top pro. Each rating's college thresholds are its
// pro thresholds carried over by the line that lays the college spread (10th
// to 90th percentile) on the pro roster spread, fitted on a 3-season default
// pro + college sim (src/test/college/ratingsSpreadProbe.test.ts). Height
// doesn't grow in college, so it keeps the pro scale.
const COLLEGE_RATINGS_COLOR: Record<string, RatingsColorThresholds> = {
	ovr: [-3, 15, 25, 43],
	pot: [-12, 18, 33, 63],
	hgt: [25, 45, 55, 75],
	stre: [-1, 20, 31, 51],
	spd: [9, 29, 39, 59],
	jmp: [13, 32, 41, 60],
	endu: [-2, 17, 27, 46],
	ins: [5, 23, 32, 49],
	dnk: [2, 22, 32, 52],
	ft: [2, 21, 30, 48],
	fg: [3, 22, 31, 50],
	tp: [3, 22, 31, 49],
	oiq: [-3, 17, 27, 47],
	diq: [-3, 17, 28, 49],
	drb: [1, 22, 33, 54],
	pss: [1, 23, 34, 56],
	reb: [5, 25, 35, 55],
};

// (A rating with no college line of its own, in a sport without a college
// level, keeps the pro scale.)
export const ratingsColorThresholds = (
	level: RatingsLevel | undefined,
	rating: string | undefined,
): RatingsColorThresholds =>
	(level === "college" && rating !== undefined
		? COLLEGE_RATINGS_COLOR[rating]
		: undefined) ?? PRO_RATINGS_COLOR;
