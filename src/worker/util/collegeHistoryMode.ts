import { COLLEGE_SEASONS } from "../../common/college.ts";

// COLLEGE HISTORY'S SEASON, while one is played (collegeLevel/history.ts): a
// season before the schools arrived, played by the college engine with the
// league's own seasons put away. Nobody's watching it, so nothing pops up,
// no box score but the postseason's is kept whole (and none outlives the
// season), no replay or recap video is made, and the top bar is left alone.

let now: { season: number; to: number } | undefined;

// The season played, and the history's last.
export const setCollegeHistorySeason = (
	value: { season: number; to: number } | undefined,
) => {
	now = value;
};

export const inCollegeHistory = () => now !== undefined;

// A class College History doesn't make up: one at school when the schools
// arrived, so made of the league's own college players (and the pros
// drafted out of it before then).
export const historyClosedClass = (year0: number) =>
	now !== undefined && year0 > now.to - COLLEGE_SEASONS + 1;
