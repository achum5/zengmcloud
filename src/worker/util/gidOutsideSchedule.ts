import { COLLEGE_GID_MIN } from "../../common/collegeGid.ts";
import { randInt } from "../../common/random.ts";

// A game id for a game on no schedule (an exhibition, a scrimmage): one of its
// own each time, never one a league gives its games - and, as those, over
// COLLEGE_GID_MIN only for a game on a school's floor, since the 3D game knows
// a college game (its lines, its bench, its clocks) by its id.
export const gidOutsideSchedule = (college: boolean) =>
	college
		? randInt(COLLEGE_GID_MIN, 10 * COLLEGE_GID_MIN - 1)
		: randInt(COLLEGE_GID_MIN / 10, COLLEGE_GID_MIN - 1);
