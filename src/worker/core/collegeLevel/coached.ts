import { sidOfTid } from "../../../common/college.ts";
import g from "../../util/g.ts";

// A school someone here coaches and runs himself (not handed to the
// computer: recruiting's auto). Its lineup, playing time, rotation plan and
// Play Through Injuries are his, as a user's pro team's are (game/loadTeams.ts
// processTeam); a computer school's are the computer's.
export const coachesSchool = (
	s:
		| { tid: number; sid?: number; recruiting?: { auto?: boolean } }
		| undefined,
) =>
	!!s &&
	(g.get("collegeUserSids") ?? []).includes(s.sid ?? sidOfTid(s.tid)) &&
	!s.recruiting?.auto;
