import { schoolTid } from "../../../common/college.ts";
import type { Player } from "../../../common/types.ts";
import { g, logEvent } from "../../util/index.ts";
import { userSchoolTids } from "./shownSchool.ts";
import {
	awardText,
	playerLink,
	schoolAbbrevLink,
} from "../../util/collegeEventText.ts";

// The college level's own awards' news, as the pros' ("award"), on its
// schools: the national and conference tournaments' Most Outstanding
// Players (postseason.ts), which BBGM has no award for. (The rest of its
// awards, its feats and its Hall of Fame are logged by BBGM's own code.)
export const logAward = async (
	p: Player,
	sid: number,
	award: string,
	{ team = false, score }: { team?: boolean; score: number },
) => {
	const tid = schoolTid(sid);
	await logEvent({
		type: "award",
		text: awardText(
			playerLink(p),
			schoolAbbrevLink(tid, g.get("season")),
			award,
			team,
		),
		showNotification: userSchoolTids().has(tid),
		pids: [p.pid],
		tids: [tid],
		score,
	});
};
