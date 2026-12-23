import { idb } from "../../db/index.ts";
import { portalRules, startPortalListMidway } from "./portal.ts";
import { schoolRecruitAction, type SchoolRecruitAction } from "./recruiting.ts";
import { openStayFor } from "./stay.ts";
import { bringPlayersAlong } from "./coachMove.ts";
import { afterCoachMove, coachMoveError, lastCoachedSid } from "./carousel.ts";
import { g } from "../../util/index.ts";

// A coach's move on the Recruiting page: the high school class, or the
// transfer portal in the offseason.
export const collegeBoardAction = async (action: SchoolRecruitAction) => {
	if (action.type === "coach") {
		// BBGM's rules on switching (carousel.ts): an offer, God Mode, a
		// fired coach's new job, or with no school one of the worst.
		const error = await coachMoveError(action.sid);
		if (error !== undefined) {
			return { error };
		}
		const prevSid = g.get("userSid");
		// (Back from following to the school he left.)
		const returning =
			prevSid === undefined &&
			action.sid !== undefined &&
			action.sid === lastCoachedSid();
		const result = await schoolRecruitAction(action);
		if (result.error) {
			return result;
		}
		await afterCoachMove(prevSid, action.sid, returning);
		if (
			prevSid !== undefined &&
			action.sid !== undefined &&
			prevSid !== action.sid
		) {
			await bringPlayersAlong(prevSid, action.sid);
		}
		if (action.sid !== undefined) {
			await openStayFor(action.sid);
			await startPortalListMidway(action.sid);
		}
		return result;
	}
	if (action.type !== "auto") {
		const p = await idb.cache.players.get(action.pid);
		if (p?.recruit?.transfer) {
			return schoolRecruitAction(action, portalRules());
		}
	}
	return schoolRecruitAction(action);
};
