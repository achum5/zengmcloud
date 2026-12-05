import { idb } from "../../db/index.ts";
import { portalRules, startPortalListMidway } from "./portal.ts";
import { schoolRecruitAction, type SchoolRecruitAction } from "./recruiting.ts";
import { openStayFor } from "./stay.ts";

// A coach's move on the Recruiting page: the high school class, or the
// transfer portal in the offseason.
export const collegeBoardAction = async (action: SchoolRecruitAction) => {
	if (action.type === "coach") {
		const result = await schoolRecruitAction(action);
		if (!result.error && action.sid !== undefined) {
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
