import { defineView } from "../util/defineView.ts";
import { g } from "../util/index.ts";
import { getMilestoneWatch } from "../util/milestoneWatch.ts";
import type { RouteParams } from "../../ui/router/types.ts";
import { getCollegeMilestoneWatch } from "./collegeMilestoneWatch.ts";

const processInputs = (params: RouteParams<"milestoneWatch">) => ({
	// College careers (collegeMilestoneWatch.ts).
	college: params.type === "college" && !!g.get("collegeLevel"),
});

export default defineView({
	id: "milestoneWatch",
	processInputs,
	load: async ({ inputs, prevInputs, updateEvents }) => {
		if (
			updateEvents.has("firstRun") ||
			updateEvents.has("gameSim") ||
			updateEvents.has("playerMovement") ||
			updateEvents.has("newPhase") ||
			updateEvents.has("liveGames") ||
			inputs.college !== prevInputs?.college
		) {
			if (inputs.college) {
				return getCollegeMilestoneWatch();
			}
			return {
				...(await getMilestoneWatch()),
				college: false,
				schoolTags: {} as Record<number, { abbrev: string; logo?: string }>,
			};
		}
	},
});
