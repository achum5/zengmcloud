import type { RouteParams } from "../../ui/router/types.ts";
import { defineView } from "../util/defineView.ts";
import { g } from "../util/index.ts";

// Frivolities: frivolities/college lists the ones the college level has
// (school seasons, Roster Continuity by conference).
export default defineView({
	id: "frivolities",
	processInputs: (params: RouteParams<"frivolities">) => ({
		college: params.level === "college" && !!g.get("collegeLevel"),
	}),
	load: async ({ inputs, prevInputs, updateEvents }) => {
		if (
			updateEvents.has("firstRun") ||
			inputs.college !== prevInputs?.college
		) {
			return { college: inputs.college };
		}
	},
});
