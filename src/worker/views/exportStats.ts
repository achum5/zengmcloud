import { g } from "../util/index.ts";
import { defineView } from "../util/defineView.ts";
import type { RouteParams } from "../../ui/router/types.ts";
import { firstCollegeSeason } from "../core/collegeLevel/read.ts";

export default defineView({
	id: "exportStats",
	// export_stats/college: the college level's stat lines and box scores
	// (the pro CSVs at the college level), from the first college season.
	processInputs: (params: RouteParams<"exportStats">) => ({
		college: params.level === "college" && !!g.get("collegeLevel"),
	}),
	load: ({ inputs, prevInputs, updateEvents }) => {
		if (
			updateEvents.has("firstRun") ||
			updateEvents.has("newPhase") ||
			inputs.college !== prevInputs?.college
		) {
			const options = [
				{
					key: "all",
					val: "All Seasons",
				},
			];

			for (
				let season = inputs.college
					? firstCollegeSeason()
					: g.get("startingSeason");
				season <= g.get("season");
				season++
			) {
				options.push({
					key: String(season),
					val: `${season} season`,
				});
			}

			return {
				college: inputs.college,
				seasons: options,
			};
		}
	},
});
