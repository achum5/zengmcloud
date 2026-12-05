import { defineView } from "../util/defineView.ts";
import { g } from "../util/index.ts";
import { getMilestoneWatch } from "../util/milestoneWatch.ts";
import type { RouteParams } from "../../ui/router/types.ts";
import { isSchoolTid, sidOfTid } from "../../common/college.ts";
import { schoolLogo } from "../../common/collegeLogo.ts";
import { getSchools } from "../core/collegeLevel/read.ts";

const processInputs = (params: RouteParams<"milestoneWatch">) => ({
	// The college level: college careers, schools as teams.
	college: params.type === "college" && !!g.get("collegeLevel"),
});

// The schools among the players shown, with their logos (the page's team
// tags; pro teams come from teamInfoCache).
const schoolTagsOf = async (
	out: Awaited<ReturnType<typeof getMilestoneWatch>>,
) => {
	const tids = new Set<number>();
	const note = (row: { tid?: number } | undefined) => {
		if (row?.tid !== undefined && isSchoolTid(row.tid)) {
			tids.add(row.tid);
		}
	};
	for (const row of [...out.round, ...out.pace]) {
		note(row);
	}
	for (const { rows } of out.chase) {
		for (const row of rows) {
			note(row);
			note(row.next);
			note(row.behind);
		}
	}
	const schoolTags: Record<number, { abbrev: string; logo?: string }> = {};
	if (tids.size > 0) {
		const schools = await getSchools();
		for (const tid of tids) {
			const s = schools.get(sidOfTid(tid));
			if (s) {
				schoolTags[tid] = {
					abbrev: s.abbrev,
					logo: s.imgURLSmall ?? schoolLogo(s),
				};
			}
		}
	}
	return schoolTags;
};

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
			const out = await getMilestoneWatch(inputs.college ? "college" : "pro");
			return {
				...out,
				college: inputs.college,
				schoolTags: await schoolTagsOf(out),
			};
		}
	},
});
