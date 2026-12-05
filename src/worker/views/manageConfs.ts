import { actualPhase } from "../util/actualPhase.ts";
import { g } from "../util/index.ts";
import { defineView } from "../util/defineView.ts";
import { team } from "../core/index.ts";
import { orderBy } from "../../common/utils.ts";
import type { RouteParams } from "../../ui/router/types.ts";
import {
	activeCollegeConfs,
	collegeConfChangesNextSeason,
	withSchoolLooks,
} from "./manageTeams.ts";

const processInputs = (params: RouteParams<"manageConfs">) => ({
	college: params.type === "college",
});

export default defineView({
	id: "manageConfs",
	processInputs,
	load: async ({ inputs }) => {
		// The college level (/college): the schools as the teams (schools
		// read as teams), each conference its own one division (did = cid),
		// which the page leaves out.
		const college = inputs.college && !!g.get("collegeLevel");
		const collegeConfs = college ? activeCollegeConfs() : [];
		const initialConfs = college ? collegeConfs : g.get("confs");
		const initialDivs = college
			? collegeConfs.map((conf) => ({
					did: conf.cid,
					cid: conf.cid,
					name: conf.name,
				}))
			: g.get("divs");

		const initialTeams = await team.getFormattedAll({
			attrs: [
				"abbrev",
				"region",
				"name",
				"pop",
				"tid",
				"cid",
				"did",
				"imgURL",
				"imgURLSmall",
				"stadiumCapacity",
				"jersey",
				"colors",
			],
			active: true,
			college,
		});

		// Account for invalid divs, if they somehow exist - is this necessary??
		/*const divsByDid = groupByUnique(initialDivs, "did");
	for (const t of initialTeams) {
		const div = divsByDid[t.did];
		if (!div) {
			const newDiv = initialDivs.at(-1)!;
			t.did = newDiv.did;
			t.cid = newDiv.cid;
		} else {
			t.cid = div.cid;
		}
	}*/

		if (college) {
			const all = g.get("collegeConfs") ?? [];
			return {
				actualPhase: actualPhase(),
				autoRelocate: false,
				college: true as const,
				confChangesNextSeason: await collegeConfChangesNextSeason(),
				// A conference added gets a cid no conference ever had.
				firstFreeCid: Math.max(-1, ...all.map((conf) => conf.cid)) + 1,
				initialConfs,
				initialDivs,
				initialTeams: orderBy(await withSchoolLooks(initialTeams), [
					"region",
					"name",
				]),
			};
		}

		return {
			actualPhase: actualPhase(),
			autoRelocate: !!g.get("autoRelocate"),
			college: false as const,
			initialConfs,
			initialDivs,
			initialTeams,
		};
	},
});
