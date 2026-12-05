import { helpers, g } from "../util/index.ts";
import { DEFAULT_JERSEY } from "../../common/constants.ts";
import { orderBy } from "../../common/utils.ts";
import { defineView } from "../util/defineView.ts";
import { team } from "../core/index.ts";
import type { RouteParams } from "../../ui/router/types.ts";
import { collegeManageTeams } from "./collegeManage.ts";

const processInputs = (params: RouteParams<"manageTeams">) => ({
	college: params.type === "college",
});

export default defineView({
	id: "manageTeams",
	processInputs,
	load: async ({ inputs }) => {
		if (inputs.college && g.get("collegeLevel")) {
			return {
				autoRelocate: false,
				...(await collegeManageTeams()),
			};
		}

		const teams = (
			await team.getFormattedAll({
				attrs: [
					"tid",
					"abbrev",
					"region",
					"name",
					"imgURL",
					"imgURLSmall",
					"colors",
					"jersey",
					"jerseySkins",
					"helmet",
					"did",
					"pop",
					"stadiumCapacity",
					"disabled",
					"homeCity",
				],
				seasonAttrs: ["pop", "stadiumCapacity"],
				season: g.get("season"),
				addDummySeason: true,
			})
		).map((t) => {
			const pop = t.pop ?? t.seasonAttrs.pop;

			return {
				tid: t.tid,
				abbrev: t.abbrev,
				region: t.region,
				name: t.name,
				imgURL: t.imgURL,
				imgURLSmall: t.imgURLSmall ?? "",
				colors: t.colors,
				pop: helpers.localeParseFloat(pop.toFixed(6)),
				stadiumCapacity: t.stadiumCapacity ?? t.seasonAttrs.stadiumCapacity,
				jersey: t.jersey ?? DEFAULT_JERSEY,
				...(t.jerseySkins ? { jerseySkins: t.jerseySkins } : {}),
				// (Football's, for its 3D jerseys' preview.)
				...(t.helmet ? { helmet: t.helmet } : {}),
				did: t.did,
				disabled: t.disabled,
				// Shown only while it's for the team's current region.
				homeCity:
					t.homeCity && t.homeCity.region === t.region ? t.homeCity.city : "",
			};
		});

		return {
			autoRelocate: !!g.get("autoRelocate"),
			college: false as const,
			confs: g.get("confs"),
			divs: g.get("divs"),
			teams: orderBy(teams, [
				(t) => (t.disabled ? 1 : 0),
				"region",
				"name",
				"tid",
			]),
		};
	},
});
