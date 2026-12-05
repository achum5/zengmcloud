import { helpers, g } from "../util/index.ts";
import { DEFAULT_JERSEY } from "../../common/constants.ts";
import { orderBy } from "../../common/utils.ts";
import { defineView } from "../util/defineView.ts";
import { team } from "../core/index.ts";
import type { RouteParams } from "../../ui/router/types.ts";
import { schoolLogo } from "../../common/collegeLogo.ts";
import { sidOfTid } from "../../common/college.ts";
import { idb } from "../db/index.ts";

// The college level's conferences still in use, as the pro confs.
export const activeCollegeConfs = () =>
	(g.get("collegeConfs") ?? [])
		.filter((conf) => !conf.retired)
		.map((conf) => ({
			cid: conf.cid,
			name: conf.name,
			abbrev: conf.abbrev,
			imgURL: conf.imgURL,
			tier: conf.tier,
		}));

// The season under way keeps its conferences (manage.ts).
export const collegeConfChangesNextSeason = async () =>
	(await idb.merged.teamSeasons.getAll({ collegeSeason: g.get("season") }))
		.length > 0;

// Schools on the edit forms: their own logo fields (the built-in letter mark
// shows when a school has none, its field left empty), the mark beside it,
// and the prestige a school has where a team has none.
export const withSchoolLooks = async <T extends { tid: number }>(
	teams: T[],
) => {
	const schools = new Map(
		(await idb.cache.schools.getAll()).map((s) => [s.sid, s]),
	);
	return teams.map((t) => {
		const s = schools.get(sidOfTid(t.tid))!;
		return {
			...t,
			imgURL: s.imgURL ?? "",
			imgURLSmall: s.imgURLSmall ?? "",
			logo: schoolLogo(s),
			jersey: DEFAULT_JERSEY,
			prestige: s.prestige,
			homeCity: "",
		};
	});
};

const processInputs = (params: RouteParams<"manageTeams">) => ({
	college: params.type === "college",
});

export default defineView({
	id: "manageTeams",
	processInputs,
	load: async ({ inputs }) => {
		// The college level (/college): the schools as the teams, each
		// conference its own one division.
		const college = inputs.college && !!g.get("collegeLevel");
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
				college,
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

		if (college) {
			const confs = activeCollegeConfs();
			return {
				autoRelocate: false,
				college: true as const,
				confChangesNextSeason: await collegeConfChangesNextSeason(),
				confs,
				divs: confs.map((conf) => ({
					did: conf.cid,
					cid: conf.cid,
					name: conf.name,
				})),
				teams: orderBy(await withSchoolLooks(teams), ["region", "name"]),
			};
		}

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
