import { idb } from "../db/index.ts";
import { g } from "../util/index.ts";
import { defineView } from "../util/defineView.ts";
import { validateSeason } from "../util/processInputs.ts";
import { team } from "../core/index.ts";
import type { RouteParams } from "../../ui/router/types.ts";
import { PLAYER } from "../../common/constants.ts";
import { schoolTid } from "../../common/college.ts";
import type { SchoolSeason } from "../../common/collegeTypes.ts";
import { ROSTER_MAX } from "../core/collegeLevel/recruiting.ts";
import { nilBudgetOf } from "../core/collegeLevel/athleticDirector.ts";

const processInputs = (params: RouteParams<"leagueFinances">) => ({
	season: validateSeason(params.season),
	// The college level: schools read as teams, NIL where a team has its
	// payroll, NIL budget room where it has cap space.
	college: params.type === "college" && !!g.get("collegeLevel"),
});

export default defineView({
	id: "leagueFinances",
	processInputs,
	load: async ({ inputs, updateEvents, prevInputs }) => {
		if (
			updateEvents.has("firstRun") ||
			(inputs.season === g.get("season") &&
				(updateEvents.has("gameSim") || updateEvents.has("newPhase"))) ||
			prevInputs?.season !== inputs.season ||
			prevInputs.college !== inputs.college
		) {
			const { college } = inputs;
			const current = inputs.season === g.get("season");
			const players = college
				? (await idb.cache.players.indexGetAll("playersByTid", PLAYER.COLLEGE))
						.filter((p) => p.school && p.school.year0 <= inputs.season)
						.map((p) => ({ tid: schoolTid(p.school!.sid) }))
				: await idb.cache.players.indexGetAll("playersByTid", [0, Infinity]);
			const schools = college
				? new Map(
						(await idb.cache.schools.getAll()).map((s) => [
							schoolTid(s.sid),
							s,
						]),
					)
				: undefined;

			const teams = (
				await team.getFormattedAll({
					attrs: ["tid", "budget"],
					seasonAttrs: [
						"att",
						"revenue",
						"profit",
						"cash",
						"payrollOrSalaryPaid",
						"pop",
						"abbrev",
						"tid",
						"region",
						"name",
						"imgURL",
						"imgURLSmall",
						"expenseLevels",
					],
					season: inputs.season,
					college,
				})
			).map((t) => {
				const rosterSpots =
					(college ? (current ? ROSTER_MAX : 0) : g.get("maxRosterSize")) -
					(college && !current
						? 0
						: players.filter((p) => p.tid === t.tid).length);

				return {
					...t,
					rosterSpots,
				};
			});

			// A school's NIL budget left (millions): this season's budget, or
			// the one kept on a past season's row.
			if (schools) {
				for (const t of teams) {
					const s = schools.get(t.tid);
					const ts = current
						? undefined
						: ((await idb.merged.teamSeasons.getByTidSeason(
								t.tid,
								inputs.season,
							)) as SchoolSeason | undefined);
					const nilBudget = current
						? s
							? nilBudgetOf(s)
							: undefined
						: ts?.nilBudget;
					(t as { nilSpace?: number }).nilSpace =
						nilBudget === undefined
							? undefined
							: nilBudget / 1000 - t.seasonAttrs.payrollOrSalaryPaid;
				}
			}

			return {
				college,
				season: inputs.season,
				teams,
			};
		}
	},
});
