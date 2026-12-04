import type { RouteParams } from "../../ui/router/types.ts";
import { g } from "../util/index.ts";
import { defineView } from "../util/defineView.ts";
import { validateSeason } from "../util/processInputs.ts";
import { getSchoolSeasons } from "../core/collegeLevel/read.ts";
import { schoolPageData } from "./collegeShared.ts";

// The Top 25, with each school's movement since the poll before. Past
// seasons show their final poll.

const processInputs = (params: RouteParams<"collegeTop25">) => ({
	season: validateSeason(params.season),
});

export default defineView({
	id: "collegeTop25",
	processInputs,
	load: async ({ inputs: { season }, updateEvents, prevInputs }) => {
		if (
			!updateEvents.has("firstRun") &&
			!updateEvents.has("gameSim") &&
			!updateEvents.has("newPhase") &&
			season === prevInputs?.season
		) {
			return;
		}

		const { schools, confs } = await schoolPageData(season);
		const seasonRows = new Map(
			(await getSchoolSeasons(season)).map((ss) => [ss.sid, ss]),
		);

		const polls = g.get("schoolPolls");
		let current: number[] = [];
		let previous: number[] | undefined;
		let week: number | undefined;
		let final = false;
		if (polls?.season === season && polls.weeks.length > 0) {
			current = polls.weeks.at(-1)!.sids;
			previous = polls.weeks.at(-2)?.sids;
			week = polls.weeks.length - 1;
			final = !!polls.weeks.at(-1)!.final;
		} else {
			current = [...seasonRows.values()]
				.filter((ss) => ss.rank !== undefined)
				.sort((a, b) => a.rank! - b.rank!)
				.map((ss) => ss.sid);
			final = current.length > 0;
		}

		const rows = current.map((sid, i) => {
			const s = schools.get(sid);
			const ss = seasonRows.get(sid);
			const prevIndex = previous ? previous.indexOf(sid) : -1;
			return {
				rank: i + 1,
				sid,
				abbrev: s?.abbrev ?? "",
				region: s?.region ?? "",
				name: s?.name ?? "",
				conf: confs.get(s?.cid ?? -1)?.abbrev ?? "",
				won: ss?.won ?? 0,
				lost: ss?.lost ?? 0,
				prevRank: previous
					? prevIndex >= 0
						? prevIndex + 1
						: null
					: undefined,
			};
		});

		// Fell out since the last poll.
		const droppedOut = previous
			? previous
					.filter((sid) => !current.includes(sid))
					.map((sid) => ({
						sid,
						abbrev: schools.get(sid)?.abbrev ?? "",
						region: schools.get(sid)?.region ?? "",
					}))
			: [];

		return { season, week, final, rows, droppedOut };
	},
});
