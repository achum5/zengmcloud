import type { RouteParams } from "../../ui/router/types.ts";
import { defineView } from "../util/defineView.ts";
import { validateSeason } from "../util/processInputs.ts";
import { getSchoolSeasons } from "../core/collegeLevel/read.ts";
import { schoolPageData } from "./collegeShared.ts";

// Every conference's standings: conference record first, as college
// standings are.

const processInputs = (params: RouteParams<"collegeStandings">) => {
	const cid = Number.parseInt(String(params.cid ?? ""));
	return {
		season: validateSeason(params.season),
		cid: Number.isNaN(cid) ? ("all" as const) : cid,
	};
};

export default defineView({
	id: "collegeStandings",
	processInputs,
	load: async ({ inputs: { season, cid }, updateEvents, prevInputs }) => {
		if (
			!updateEvents.has("firstRun") &&
			!updateEvents.has("gameSim") &&
			!updateEvents.has("newPhase") &&
			season === prevInputs?.season &&
			cid === prevInputs?.cid
		) {
			return;
		}

		const { schools, confs, ranks } = await schoolPageData(season);
		const rows = (await getSchoolSeasons(season)).map((ss) => {
			const s = schools.get(ss.sid);
			return {
				sid: ss.sid,
				cid: ss.cid,
				abbrev: s?.abbrev ?? "",
				region: s?.region ?? "",
				name: s?.name ?? "",
				rank: ranks.get(ss.sid),
				won: ss.won,
				lost: ss.lost,
				wonConf: ss.wonConf,
				lostConf: ss.lostConf,
				wonHome: ss.wonHome,
				lostHome: ss.lostHome,
				wonAway: ss.wonAway,
				lostAway: ss.lostAway,
				pts: ss.pts,
				oppPts: ss.oppPts,
				gp: ss.gp,
				streak: ss.streak,
			};
		});

		const pct = (won: number, lost: number) =>
			won + lost > 0 ? won / (won + lost) : 0;
		const conferences = [...confs.values()]
			.filter((conf) => cid === "all" || conf.cid === cid)
			.map((conf) => {
				const confRows = rows
					.filter((row) => row.cid === conf.cid)
					.sort(
						(a, b) =>
							pct(b.wonConf, b.lostConf) - pct(a.wonConf, a.lostConf) ||
							b.wonConf - a.wonConf ||
							pct(b.won, b.lost) - pct(a.won, a.lost) ||
							a.region.localeCompare(b.region),
					);
				const leader = confRows[0];
				return {
					cid: conf.cid,
					name: conf.name,
					abbrev: conf.abbrev,
					rows: confRows.map((row) => ({
						...row,
						// Games back in conference play.
						gb: leader
							? (leader.wonConf -
									row.wonConf +
									(row.lostConf - leader.lostConf)) /
								2
							: 0,
					})),
				};
			})
			.filter((conf) => conf.rows.length > 0);

		return {
			season,
			cid,
			conferences,
			confOptions: [...confs.values()].map((conf) => ({
				cid: conf.cid,
				name: conf.name,
				abbrev: conf.abbrev,
			})),
		};
	},
});
