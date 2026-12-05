import { getLiveShown } from "../util/liveGameShown.ts";
import { idb } from "../db/index.ts";
import { g } from "../util/index.ts";
import type { TeamSeason, Player } from "../../common/types.ts";
import addFirstNameShort from "../util/addFirstNameShort.ts";
import {
	getHistoryPlayerProcessor,
	getHistoryTeam,
	historyStats,
} from "./teamHistory.ts";
import { getPlayoffsByConfBySeason } from "./frivolitiesTeamSeasons.ts";
import { defineView } from "../util/defineView.ts";
import type { RouteParams } from "../../ui/router/types.ts";
import { collegeCoachHistory } from "./collegeCoachHistory.ts";

export default defineView({
	id: "gmHistory",
	// gm_history/college: the schools this device's user coached
	// (collegeCoachHistory.ts).
	processInputs: (params: RouteParams<"gmHistory">) => ({
		college: params.level === "college" && !!g.get("collegeLevel"),
	}),
	load: async ({ inputs, prevInputs, updateEvents }) => {
		if (
			updateEvents.has("firstRun") ||
			updateEvents.has("gameSim") ||
			updateEvents.has("gameAttributes") ||
			inputs.college !== prevInputs?.college
		) {
			if (inputs.college) {
				// (Its players in the shape the page takes, as a school's Team
				// History is.)
				return (await collegeCoachHistory()) as never;
			}

			// (A game still being played live on somebody's screen isn't in this
			// season's line yet.)
			const liveShown = await getLiveShown();
			const seasonsByTid: Record<number, Set<number>> = {};
			const teamSeasonsByTeam: TeamSeason[][] = [];
			let prevTid: number | undefined;
			for (
				let season = g.get("startingSeason");
				season <= g.get("season");
				season++
			) {
				const tid = g.get("userTid", season);
				if (tid !== prevTid) {
					prevTid = tid;
					teamSeasonsByTeam.push([]);
				}

				const tsStored = await idb.merged.teamSeasons.getByTidSeason(
					tid,
					season,
				);
				const ts =
					tsStored && liveShown ? liveShown.teamSeason(tsStored) : tsStored;
				if (ts) {
					teamSeasonsByTeam.at(-1)!.push(ts);

					if (!seasonsByTid[ts.tid]) {
						seasonsByTid[ts.tid] = new Set();
					}
					seasonsByTid[ts.tid]!.add(season);
				}
			}

			const playoffsByConfBySeason = await getPlayoffsByConfBySeason();
			const teamHistories = [];
			for (const teamSeasons of teamSeasonsByTeam) {
				const group = getHistoryTeam(teamSeasons, playoffsByConfBySeason);

				// This is to filter out when tid is DOES_NOT_EXIST when realStats=="all"
				if (group.history.length > 0) {
					teamHistories.push(group);
				}
			}
			teamHistories.reverse();

			const allTeamSeasons = teamSeasonsByTeam.flat();

			const tids = new Set(allTeamSeasons.map((ts) => ts.tid));

			const teamHistory = getHistoryTeam(
				allTeamSeasons,
				playoffsByConfBySeason,
			);
			const processPlayer = getHistoryPlayerProcessor(
				allTeamSeasons,
				teamHistory.history,
				true,
				liveShown,
			);

			// Only keep stats from the user's seasons. This makes a new object, so the player in the cache is not changed.
			const getRow = (p: Player) =>
				processPlayer({
					...p,
					stats: p.stats.filter((row) =>
						seasonsByTid[row.tid]?.has(row.season),
					),
				});

			let players;

			// Use statsTids to search for players, unless there are so many teams that it's maybe not worth it
			if (tids.size <= g.get("numTeams") / 2) {
				players = [];
				const pids = new Set<number>();
				for (const tid of tids) {
					// A player who played for several of these teams is found for each one, but only processed the first time. Players with no row are processed again, which is fine because they'll have no row again.
					const playersTid = (
						await idb.merged.players.getAll(
							{ statsTid: tid },
							{
								filter: (p) => !pids.has(p.pid),
								map: getRow,
							},
						)
					).filter((p) => p !== undefined);
					for (const p of playersTid) {
						players.push(p);
						pids.add(p.pid);
					}
				}
			} else {
				players = (
					await idb.merged.players.getAll(undefined, {
						filter: (p) => p.statsTids.some((tid) => tids.has(tid)),
						map: getRow,
					})
				).filter((p) => p !== undefined);
			}

			return {
				...teamHistory,
				players: addFirstNameShort(players),
				stats: historyStats,
				teamHistories,
				college: false,
				tid: undefined as number | undefined,
			};
		}
	},
});
