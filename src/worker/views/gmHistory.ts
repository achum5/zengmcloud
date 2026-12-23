import { getLiveShown } from "../util/liveGameShown.ts";
import { idb } from "../db/index.ts";
import { g } from "../util/index.ts";
import type { TeamSeason, Player } from "../../common/types.ts";
import addFirstNameShort from "../util/addFirstNameShort.ts";
import {
	getHistoryPlayerProcessor,
	getHistoryTeam,
	historyStats,
	schoolTitles,
} from "./teamHistory.ts";
import { getPlayoffsByConfBySeason } from "./frivolitiesTeamSeasons.ts";
import { defineView } from "../util/defineView.ts";
import type { RouteParams } from "../../ui/router/types.ts";
import { schoolTid } from "../../common/college.ts";
import { userSidIn } from "../core/collegeLevel/userSidHistory.ts";
import {
	firstCollegeSeason,
	getSchoolSeason,
} from "../core/collegeLevel/read.ts";

// The recruiting classes this device's user signed as a coach, latest first. A
// season's class signs once it's over: with the school he coaches the next.
const signedClasses = async () => {
	const classes = [];
	for (
		let season = g.get("season");
		season >= firstCollegeSeason() - 1;
		season--
	) {
		const sid = userSidIn(season + 1);
		const ss =
			sid === undefined ? undefined : await getSchoolSeason(sid, season);
		if (ss?.signed) {
			classes.push({
				season,
				tid: ss.tid,
				abbrev: ss.abbrev,
				region: ss.region,
				...ss.signed,
			});
		}
	}
	return classes;
};

export default defineView({
	id: "gmHistory",
	// gm_history/college: the schools this device's user coached
	// (userSidHistory), as a GM's teams.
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
			const { college } = inputs;

			// (A game still being played live on somebody's screen isn't in this
			// season's line yet.)
			const liveShown = await getLiveShown();
			const seasonsByTid: Record<number, Set<number>> = {};
			const teamSeasonsByTeam: TeamSeason[][] = [];
			let prevTid: number | undefined;
			for (
				let season = college ? firstCollegeSeason() : g.get("startingSeason");
				season <= g.get("season");
				season++
			) {
				let tid;
				if (college) {
					const sid = userSidIn(season);
					if (sid === undefined) {
						prevTid = undefined;
						continue;
					}
					tid = schoolTid(sid);
				} else {
					tid = g.get("userTid", season);
				}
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
				const group = {
					...getHistoryTeam(teamSeasons, playoffsByConfBySeason),
					// (The college's wording and its other titles.)
					school: college ? schoolTitles(teamSeasons) : undefined,
				};

				// This is to filter out when tid is DOES_NOT_EXIST when realStats=="all"
				if (group.history.length > 0) {
					teamHistories.push(group);
				}
			}
			teamHistories.reverse();

			const allTeamSeasons = teamSeasonsByTeam.flat();
			if (college && allTeamSeasons.length === 0) {
				return { errorMessage: "You haven't coached a school." } as never;
			}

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
				college ? "college" : "pro",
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
				classes: college ? await signedClasses() : [],
				players: addFirstNameShort(players),
				stats: historyStats,
				teamHistories,
				college,
				school: college ? schoolTitles(allTeamSeasons) : undefined,
				// (The school this device's user coaches now.)
				tid: (college && g.get("userSid") !== undefined
					? schoolTid(g.get("userSid")!)
					: undefined) as number | undefined,
			};
		}
	},
});
