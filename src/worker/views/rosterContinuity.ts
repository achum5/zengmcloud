import { confsByName } from "../../common/confs.ts";
import { shownSchoolSid } from "../core/collegeLevel/shownSchool.ts";
import { idb } from "../db/index.ts";
import { g, helpers } from "../util/index.ts";
import { orderBy, range } from "../../common/utils.ts";
import { defineView } from "../util/defineView.ts";
import type { RouteParams } from "../../ui/router/types.ts";
import { isSchoolTid, schoolTid } from "../../common/college.ts";
import {
	getCollegeSeasonPlayers,
	firstCollegeSeason,
} from "../core/collegeLevel/read.ts";

// Range includes both seasonStart and seasonEnd
export async function* iterateActivePlayersSeasonRange(
	seasonStart: number,
	seasonEnd: number,

	// "all" will return all active players each season. So a player who played 5 years in the range will be returned in 5 different players lists.
	// "unique" will only return the player once, the first time they appear. This is useful if you're computing career stats or something for these players, and filtering them so the end result doesn't include everyone. Then it's basically scanning all players who played in this range, without reading them all into memory at once.
	type: "all" | "unique",
) {
	// Start with players who were drafted before seasonStart - if seasonStart is startingSeason, this would be faster to use draftYear index only, but using activeSeason is faster if we're doing some arbitrary start that is not startingSeason
	let players = (
		await idb.merged.players.getAll({ activeSeason: seasonStart })
	).filter((p) => p.draft.year < seasonStart);

	for (let season = seasonStart; season <= seasonEnd; season++) {
		if (season > seasonStart) {
			const rookies = await idb.merged.players.getAll({
				draftYear: season - 1,
			});

			if (type === "all") {
				// Remove players who retired after the previous season
				players = players.filter((p) => p.retiredYear >= season);
			} else {
				// Remove all players, since last iteration would have already sent them through
				players = [];
			}

			players = [
				// Remove players who retired after the previous season
				...players.filter((p) => p.retiredYear >= season),

				// Add rookies
				...rookies,
			];
		}

		yield { players, season };
	}
}

// The same, for the college level: everyone who played for a school each
// season (their college rows).
async function* iterateCollegePlayersSeasonRange(
	seasonStart: number,
	seasonEnd: number,
) {
	for (let season = seasonStart; season <= seasonEnd; season++) {
		const players = [
			...new Map(
				(await getCollegeSeasonPlayers(season)).map(({ p }) => [p.pid, p]),
			).values(),
		];
		yield { players, season };
	}
}

// The college level's teams on the page: one conference's schools (365
// columns wouldn't fit), the user's by default.
const collegeTeams = async (cidInput: number | undefined) => {
	const confs = (g.get("collegeConfs") ?? []).filter((conf) => !conf.retired);
	const schools = await idb.cache.schools.getAll();
	const userSid = shownSchoolSid();
	const userSchool = schools.find((s) => s.sid === userSid);
	const cid =
		cidInput !== undefined && confs.some((conf) => conf.cid === cidInput)
			? cidInput
			: (userSchool?.cid ?? confs[0]?.cid ?? 0);
	const confSchools = schools.filter((s) => s.cid === cid);
	return {
		tids: confSchools.map((s) => schoolTid(s.sid)),
		abbrevs: confSchools.map((s) => s.abbrev),
		userAbbrev: userSchool?.abbrev ?? "",
		cid,
		confs: confsByName(confs).map((conf) => ({
			cid: conf.cid,
			name: conf.name,
		})),
	};
};

export default defineView({
	id: "rosterContinuity",
	// The college level: frivolities/roster_continuity/college[/<cid>], one
	// conference's schools.
	processInputs: (params: RouteParams<"rosterContinuity">) => ({
		college: params.level === "college" && !!g.get("collegeLevel"),
		cid:
			params.cid !== undefined && /^\d+$/.test(params.cid)
				? Number.parseInt(params.cid)
				: undefined,
	}),
	load: async ({
		inputs,
		prevInputs,
		updateEvents,
	}): Promise<
		| {
				college: boolean;
				abbrevs: string[];
				seasons: (number | undefined)[][];
				userAbbrev: string;
				cid?: number;
				confs?: { cid: number; name: string }[];
		  }
		| undefined
	> => {
		if (
			updateEvents.has("firstRun") ||
			updateEvents.has("gameSim") ||
			updateEvents.has("playerMovement") ||
			inputs.college !== prevInputs?.college ||
			inputs.cid !== prevInputs?.cid
		) {
			// The teams on the page, by their place in this list (a team's tid,
			// or a school's).
			const college = inputs.college
				? await collegeTeams(inputs.cid)
				: undefined;
			const tids = college ? college.tids : range(g.get("numTeams"));
			const indexOfTid = new Map(tids.map((tid, i) => [tid, i]));

			const seasons: (number | undefined)[][] = [];
			let prevMinutesAll: Map<number, number>[] | undefined;

			// Start with players who were drafted before startingSeason - would be faster to use draftYear index only
			for await (const { players, season } of college
				? iterateCollegePlayersSeasonRange(
						firstCollegeSeason(),
						g.get("season"),
					)
				: iterateActivePlayersSeasonRange(
						g.get("startingSeason"),
						g.get("season"),
						"all",
					)) {
				// Can't use idb.merged.players easily because it doesn't elegantly handle when a player plays for two teams in a season
				const minutesAll = tids.map(() => new Map<number, number>());

				for (const p of players) {
					for (const ps of p.stats) {
						const i = indexOfTid.get(ps.tid);
						if (
							ps.season === season &&
							!ps.playoffs &&
							i !== undefined &&
							// (A school's tid only from its college rows.)
							isSchoolTid(ps.tid) === !!college
						) {
							const min = minutesAll[i]!.get(p.pid) ?? 0;
							minutesAll[i]!.set(p.pid, min + (ps.min ?? 0));
						}
					}
				}

				if (prevMinutesAll) {
					// compare against previous season
					seasons.push(
						await Promise.all(
							minutesAll.map(async (minutes, i) => {
								if (!prevMinutesAll) {
									throw new Error("undefined prevMinutesAll");
								}
								const prevMinutes = prevMinutesAll[i]!;
								let sumMinutes = 0;
								let sumMinutesContinuity = 0;

								for (const [pid, min] of minutes) {
									sumMinutes += min;

									if (prevMinutes.has(pid)) {
										sumMinutesContinuity += min;
									}
								}

								if (sumMinutesContinuity === 0) {
									// Is it really 0, or did team not exist for one of these seasons?
									const teamSeasons = await idb.merged.teamSeasons.getAll({
										tid: tids[i]!,
										seasons: [season - 1, season],
									});
									if (teamSeasons.length < 2) {
										return undefined;
									}
								}

								if (sumMinutes === 0) {
									// Season probably hasn't started yet
									return 1;
								}

								return sumMinutesContinuity / sumMinutes;
							}),
						),
					);
				}
				prevMinutesAll = minutesAll;
			}

			const abbrevs = college
				? college.abbrevs
				: g.get("teamInfoCache").map((t) => t.abbrev);

			// Keep track of tids, sorted alphabetically by abbrev, adding any new ones (again sorted) to the end each year
			const tidsSorted: number[] = [];
			for (const season of seasons) {
				const tidsSortedSeasonSet = new Set<number>();
				for (let tid = 0; tid < season.length; tid++) {
					if (season[tid] !== undefined) {
						tidsSortedSeasonSet.add(tid);
					}
				}

				const tidsSortedSeason = orderBy(
					Array.from(tidsSortedSeasonSet).filter(
						(tid) => !tidsSorted.includes(tid),
					),
					(tid) => abbrevs[tid]!,
				);
				tidsSorted.push(...tidsSortedSeason);
			}

			const remainingTids = [];
			for (let tid = 0; tid < abbrevs.length; tid++) {
				if (!tidsSorted.includes(tid)) {
					remainingTids.push(tid);
				}
			}
			if (remainingTids.length > 0) {
				const tidsSortedSeason = orderBy(remainingTids, (tid) => abbrevs[tid]!);
				tidsSorted.push(...tidsSortedSeason);
			}

			// Actually reorder all
			const abbrevsSorted = tidsSorted.map((tid) => abbrevs[tid]!);
			const seasonsSorted = seasons.map((season) =>
				tidsSorted.map((tid) => season[tid]),
			);

			seasonsSorted.reverse();

			if (college) {
				return {
					college: true,
					abbrevs: abbrevsSorted,
					seasons: seasonsSorted,
					userAbbrev: college.userAbbrev,
					cid: college.cid,
					confs: college.confs,
				};
			}

			return {
				college: false,
				abbrevs: abbrevsSorted,
				seasons: seasonsSorted,
				userAbbrev: helpers.getAbbrev(g.get("userTid")),
			};
		}
	},
});
