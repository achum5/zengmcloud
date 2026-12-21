import { getLiveShown } from "../util/liveGameShown.ts";
import { idb } from "../db/index.ts";
import { g, helpers } from "../util/index.ts";
import type { Player, GameAttributesLeague } from "../../common/types.ts";
import { defineView } from "../util/defineView.ts";
import addFirstNameShort from "../util/addFirstNameShort.ts";
import {
	CAREER_SUMMARY_STATS,
	extraStats,
	processPlayersHallOfFame,
} from "../util/processPlayersHallOfFame.ts";
import { processInputs } from "./player.ts";
import { player } from "../core/index.ts";
import { collegeLineName, schoolTid } from "../../common/college.ts";
import { collegeSchoolLink } from "../util/proCollege.ts";
import {
	getPlayerCollegeStats,
	getSchools,
} from "../core/collegeLevel/read.ts";

const getRelationText = (
	gender: GameAttributesLeague["gender"],
	generation: number,
	directLine: boolean,
	brother: boolean,
	spouse: boolean,
) => {
	if (generation === 0) {
		return directLine
			? "Self"
			: brother
				? helpers.getRelativeType(gender, "brother")
				: spouse
					? "Spouse"
					: "Cousin";
	}

	if (generation === 1) {
		return directLine
			? helpers.getRelativeType(gender, "father")
			: helpers.getRelativeType(gender, "uncle");
	}

	if (generation === 2) {
		return directLine
			? helpers.getRelativeType(gender, "grandfather")
			: `Great ${helpers.getRelativeType(gender, "uncle")}`;
	}

	if (generation === 3) {
		return directLine
			? `Great ${helpers.getRelativeType(gender, "grandfather")}`
			: `2nd Great ${helpers.getRelativeType(gender, "uncle")}`;
	}

	if (generation > 3) {
		if (directLine) {
			return `${helpers.ordinal(
				generation - 2,
			)} Great ${helpers.getRelativeType(gender, "grandfather")}`;
		} else {
			return `${helpers.ordinal(
				generation - 1,
			)} Great ${helpers.getRelativeType(gender, "uncle")}`;
		}
	}

	if (generation === -1) {
		return directLine
			? helpers.getRelativeType(gender, "son")
			: helpers.getRelativeType(gender, "nephew");
	}

	if (generation === -2) {
		return directLine
			? helpers.getRelativeType(gender, "grandson")
			: `Great ${helpers.getRelativeType(gender, "nephew")}`;
	}

	if (generation === -3) {
		return directLine
			? `Great ${helpers.getRelativeType(gender, "grandson")}`
			: `2nd Great ${helpers.getRelativeType(gender, "nephew")}`;
	}

	if (generation < -3) {
		if (directLine) {
			return `${helpers.ordinal(
				Math.abs(generation + 2),
			)} Great ${helpers.getRelativeType(gender, "grandson")}`;
		} else {
			return `${helpers.ordinal(
				Math.abs(generation + 1),
			)} Great ${helpers.getRelativeType(gender, "nephew")}`;
		}
	}

	return "???";
};

// The college level: a player still in school (or done there without
// reaching the pros) has no pro team, so his row shows his school, in his
// last college season, and its name as his college.
const withSchools = async <
	T extends {
		pid: number;
		college?: string;
		collegeSchool?: { tid: number; abbrev: string };
		bestStats: Record<string, any> | undefined;
	},
>(
	players: T[],
) => {
	// (No pro season: his career line, tid -1.)
	const noTeam = players.filter(
		(p) => p.bestStats?.tid === undefined || p.bestStats.tid < 0,
	);
	if (!g.get("collegeLevel") || noTeam.length === 0) {
		return players;
	}
	const raw = new Map(
		(await idb.merged.players.getAll({ pids: noTeam.map((p) => p.pid) })).map(
			(p) => [p.pid, p],
		),
	);
	const schools = await getSchools();
	for (const p of noTeam) {
		const sid = raw.get(p.pid)?.school?.sid;
		const s = sid === undefined ? undefined : schools.get(sid);
		if (!s) {
			continue;
		}
		const lines = await getPlayerCollegeStats(p.pid);
		const season = lines.at(-1)?.season;
		if (season === undefined) {
			// (Not enrolled yet.)
			continue;
		}
		// (No pro numbers for that season.)
		p.bestStats = {
			abbrev: s.abbrev,
			tid: schoolTid(s.sid),
			season,
		};
		if (!p.college) {
			p.college = collegeLineName(g.get("schoolInfoCache"), s.sid) ?? s.name;
		}
		p.collegeSchool = { tid: schoolTid(s.sid), abbrev: s.abbrev };
	}
	return players;
};

export default defineView({
	id: "relatives",
	processInputs,
	load: async ({ inputs: { pid }, updateEvents, prevInputs }) => {
		// In theory should update more frequently, but the list is potentially expensive to update and rarely changes
		if (updateEvents.has("firstRun") || pid !== prevInputs?.pid) {
			const stats = CAREER_SUMMARY_STATS;

			const formatOptions = {
				// (A game still being played live isn't in his numbers yet.)
				liveShown: await getLiveShown(),
				attrs: [
					"pid",
					"firstName",
					"lastName",
					"draft",
					"retiredYear",
					"statsTids",
					"hof",
					"numBrothers",
					"numFathers",
					"numSons",
					"college",
					// (His school, on a league with the college level.)
					"school",
					"jerseyNumber",
				],
				ratings: ["season", "ovr", "pos"],
				stats: ["season", "abbrev", "tid", ...stats, ...extraStats],
				fuzz: true,
			} as const;

			let playersFiltered;
			const generationsByPid = new Map<number, number>();

			// Anyone who is directly a father or son of the initial player, and their fathers/sons
			const fatherLinePids = new Set<number>();
			const sonLinePids = new Set<number>();

			// Brothers of initial player, that's it
			const brotherPids = new Set<number>();

			// If the initial player has a son with multiple fathers, those other fathers should be labeled as spouses
			const spousePids = new Set<number>();

			if (typeof pid === "number") {
				const playersAll: Player[] = [];
				const pidsSeen = new Set();
				fatherLinePids.add(pid);
				sonLinePids.add(pid);

				const addPlayers = async (
					infos: {
						pid: number;
						generation: number;
					}[],
					initial: boolean,
				) => {
					const players = await idb.merged.players.getAll({
						pids: infos.map((info) => info.pid),
					});

					const infosNext: typeof infos = [];

					// Make sure we don't add the same player to infosNext twice
					const pidsSeenLocal = new Set();

					for (const p of players) {
						if (pidsSeen.has(p.pid)) {
							continue;
						}

						const info = infos.find((info) => info.pid === p.pid);
						if (!info) {
							continue;
						}

						playersAll.push(p);
						generationsByPid.set(p.pid, info.generation);
						pidsSeen.add(p.pid);

						let sonOfInitialPlayer = false;
						const otherFathers = [];

						for (const relative of p.relatives) {
							if (info.generation === -1 && relative.type === "father") {
								if (relative.pid === pid) {
									sonOfInitialPlayer = true;
								} else {
									otherFathers.push(relative);
								}
							}

							if (fatherLinePids.has(p.pid) && relative.type === "father") {
								fatherLinePids.add(relative.pid);
							}

							if (sonLinePids.has(p.pid) && relative.type === "son") {
								sonLinePids.add(relative.pid);
							}

							if (pidsSeenLocal.has(relative.pid)) {
								continue;
							}
							pidsSeenLocal.add(relative.pid);

							if (initial && relative.type === "brother") {
								brotherPids.add(relative.pid);
							}

							let generation = info.generation;
							if (relative.type === "son") {
								generation -= 1;
							} else if (relative.type === "father") {
								generation += 1;
							}

							infosNext.push({
								pid: relative.pid,
								generation,
							});
						}

						if (sonOfInitialPlayer) {
							for (const otherFather of otherFathers) {
								spousePids.add(otherFather.pid);
							}
						}
					}

					if (infosNext.length > 0) {
						await addPlayers(infosNext, false);
					}
				};

				await addPlayers(
					[
						{
							pid,
							generation: 0,
						},
					],
					true,
				);

				playersFiltered = await player.formatAll(playersAll, formatOptions);
			} else {
				const abbrevs = await player.loadAbbrevs(formatOptions);
				const formatPlayer = player.createFormatter(formatOptions, abbrevs);
				playersFiltered = (
					await idb.merged.players.getAll(undefined, {
						filter: (p) => p.relatives.length > 0,
						map: formatPlayer,
					})
				).filter((p) => p !== undefined);
			}

			const players = playersFiltered.map((p) => {
				const generation = generationsByPid.get(p.pid);
				return {
					...p,
					collegeSchool: collegeSchoolLink(p),
					relationText:
						generation === undefined
							? undefined
							: getRelationText(
									g.get("gender"),
									generation,
									fatherLinePids.has(p.pid) || sonLinePids.has(p.pid),
									brotherPids.has(p.pid),
									spousePids.has(p.pid),
								),
				};
			});

			return {
				pid,
				players: await withSchools(
					addFirstNameShort(processPlayersHallOfFame(players)),
				),
				stats,
			};
		}
	},
});
