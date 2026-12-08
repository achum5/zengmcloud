import { NUM_PLAYERS_PER_INDIVIDUAL_AWARD } from "../../../common/awards.ts";
import { bySport } from "../../../common/sportFunctions.ts";
import type {
	LiveShown,
	Award,
	AwardInfoIndividual,
	AwardInfoTeam,
	Awards,
	GameAttributesLeague,
} from "../../../common/types.ts";
import { groupByUnique } from "../../../common/utils.ts";
import { idb } from "../../db/index.ts";
import addFirstNameShort from "../../util/addFirstNameShort.ts";
import g from "../../util/g.ts";
import type { StatOverridesByMatchup } from "./getPlayers.ts";
import { hashPlayoffSeries } from "./hashPlayoffSeries.ts";
import { processAwards } from "./processAwards.ts";
import { getScoreBreakdown, type ScoreBreakdown } from "./scoreBreakdown.ts";
import type { AwardsLevel } from "./level.ts";

const persistedAwardsToAwardSetting = (persistedAwards: Awards) => {
	let statOverridesByMatchup: StatOverridesByMatchup | undefined;

	const awards: GameAttributesLeague["awards"] = [];

	const seenShortNames = new Set<string>();

	for (const persistedAward of persistedAwards.awards) {
		// Store statOverrides first before ignoring repeated ones, so semifinals MVP statOverrides get saved for both awards
		const group = persistedAward.group;
		if (
			group?.type === "playoffSeries" &&
			persistedAward.numTeams === undefined
		) {
			const matchupKey = hashPlayoffSeries(group);
			statOverridesByMatchup ??= {};
			statOverridesByMatchup[matchupKey] = {};
			for (const p of persistedAward.winner) {
				if (p.pid !== undefined && p.statOverrides) {
					statOverridesByMatchup[matchupKey][p.pid] = {
						tid: p.tid,
						...p.statOverrides,
					};
				}
			}
		}

		// Skip multiple repeated conf/div awards - this assumes shortName is unique
		if (seenShortNames.has(persistedAward.shortName)) {
			continue;
		}
		seenShortNames.add(persistedAward.shortName);

		const award: GameAttributesLeague["awards"][number] & {
			winner?: Awards["awards"][number]["winner"];
		} = {
			...persistedAward,
			group:
				group === undefined || group.type === "playoffSeries"
					? undefined
					: group.type,
		};
		delete award.winner;
		awards.push(award);
	}

	return { awards, statOverridesByMatchup };
};

const getAwards = async (
	season: number,
	level: AwardsLevel,
	// The awards voted when none are stored (the league's settings).
	settings: GameAttributesLeague["awards"],
) => {
	let persistedAwards =
		level === "college"
			? await idb.merged.awards.getCollege(season)
			: await idb.merged.awards.get(season);
	if (level === "college" && persistedAwards) {
		// The college level's tournament MVPs are picked from the brackets
		// (collegeLevel/awards.ts addCollegeMop), not voted; a season voted
		// before its awards were BBGM's has no formulas.
		const voted = persistedAwards.awards.filter(
			(award) => typeof award.statRange !== "number" && award.formula !== "",
		);
		persistedAwards =
			voted.length > 0 ? { ...persistedAwards, awards: voted } : undefined;
	}

	let awards;
	let statOverridesByMatchup;
	if (persistedAwards) {
		const output = persistedAwardsToAwardSetting(persistedAwards);
		awards = output.awards;
		statOverridesByMatchup = output.statOverridesByMatchup;
	} else {
		// Either the current season, or some past season where no awards are in database so might as well show current awards
		awards = settings;
	}

	return {
		awards,
		statOverridesByMatchup,
	};
};

// Like showStatsByType but with a bit more
export const awardCandidateStats: Partial<
	Record<Award["showStats"], string[]>
> = bySport({
	baseball: {
		overall: ["keyStats", "war"],
		sp: ["w", "l", "era", "ip", "war"],
		rp: ["sv", "era", "ip", "war"],
		offense: ["pa", "hr", "ba", "ops", "war"],
		defense: ["pa", "hr", "ba", "ops", "war"], // Showing actually defensive stats would be annoying because arrays
	},
	basketball: {
		offense: ["pts", "trb", "ast", "per"],
		defense: ["trb", "blk", "stl", "dws"],
	},
	football: {
		overall: ["keyStats", "av"],
		defense: ["defTck", "defSk", "defPssDef", "defInt", "av"],
		blocking: ["pbw", "pbwr", "rbw", "rbwr", "av"],
	},
	hockey: {
		overall: ["keyStats", "ps"],
		defense: ["tk", "hit", "dps"],
		goalkeeping: ["gpGoalie", "gaa", "svPct", "gps"],
	},
});

export type AwardCandidateOptions = {
	transformPlayers?: Parameters<typeof processAwards>[0]["transformPlayers"];
	// Defaults to the ballot depth, which is what the Award Races page shows;
	// a futures board on the named teams wants a deeper field.
	numPlayersPerIndividualAward?: number;
	// How each score adds up, for the Award Races popup.
	breakdown?: boolean;
	// Pages only: games still being played live left out (liveGameShown.ts).
	liveShown?: LiveShown;
	// The college level's races (level.ts), with its award settings.
	college?: {
		settings: GameAttributesLeague["awards"];
	};
};

export const getAwardCandidates = async (
	season: number,
	awardsOverride?: GameAttributesLeague["awards"],
	options: AwardCandidateOptions = {},
) => {
	const level: AwardsLevel = options.college ? "college" : "pro";
	let awards;
	let statOverridesByMatchup;
	if (awardsOverride) {
		awards = awardsOverride;
	} else {
		const info = await getAwards(
			season,
			level,
			options.college ? options.college.settings : g.get("awards"),
		);
		awards = info.awards;
		statOverridesByMatchup = info.statOverridesByMatchup;
	}

	const { errorMessages, players, realizedAwards } = await processAwards({
		awards,
		extraStatRanges: [],
		extraStats: [],
		numPlayersPerIndividualAward:
			options.numPlayersPerIndividualAward ?? NUM_PLAYERS_PER_INDIVIDUAL_AWARD,
		season,
		statOverridesByMatchup,
		transformPlayers: options.transformPlayers,
		liveShown: options.liveShown,
		level,
	});

	const playersByPid = groupByUnique(players, "pid");

	const augmentPlayers = (
		award: Award,
		winner:
			| AwardInfoIndividual["winner"]
			| (AwardInfoTeam["winner"][number][number] & {
					opoyOverride?: undefined;
			  })[],
	) => {
		return addFirstNameShort(
			winner
				.map((p2) => {
					if (p2 === undefined || p2.pid === undefined) {
						return;
					}

					const statRange = award.statRange ?? "regularSeason";

					const p = playersByPid[p2.pid]!;
					const stats = p.currentStats[statRange];
					let scoreBreakdown: ScoreBreakdown | undefined;
					if (
						options.breakdown &&
						stats &&
						!p2.opoyOverride &&
						!p2.statOverrides
					) {
						scoreBreakdown = getScoreBreakdown(
							award.formulaByPos?.[p.pos] ?? award.formula,
							stats,
							typeof statRange === "number",
						);
						const parts = p.scoreParts?.[award.shortName];
						if (scoreBreakdown && parts) {
							scoreBreakdown.compare = {
								kind: award.bounceBack ? "bounceBack" : "mip",
								...parts,
							};
						}
					}
					return {
						scoreBreakdown,
						...p,
						currentStats: {
							...p.currentStats[statRange],
							score: p.scores[award.shortName],
						} as {
							score: number | undefined;
						} & (typeof p)["currentStats"]["regularSeason"],
						opoyOverride: p2.opoyOverride,
						statOverrides: p2.statOverrides,
						// American odds on winning the race, filled in for the current
						// season by the award races view from the sportsbook's model
						// (core/season/getAwardRaceOdds).
						odds: undefined as number | undefined,
					};
				})
				.filter((p) => p !== undefined),
		);
	};

	type Output = (
		| (AwardInfoIndividual & { rank?: undefined })
		| (AwardInfoTeam & { rank: number })
	) & {
		players: ReturnType<typeof augmentPlayers>;
		stats: string[];
	};

	const awardCandidates: Output[][] = realizedAwards.map((group) =>
		group.flatMap((award) => {
			const showStats = awardCandidateStats[award.showStats];
			if (!showStats) {
				throw new Error("Invalid showStats");
			}

			const stats = [...showStats, "score"];

			const numTeams = award.numTeams;
			if (numTeams !== undefined) {
				return award.winner.map((winner, i): Output => {
					return {
						...award,
						numTeams,
						rank: i + 1,
						players: augmentPlayers(award, winner),
						stats,
					};
				});
			}

			return {
				...award,
				numTeams: undefined,
				rank: undefined,
				players: augmentPlayers(award, award.winner),
				stats,
			};
		}),
	);

	return { awardCandidates, errorMessages };
};
