import { coarseRules } from "../util/proCollege.ts";
import { PHASE } from "../../common/constants.ts";
import { g } from "../util/index.ts";
import { defineView } from "../util/defineView.ts";
import {
	getPlayers,
	isCollegeTeam,
	validatePlayersTeam,
} from "./playerRatings.ts";
import { DEFAULT_PLAY_THROUGH_INJURIES } from "../../common/constants.ts";
import addFirstNameShort from "../util/addFirstNameShort.ts";
import { idb } from "../db/index.ts";
import {
	getActualPlayThroughInjuries,
	getPlayThroughLimits,
} from "../core/game/loadTeams.ts";
import {
	getInjuryClock,
	playThroughDays,
	playThroughRate,
} from "../core/game/classicDays.ts";
import {
	playingThroughInjury,
	type PlayThroughDays,
} from "../../common/playThroughInjuriesFactor.ts";
import { actualPhase } from "../util/actualPhase.ts";
import { bySport } from "../../common/sportFunctions.ts";
import {
	coarseRowFacts,
	exemptFromCoarseRatings,
	seasonShownCoarse,
} from "../../common/coarsenRating.ts";
import coarsenInjuryDrops from "../core/player/coarsenInjuryDrops.ts";
import type { RouteParams } from "../../ui/router/types.ts";
import { validateSeason } from "../util/processInputs.ts";

const processInputs = (params: RouteParams<"injuries">) => {
	let season: number | "current";

	if (params.season && params.season !== "current") {
		season = validateSeason(params.season);
	} else {
		season = "current";
	}

	return {
		season,
		team: validatePlayersTeam(params.team),
	};
};

export default defineView({
	id: "injuries",
	processInputs,
	load: async ({ inputs, updateEvents, prevInputs }) => {
		if (
			updateEvents.has("firstRun") ||
			((inputs.season === g.get("season") || inputs.season === "current") &&
				(updateEvents.has("gameSim") || updateEvents.has("playerMovement"))) ||
			(updateEvents.has("newPhase") && g.get("phase") === PHASE.PRESEASON) ||
			inputs.season !== prevInputs?.season ||
			inputs.team !== prevInputs?.team
		) {
			const stats = bySport({
				baseball: ["gp", "keyStats"],
				basketball: ["gp", "pts", "trb", "ast"],
				football: ["gp", "keyStats"],
				hockey: ["gp", "keyStats"],
			} as const);

			const players = await getPlayers(
				inputs.season === "current" ? g.get("season") : inputs.season,
				inputs.team,
				["injury", "injuries"],
				["ovr", "pot"],
				[...stats, "jerseyNumber"],
			);

			// With the ones digit hidden, a drop shows how far the tens digit fell,
			// measured against the full ratings history the rows above don't carry.
			const rules = coarseRules();
			const rawPlayers = g.get("hideRatingsOnesDigit")
				? new Map(
						(
							await idb.merged.players.getAll({
								pids: players
									.filter((p) => p.injuries.length > 0)
									.map((p) => p.pid),
							})
						).map((p) => [p.pid, p]),
					)
				: undefined;
			const drops = (p: (typeof players)[number], index: number) => {
				const raw = rawPlayers?.get(p.pid);
				if (raw && !exemptFromCoarseRatings(raw.tid, rules)) {
					// (Each season as the table above shows it: exact in a season
					// this device saw him exact on its own team.)
					const facts = coarseRowFacts(raw, rules);
					return coarsenInjuryDrops(raw, index, {
						fuzz: true,
						isExactSeason: (season) =>
							!seasonShownCoarse(true, facts, season, rules, false),
					});
				}
				const injury = p.injuries[index];
				return { ovrDrop: injury?.ovrDrop, potDrop: injury?.potDrop };
			};

			const injuries = [];
			for (const p of players) {
				if (inputs.season === "current") {
					if (p.injury.gamesRemaining > 0) {
						injuries.push({
							...p,
							type: p.injury.type,
							games: p.injury.gamesRemaining,
							// On the NBA calendar, the days it has left and the games
							// they take in.
							days: p.injury.daysRemaining,
							gamesOut: p.injury.gamesOut,
							...drops(p, p.injuries.length - 1),
							playingThrough: false,
						});
					}
				} else {
					for (const [i, injury] of p.injuries.entries()) {
						if (injury.season === inputs.season) {
							injuries.push({
								...p,
								type: injury.type,
								games: injury.games,
								days: injury.days,
								gamesOut: injury.gamesOut,
								...drops(p, i),
								playingThrough: false,
							});
						}
					}
				}
			}

			const college = isCollegeTeam(inputs.team);
			if (inputs.season === "current" && college) {
				// Schools play through what the college games let them
				// (collegeLevel/sim.ts).
				for (const injury of injuries) {
					injury.playingThrough = playingThroughInjury(
						{ gamesRemaining: injury.games, daysRemaining: injury.days },
						DEFAULT_PLAY_THROUGH_INJURIES[0],
						undefined,
					).playingThrough;
				}
			} else if (inputs.season === "current") {
				const teams = await idb.cache.teams.getAll();
				const playoffs = actualPhase() === PHASE.PLAYOFFS;
				const index = playoffs ? 1 : 0;
				const injuryClock = await getInjuryClock();
				const rate = injuryClock
					? playThroughRate(playoffs, injuryClock.clock)
					: undefined;
				const settings = new Map<
					number,
					{
						cutoff: number;
						byDays: PlayThroughDays | undefined;
						limits: ReadonlyMap<number, number> | undefined;
					}
				>();
				for (const t of teams) {
					if (t.disabled) {
						continue;
					}

					settings.set(t.tid, {
						cutoff: getActualPlayThroughInjuries(t)[index],
						// On the NBA calendar, the user's setting in days.
						byDays: playThroughDays(t, playoffs, rate),
						// A CPU team's own call for each hurt player (smart CPU).
						limits: getPlayThroughLimits(t, playoffs),
					});
				}

				for (const injury of injuries) {
					const setting = settings.get(injury.tid);
					if (
						setting &&
						playingThroughInjury(
							{ gamesRemaining: injury.games, daysRemaining: injury.days },
							setting.limits?.get(injury.pid) ?? setting.cutoff,
							setting.byDays,
						).playingThrough
					) {
						injury.playingThrough = true;
					}
				}
			}

			return {
				college,
				team: inputs.team,
				injuries: addFirstNameShort(injuries),
				// A season on the NBA calendar: lengths in calendar days.
				inDays: injuries.some((injury: any) => injury.days !== undefined),
				season: inputs.season,
				stats,
			};
		}
	},
});
