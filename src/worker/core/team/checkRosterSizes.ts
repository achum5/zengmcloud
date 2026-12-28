import { smartDecidesHere } from "../smartCpu/decidesHere.ts";
import { PLAYER, POSITION_COUNTS } from "../../../common/constants.ts";
import { player, freeAgents } from "../index.ts";
import rosterAutoSort from "./rosterAutoSort.ts";
import { genCollegeWalkOn } from "../college/createCollegePlayers.ts";
import { idb } from "../../db/index.ts";
import { g, helpers } from "../../util/index.ts";
import type { Player } from "../../../common/types.ts";
import { KEY_POSITIONS_NEEDED } from "../freeAgents/getBest.ts";
import {
	getContractDemand,
	getContractSummaryOrThrow,
} from "../contract/index.ts";
import { bySport } from "../../../common/sportFunctions.ts";
import { last } from "../../../common/utils.ts";
import { smartVanillaOn } from "../realisticFrontOffice/isOn.ts";
import {
	frontOfficeCuts,
	frontOfficeFill,
} from "../realisticFrontOffice/cuts.ts";
import { userControlsTeam } from "../../util/userControlsTeam.ts";
import { gameFixesRoster } from "../sync/absentGms.ts";
import { isSchoolTid } from "../../../common/college.ts";
import { coachesSchool } from "../collegeLevel/coached.ts";
import {
	SCHOOL_MAX_ROSTER_SIZE,
	SCHOOL_MIN_ROSTER_SIZE,
	addSchoolWalkOn,
	releaseFromSchool,
} from "../collegeLevel/rosterLimits.ts";

export const dropPlayers = async (
	players: Player[],
	numToDrop: number,
	// How a player is let go (a school's: collegeLevel/rosterLimits.ts).
	release?: (p: Player) => Promise<void>,
) => {
	// Automatically drop lowest value players until we reach g.get("maxRosterSize")

	// Only drop player from a position there is an excess of (no dropping your only kicker)
	let counts: typeof POSITION_COUNTS | undefined;
	let countsHealthyKey: Record<string, number> | undefined;
	if (
		bySport({
			baseball: true,
			basketball: false,
			football: true,
			hockey: true,
		})
	) {
		counts = { ...POSITION_COUNTS };
		for (const pos of Object.keys(counts)) {
			counts[pos] = 0;
		}

		if (KEY_POSITIONS_NEEDED) {
			countsHealthyKey = {};
			for (const pos of Object.keys(KEY_POSITIONS_NEEDED)) {
				countsHealthyKey[pos] = 0;
			}
		}

		for (const p of players) {
			const pos = last(p.ratings).pos;

			if (counts[pos] !== undefined) {
				counts[pos] += 1;
			}

			if (
				countsHealthyKey?.[pos] !== undefined &&
				p.injury.gamesRemaining === 0
			) {
				countsHealthyKey[pos] += 1;
			}
		}

		let validPositions = [];
		for (const [pos, count] of Object.entries(counts)) {
			if (count > POSITION_COUNTS[pos]!) {
				validPositions.push(pos);
			}
		}

		// Should be impossible, but just in case, include all players except K/P
		if (validPositions.length === 0) {
			validPositions = Object.keys(POSITION_COUNTS).filter(
				(pos) => pos !== "K" && pos !== "P",
			);
		}
	}

	// Lowest first. Ties break on pid so a cut is reproducible across devices
	// in a shared league - two devices that ordered an identical roster
	// differently would release different players and diverge.
	const cutValue = (p: Player) => (Number.isFinite(p.value) ? p.value : 0);
	players.sort((a, b) => cutValue(a) - cutValue(b) || a.pid - b.pid);

	const releasedPIDs = [];
	for (const p of players) {
		if (
			counts &&
			bySport({
				baseball: true,
				basketball: false,
				football: true,
				hockey: true,
			})
		) {
			const pos = last(p.ratings).pos;

			if (countsHealthyKey) {
				// If this is a key position and there is only one healthy player, keep the healthy player
				if (
					countsHealthyKey[pos]! <= (KEY_POSITIONS_NEEDED?.[pos] ?? 1) &&
					p.injury.gamesRemaining === 0
				) {
					continue;
				}
			}

			// Use 1 as fallback limit rather than POSITION_COUNTS[pos], just to be sure it's not some weird league where POSITION_COUNTS don't apply
			if (counts[pos]! <= (KEY_POSITIONS_NEEDED?.[pos] ?? 1)) {
				continue;
			}

			counts[pos]! -= 1;

			if (countsHealthyKey?.[pos] !== undefined) {
				countsHealthyKey[pos] -= 1;
			}
		}

		// A player released before he has played a game for the team that drafted
		// him costs nothing - his salary was never guaranteed. This passed false
		// unconditionally, so an AI team cutting its own second rounder in free
		// agency booked the whole rookie deal as dead money, while the user's
		// release button (api/index.ts) asked helpers.justDrafted and paid
		// nothing for the same cut. One rule, two answers, and the AI had the
		// expensive one.
		if (release) {
			await release(p);
		} else {
			await player.release(
				p,
				helpers.justDrafted(
					{ draft: p.draft, contract: getContractSummaryOrThrow(p) },
					g.get("phase"),
					g.get("season"),
				),
			);
		}
		releasedPIDs.push(p.pid);

		if (releasedPIDs.length >= numToDrop) {
			break;
		}
	}

	return releasedPIDs;
};

/**
 * Check roster size limits
 *
 * If any AI team is over the maximum roster size, cut their worst players.
 * If any AI team is under the minimum roster size, sign minimum contract
 * players until the limit is reached. If the user's team is breaking one of
 * these roster size limits, display a warning.
 *
 * @memberOf core.team
 * @return {Promise.?string} Resolves to null if there is no error, or a string with the error message otherwise.
 */
// With the smart CPU, a CPU team keeps a working roster, not the bare
// minimum: its strength is read as if empty places were filled with free
// players at the minimum, and with 10 a team played a whole season short
// whenever one was hurt (the owner's league, 2025).
const SMART_WORKING_ROSTER = 13;
const fillTo = (userTeamAndActive: boolean) =>
	!userTeamAndActive && smartVanillaOn()
		? Math.min(
				g.get("maxRosterSize"),
				Math.max(g.get("minRosterSize"), SMART_WORKING_ROSTER),
			)
		: g.get("minRosterSize");

// `only`: just these teams, the ones in the games about to be played, rather
// than all of the league's before a whole day. At the college level
// (collegeLevel) those are schools: "user" for the ones someone coaches,
// "other" for the rest. Only the limits differ (collegeLevel/rosterLimits.ts).
//
// `sort` false: only how many players there are, not their order.
const checkRosterSizes = async (
	userOrOther: "user" | "other",
	{ only, sort = true }: { only?: readonly number[]; sort?: boolean } = {},
): Promise<string | undefined> => {
	const minFreeAgents: Player[] = [];
	let userTeamSizeError: string | undefined;

	const releasedPIDs: number[] = [];

	// (In an online league the game puts a GM's right too, up to the minimum
	// and no further, once it doesn't wait for them: sync/absentGms.ts.)
	const checkRosterSize = async (
		tid: number,
		userTeamAndActive: boolean,
		theirsToFix = userTeamAndActive && !gameFixesRoster(tid),
	) => {
		const players = await idb.cache.players.indexGetAll("playersByTid", tid);
		let numPlayersOnRoster = players.length;

		if (isSchoolTid(tid)) {
			if (numPlayersOnRoster > SCHOOL_MAX_ROSTER_SIZE) {
				// (Never one whose career is already written, College
				// History's: collegeLevel/history.ts.)
				const canGo = players.filter((p) => !p.school?.written);
				await dropPlayers(
					canGo,
					Math.min(canGo.length, numPlayersOnRoster - SCHOOL_MAX_ROSTER_SIZE),
					releaseFromSchool,
				);
			}
			while (numPlayersOnRoster < SCHOOL_MIN_ROSTER_SIZE) {
				await addSchoolWalkOn(tid);
				numPlayersOnRoster += 1;
			}
		} else if (numPlayersOnRoster > g.get("maxRosterSize")) {
			if (theirsToFix) {
				if (g.get("userTids").length <= 1) {
					userTeamSizeError = "Your team has ";
				} else {
					userTeamSizeError = `The ${g.get("teamInfoCache")[tid]?.region} ${
						g.get("teamInfoCache")[tid]?.name
					} have `;
				}

				userTeamSizeError += g.get("college")
					? `more than the maximum number of players (${g.get(
							"maxRosterSize",
						)}). You must <a href="${helpers.leagueUrl([
							"roster",
						])}">release players</a> before continuing.`
					: `more than the maximum number of players (${g.get(
							"maxRosterSize",
						)}). You must remove players (by <a href="${helpers.leagueUrl([
							"roster",
						])}">releasing them from your roster</a> or through <a href="${helpers.leagueUrl(
							["trade"],
						)}">trades</a>) before continuing.`;
			} else {
				// The smart CPU: whoever the team can best do without
				// (realisticFrontOffice/cuts.ts).
				const releasedPIDsTemp =
					smartVanillaOn() && smartDecidesHere()
						? await frontOfficeCuts(
								players,
								numPlayersOnRoster - g.get("maxRosterSize"),
							)
						: await dropPlayers(
								players,
								numPlayersOnRoster - g.get("maxRosterSize"),
							);
				releasedPIDs.push(...releasedPIDsTemp);
			}
		} else if (numPlayersOnRoster < fillTo(userTeamAndActive)) {
			if (theirsToFix) {
				if (g.get("userTids").length <= 1) {
					userTeamSizeError = "Your team has ";
				} else {
					userTeamSizeError = `The ${g.get("teamInfoCache")[tid]?.region} ${
						g.get("teamInfoCache")[tid]?.name
					} have `;
				}

				userTeamSizeError += g.get("college")
					? `less than the minimum number of players (${g.get(
							"minRosterSize",
						)}). Sign <a href="${helpers.leagueUrl([
							"walk_ons",
						])}">walk-ons</a> before continuing.`
					: `less than the minimum number of players (${g.get(
							"minRosterSize",
						)}). You must add players (through <a href="${helpers.leagueUrl([
							"free_agents",
						])}">free agency</a> or <a href="${helpers.leagueUrl([
							"trade",
						])}">trades</a>) before continuing.<br><br>Reminder: you can always sign free agents to ${helpers.formatCurrency(
							g.get("minContract") / 1000,
							"M",
							2,
						)}/yr contracts, even if you're over the cap!`;
			} else {
				// Auto-add players
				while (numPlayersOnRoster < fillTo(userTeamAndActive)) {
					// See also core.phase
					let p: Player | undefined;
					// The smart CPU: whoever is worth the most to the team
					// (realisticFrontOffice/cuts.ts).
					// (Not on a league mate's phone: stock's fill there, the
					// smart CPU's where it decides - smartCpu/decidesHere.ts.)
					if (smartVanillaOn() && smartDecidesHere()) {
						p = await frontOfficeFill(tid, minFreeAgents);
						if (p) {
							minFreeAgents.splice(minFreeAgents.indexOf(p), 1);
						}
					} else {
						p = minFreeAgents.shift();
					}

					if (!p) {
						p = g.get("college")
							? await genCollegeWalkOn()
							: await player.genRandomFreeAgent();
					}

					await player.sign(p, tid, getContractDemand(p), g.get("phase"));
					await idb.cache.players.put(p);
					numPlayersOnRoster += 1;
				}
			}
		}

		// Auto sort rosters (except player's team)
		// This will sort all AI rosters before every game. Excessive? It could change some times, but usually it won't
		if (!sort) {
			return;
		}
		const t = await idb.cache.teams.get(tid);
		if (!userTeamAndActive || (t && t.keepRosterSorted)) {
			await rosterAutoSort(tid);
		}
	};

	const schools = only?.filter((tid) => isSchoolTid(tid)) ?? [];
	for (const tid of schools) {
		const userTeamAndActive = coachesSchool(await idb.cache.teams.get(tid));
		if (
			(userTeamAndActive && userOrOther === "user") ||
			(!userTeamAndActive && userOrOther === "other")
		) {
			await checkRosterSize(tid, userTeamAndActive);
		}
	}
	if (only && schools.length === only.length) {
		return;
	}

	const players = await idb.cache.players.indexGetAll(
		"playersByTid",
		PLAYER.FREE_AGENT,
	);

	// List of free agents looking for minimum contracts, sorted by value. This is used to bump teams up to the minimum roster size.
	for (const p of players) {
		if (getContractDemand(p).amount === g.get("minContract")) {
			minFreeAgents.push(p);
		}
	}

	minFreeAgents.sort((a, b) => b.value - a.value); // Make sure teams are all within the roster limits

	const teams = await idb.cache.teams.getAll();
	for (const t of teams) {
		if (t.disabled || (only && !only.includes(t.tid))) {
			continue;
		}

		const userTeamAndActive = userControlsTeam(t.tid);

		if (
			(userTeamAndActive && userOrOther === "user") ||
			(!userTeamAndActive && userOrOther === "other")
		) {
			await checkRosterSize(t.tid, userTeamAndActive);
		}

		if (userTeamSizeError) {
			break;
		}
	}

	if (releasedPIDs.length > 0) {
		await freeAgents.normalizeContractDemands({
			type: "dummyExpiringContracts",
			pids: releasedPIDs,
		});
	}

	return userTeamSizeError;
};

export default checkRosterSizes;
