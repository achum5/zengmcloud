import { collegeOffseasonTick } from "../collegeLevel/index.ts";
import { PHASE, PLAYER } from "../../../common/constants.ts";
import { collegeStartRetention } from "../college/retention.ts";
import {
	contractNegotiation,
	draft,
	league,
	player,
	freeAgents,
} from "../index.ts";
import { idb } from "../../db/index.ts";
import { g, helpers, local, logEvent } from "../../util/index.ts";
import type { Conditions, PhaseReturn } from "../../../common/types.ts";
import {
	getContractDemand,
	getContractSummaryOrThrow,
} from "../contract/index.ts";
import { last, orderBy } from "../../../common/utils.ts";
import { getNumPlayersTradedAwayNormalizedAll } from "../player/getNumPlayersTradedAwayNormalized.ts";
import { autoPlayStopsAt } from "../league/autoPlay.ts";
import { cpuReSigner } from "./cpuReSigner.ts";
import { dropProspectReports } from "../../../common/seasonNote.ts";

export const FREE_AGENCY_DAYS = 30;
// College: four weeks of offseason recruiting, then signing day.
const COLLEGE_OFFSEASON_DAYS = 28;

const newPhaseResignPlayers = async (
	conditions: Conditions,
): Promise<PhaseReturn> => {
	// In case some weird situation results in games still in the schedule, clear them
	await idb.cache.schedule.clear();

	// A round of the college level's transfer portal.
	await collegeOffseasonTick();

	// Clear any negotiations that still somehow exist, except if it's a re-signing negotiation for the user, because that could be from a prior failed attempt to run this function and we want to keep those guys. (Would rather have phase updates be transactional, but oh well.)
	const existingNegotiations = await idb.cache.negotiations.getAll();
	const userTids = g.get("userTids");
	for (const negotiation of existingNegotiations) {
		if (negotiation.resigning && userTids.includes(negotiation.tid)) {
			continue;
		}

		await idb.cache.negotiations.delete(negotiation.pid);
	}

	// College: no contracts expire (players stay through their eligibility).
	// Instead, the retention period: NIL renegotiations and portal decisions.
	if (g.get("college")) {
		await collegeStartRetention();
		await league.setGameAttributes({
			daysLeft: COLLEGE_OFFSEASON_DAYS,
		});
		return {
			redirect: {
				url: helpers.leagueUrl(["retention"]),
				text: "Retention",
			},
			updateEvents: ["playerMovement"],
		};
	}

	const repeatSeasonType = g.get("repeatSeason")?.type;

	// Reset contract demands of current free agents and undrafted players
	// KeyRange only works because PLAYER.UNDRAFTED is -2 and PLAYER.FREE_AGENT is -1
	const existingFreeAgents = await idb.cache.players.indexGetAll(
		"playersByTid",
		PLAYER.FREE_AGENT,
	);
	const undraftedPlayers =
		!repeatSeasonType && !g.get("forceHistoricalRosters")
			? (
					await idb.cache.players.indexGetAll("playersByDraftYearRetiredYear", [
						[g.get("season")],
						[g.get("season"), Infinity],
					])
				).filter((p) => p.tid === PLAYER.UNDRAFTED)
			: [];

	const numPlayersTradedAwayNormalized =
		await getNumPlayersTradedAwayNormalizedAll();
	const playersToMakeFreeAgents = [...existingFreeAgents, ...undraftedPlayers];
	for (const p of undraftedPlayers) {
		// Into the pros undrafted: see draft.selectPlayer.
		dropProspectReports(p);
	}
	for (const p of playersToMakeFreeAgents) {
		player.addToFreeAgents(
			p,
			numPlayersTradedAwayNormalized,
			"noContractToEnd",
		);
	}
	await idb.cache.players.putAll(playersToMakeFreeAgents);

	// Re-sign players on user's team, and some AI players
	const players = await idb.cache.players.indexGetAll("playersByTid", [
		0,
		Infinity,
	]);

	const cpuReSigns = await cpuReSigner(players);

	const expiringPids = orderBy(
		players.filter((p) => getContractSummaryOrThrow(p).exp <= g.get("season")),
		[
			"tid",
			(p) => {
				return p.draft.year === g.get("season") ? 1 : -1;
			},
			"value",
		],
		["asc", "desc", "desc"],
	).map((p) => p.pid);

	await freeAgents.normalizeContractDemands({
		type: "includeExpiringContracts",
	});

	await contractNegotiation.cancelAll();

	for (const pid of expiringPids) {
		// Re-fetch players, because normalizeContractDemands might have changed some objects
		const p = await idb.cache.players.get(pid);
		if (!p) {
			continue;
		}

		const contractDemand = getContractDemand(p);

		const draftPick = p.draft.year === g.get("season");

		if (draftPick && !g.get("draftPickAutoContract")) {
			contractDemand.amount /= 2;

			if (contractDemand.amount < g.get("minContract")) {
				contractDemand.amount = g.get("minContract");
			} else {
				contractDemand.amount = helpers.roundContract(contractDemand.amount);
			}

			contractDemand.rookie = true;
		}

		if (
			g.get("userTids").includes(p.tid) &&
			(!local.autoPlayUntil ||
				autoPlayStopsAt(
					local.autoPlayUntil,
					g.get("season"),
					PHASE.RESIGN_PLAYERS,
				)) &&
			!g.get("spectator")
		) {
			const tid = p.tid;

			player.addToFreeAgents(
				p,
				numPlayersTradedAwayNormalized,
				"noContractToEnd",
			);

			await idb.cache.players.put(p);
			const info = await contractNegotiation.create(p.pid, true, tid);

			if (typeof info === "string") {
				logEvent(
					{
						type: "refuseToSign",
						text: info,
						pids: [p.pid],
						tids: [tid],
					},
					conditions,
				);
			} else {
				await idb.cache.negotiations.add(info);
			}
		} else {
			const reSignPlayer = await cpuReSigns(p, contractDemand, draftPick);

			if (!reSignPlayer) {
				player.addToFreeAgents(
					p,
					numPlayersTradedAwayNormalized,
					"noContractToEnd",
				);
			}

			await idb.cache.players.put(p);
		}
	}

	const draftProspects = await idb.cache.players.indexGetAll(
		"playersByTid",
		PLAYER.UNDRAFTED,
	);

	if (repeatSeasonType === "players") {
		// Bump up age of draft prospects, so they stay the same
		for (const p of draftProspects) {
			p.draft.year += 1;
			p.born.year += 1;
			last(p.ratings).season += 1;
			await player.updateValues(p);
		}
		await idb.cache.players.putAll(draftProspects);
	} else {
		// Bump up future draft classes (not simultaneous so tid updates don't cause race conditions)
		for (const p of draftProspects) {
			if (p.draft.year !== g.get("season") + 1) {
				continue;
			}

			p.ratings[0].fuzz /= Math.sqrt(2);
			await player.develop(p, 0); // Update skills/pot based on fuzz

			await player.updateValues(p);
			await idb.cache.players.put(p);
		}

		for (const p of draftProspects) {
			if (p.draft.year !== g.get("season") + 2) {
				continue;
			}

			p.ratings[0].fuzz /= Math.sqrt(2);
			await player.develop(p, 0); // Update skills/pot based on fuzz

			await player.updateValues(p);
			await idb.cache.players.put(p);
		}

		// Generate a new draft class, while leaving existing players in that draft class in place
		await draft.genPlayers(g.get("season") + 3);
	}

	// Delete any old undrafted players that still somehow exist
	const toRemove = [];
	for (const p of draftProspects) {
		if (p.draft.year <= g.get("season")) {
			toRemove.push(p.pid);
		}
	}
	await player.remove(toRemove);

	// Set daysLeft here because this is "basically" free agency, so some functions based on daysLeft need to treat it that way (such as the trade AI being more reluctant)
	await league.setGameAttributes({
		daysLeft: FREE_AGENCY_DAYS,
	});

	return {
		redirect: {
			url: helpers.leagueUrl(["negotiation"]),
			text: "Re-sign players",
		},
		updateEvents: ["playerMovement"],
	};
};

export default newPhaseResignPlayers;
