import { collegeOffseasonTick } from "../collegeLevel/index.ts";
import { contractNegotiation, freeAgents, player } from "../index.ts";
import { g, helpers } from "../../util/index.ts";
import type { Conditions, PhaseReturn } from "../../../common/types.ts";
import { collegeOpenPortal } from "../college/portal.ts";
import { idb } from "../../db/index.ts";
import { PLAYER } from "../../../common/constants.ts";
import { getNumPlayersTradedAwayNormalizedAll } from "../player/getNumPlayersTradedAwayNormalized.ts";

const newPhaseFreeAgency = async (
	conditions: Conditions,
): Promise<PhaseReturn> => {
	// In case some weird situation results in games still in the schedule, clear them
	await idb.cache.schedule.clear();

	// A round of the college level's transfer portal.
	await collegeOffseasonTick();

	// Delete all current negotiations to resign players
	await contractNegotiation.cancelAll();

	if (g.get("college")) {
		await collegeOpenPortal(conditions);
		return {
			redirect: {
				url: helpers.leagueUrl(["recruiting"]),
				text: "View the transfer portal",
			},
			updateEvents: ["playerMovement"],
		};
	}

	await freeAgents.ensureEnoughPlayers();

	await freeAgents.normalizeContractDemands({ type: "freeAgentsOnly" });

	// For any players who were free agents last year too, reset numPlayersTradedAwayNormalized
	const numPlayersTradedAwayNormalized =
		await getNumPlayersTradedAwayNormalizedAll();
	const players = (
		await idb.cache.players.indexGetAll("playersByTid", PLAYER.FREE_AGENT)
	).filter((p) => p.yearsFreeAgent > 0);
	for (const p of players) {
		player.addToFreeAgents(
			p,
			numPlayersTradedAwayNormalized,
			"noContractToEnd",
		);
	}
	await idb.cache.players.putAll(players);

	return {
		redirect: {
			url: helpers.leagueUrl(["free_agents"]),
			text: "View free agents",
		},
		updateEvents: ["playerMovement"],
	};
};

export default newPhaseFreeAgency;
