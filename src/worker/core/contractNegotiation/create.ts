import { PHASE, PLAYER } from "../../../common/constants.ts";
import { player } from "../index.ts";
import { idb } from "../../db/index.ts";
import { g, helpers, sim } from "../../util/index.ts";
import { isServed } from "../sync/draftNight.ts";
import { settlesNow } from "../sync/faSettle.ts";
import { inOnlineLeague } from "../sync/inOnlineLeague.ts";
import { canSignFreeAgentsInPhase } from "../../../common/transactionPhases.ts";

/**
 * Start a new contract negotiation with a player.
 *
 * @memberOf core.contractNegotiation
 * @param {number} pid An integer that must correspond with the player ID of a free agent.
 * @param {boolean} resigning Set to true if this is a negotiation for a contract extension, which will allow multiple simultaneous negotiations. Set to false otherwise.
 * @param {number=} tid Team ID the contract negotiation is with. This only matters for Multi Team Mode. If undefined, defaults to g.get("userTid").
 * @return {Promise.<string=>)} If an error occurs, resolve to a string error message.
 */
const create = async (
	pid: number,
	resigning: boolean,
	tid: number = g.get("userTid"),
) => {
	if (!resigning && !canSignFreeAgentsInPhase(g.get("phase"))) {
		return "You're not allowed to sign free agents now.";
	}

	if (sim.isActive()) {
		return "You cannot initiate a new negotiation while game simulation is in progress.";
	}

	// In a synced multiplayer league, free agents during the free agency phase
	// are signed through the board (waiver rolls), never by direct negotiation -
	// otherwise a user could snipe a player the room is rolling for.
	// In one with a server of its own that goes for the season as well.
	if (
		!resigning &&
		(isServed()
			? settlesNow()
			: g.get("phase") === PHASE.FREE_AGENCY && inOnlineLeague())
	) {
		return "Free agents are signed through the free agency board in this league.";
	}

	if (g.get("phase") < 0) {
		return "You're not allowed to sign free agents now.";
	}

	const p = await idb.cache.players.get(pid);
	if (!p) {
		throw new Error("Invalid pid");
	}

	if (p.tid !== PLAYER.FREE_AGENT) {
		return `${p.firstName} ${p.lastName} is not a free agent.`;
	}

	if (!resigning) {
		const moodInfo = await player.moodInfo(p, tid);
		if (!moodInfo.willing) {
			return `<a href="${helpers.leagueUrl(["player", p.pid])}">${
				p.firstName
			} ${p.lastName}</a> refuses to sign with you, no matter what you offer.`;
		}
	}

	const negotiation = {
		pid,
		tid,
		resigning,
	};

	return negotiation;
};

export default create;
