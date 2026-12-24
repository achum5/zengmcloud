import { collegeOffseasonTick } from "../collegeLevel/index.ts";
import { contractNegotiation, freeAgents, player } from "../index.ts";
import { g, helpers } from "../../util/index.ts";
import type { Conditions, PhaseReturn, Player } from "../../../common/types.ts";
import { orderBy } from "../../../common/utils.ts";
import { getContractDemand } from "../contract/index.ts";
import { gameDecides } from "../sync/absentGms.ts";
import { cpuReSigner } from "./cpuReSigner.ts";
import { collegeOpenPortal } from "../college/portal.ts";
import { idb } from "../../db/index.ts";
import { PLAYER } from "../../../common/constants.ts";
import { getNumPlayersTradedAwayNormalizedAll } from "../player/getNumPlayersTradedAwayNormalized.ts";

// A GM who did nothing at all about the players whose contracts were up, in an
// online league that goes on without them (sync/absentGms.ts): the game
// re-signs who it would for a CPU team.
const reSignForAbsentGms = async () => {
	const theirs: Player[] = [];
	for (const { pid, tid, resigning } of await idb.cache.negotiations.getAll()) {
		const p = await idb.cache.players.get(pid);
		if (
			resigning &&
			gameDecides("reSigns", tid) &&
			p?.tid === PLAYER.FREE_AGENT
		) {
			// (On his team again, which is where he is looked at.)
			p.tid = tid;
			await idb.cache.players.put(p);
			theirs.push(p);
		}
	}
	if (theirs.length === 0) {
		return;
	}
	const season = g.get("season");
	const tradedAway = await getNumPlayersTradedAwayNormalizedAll();
	const reSigns = await cpuReSigner(
		await idb.cache.players.indexGetAll("playersByTid", [0, Infinity]),
	);
	const isPick = (p: Player) => p.draft.year === season;
	for (const p of orderBy(
		theirs,
		["tid", (p) => (isPick(p) ? 1 : -1), "value"],
		["asc", "desc", "desc"],
	)) {
		if (!(await reSigns(p, getContractDemand(p), isPick(p)))) {
			player.addToFreeAgents(p, tradedAway, "noContractToEnd");
		}
		await idb.cache.players.put(p);
	}
};

const newPhaseFreeAgency = async (
	conditions: Conditions,
): Promise<PhaseReturn> => {
	// In case some weird situation results in games still in the schedule, clear them
	await idb.cache.schedule.clear();

	// A round of the college level's transfer portal.
	await collegeOffseasonTick();

	await reSignForAbsentGms();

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
