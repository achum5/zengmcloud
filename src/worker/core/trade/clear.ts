import { idb } from "../../db/index.ts";

/**
 * Remove all players currently added to the trade. "over": it was made, or is
 * with the other GMs now, so the next one starts out between two teams again.
 *
 * @memberOf core.trade
 * @return {Promise}
 */
const clear = async (
	type: "over" | "all" | "other" | "user" | "keepUntradeable" = "over",
) => {
	const tr = await idb.cache.trade.get(0);

	if (tr) {
		if (type === "over") {
			tr.teams = [tr.teams[0], tr.teams[1]];
		}
		for (const [i, t] of tr.teams.entries()) {
			const clearPlayers =
				type === "over" ||
				type === "all" ||
				(type === "user" && i === 0) ||
				(type === "other" && i > 0) ||
				type === "keepUntradeable";

			if (clearPlayers) {
				t.pids = [];
				t.dpids = [];
				delete t.to;
				if (type !== "keepUntradeable") {
					t.pidsExcluded = [];
					t.dpidsExcluded = [];
				}
			}
		}

		if (type === "over" || type === "all") {
			delete tr.left;
		}

		await idb.cache.trade.put(tr);
	}
};

export default clear;
