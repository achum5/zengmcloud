import { PHASE } from "../../../common/constants.ts";
import { idb } from "../../db/index.ts";
import { changeTracker } from "../../db/changeTracker.ts";
import { g, toUI, updatePlayMenu } from "../../util/index.ts";
import type { EventBBGM } from "../../../common/types.ts";
import { giverOf } from "../../../common/tradeSides.ts";
import { env } from "../../util/env.ts";
import { player } from "../index.ts";
import { isServed } from "../sync/draftNight.ts";
import { isCoCommissionerHere } from "../sync/partHere.ts";
import { getTeammateJerseyNumbers } from "../player/genJerseyNumber.ts";
import { recomputeLocalUITeamOvrs } from "../../util/recomputeLocalUITeamOvrs.ts";
import { takeBackCharge } from "./tradeMood.ts";

type TradeEvent = Extract<EventBBGM, { type: "trade" }>;

// A trade can only be taken back while everything it moved is still where it
// landed. The moment an asset has moved on - a player re-traded, released or
// retired, a pick spent on draft night or flipped again - unwinding this trade
// would no longer restore the world before it, just scramble the world after
// it. So the plan is all-or-nothing: either every asset can go home, or the
// trade is not revertable and the reason names what moved.
export const planTradeRevert = async (
	event: TradeEvent,
): Promise<
	| {
			// What goes back to each team: the pieces it gave up in `event`, in
			// event.tids order.
			back: { tid: number; pids: number[]; dpids: number[] }[];
	  }
	| {
			error: string;
	  }
> => {
	if (!event.teams || event.phase === undefined) {
		return { error: "This trade is too old to have the data needed." };
	}

	const back = event.tids.map((tid) => ({
		tid,
		pids: [] as number[],
		dpids: [] as number[],
	}));

	for (const [i, { assets }] of event.teams.entries()) {
		const tid = event.tids[i]!;
		for (const asset of assets) {
			const giver = back.find((t) => t.tid === giverOf(event.tids, i, asset))!;
			if ("pid" in asset) {
				// Retired and deleted players are not in the cache, and neither can
				// come back anyway, so one lookup answers both questions.
				const p = await idb.cache.players.get(asset.pid);
				if (!p || p.tid !== tid) {
					return {
						error: `${asset.name} is no longer on the team that traded for him.`,
					};
				}
				giver.pids.push(asset.pid);
			} else {
				// A used pick is deleted, so existence is the "not yet drafted" check.
				const dp = await idb.cache.draftPicks.get(asset.dpid);
				if (!dp || dp.tid !== tid) {
					return {
						error: "A traded draft pick has since been used or moved.",
					};
				}
				giver.dpids.push(asset.dpid);
			}
		}
	}

	return { back };
};

// Whether this is somebody who may. In a league with a server of its own that is
// a commissioner, with God Mode off as well (the server only does it for them:
// sync/serverCalls.ts).
export const mayRevertTrades = () =>
	g.get("godMode") ||
	env.onServer === true ||
	(isServed() && isCoCommissionerHere());

// Undo the trade behind an event, by whoever may, leaving no trace it ever
// happened. Returns an error message, or undefined on success.
//
// This deliberately does NOT run the reversal through processTrade. A normal
// trade leaves footprints beyond the moved assets - a transaction on every
// player, a mood charge on every teamSeason that gave a player up, an event in
// the league log - and undoing an accident means erasing those, not writing a
// second set on top:
//
//   - Each player's `transactions` entry for this trade is removed, and no
//     revert entry is added.
//   - The mood charge (teamSeason.numPlayersTradedAway, which every player's
//     "this franchise ships people out" mood component is derived from) is
//     subtracted back off the season the trade happened in: the amount
//     recorded for him at the trade (teamSeason.tradedAway), or for trades
//     from before that was kept, his worth now - exact when the revert is
//     prompt, which an accidental trade's always is - bounded at zero.
//   - The trade event itself is deleted, which is the one step that needs
//     care in a synced league. Event ids are not stable across devices, so a
//     delete-by-eid could erase an unrelated event elsewhere; instead the
//     deleted row's full content travels with the changeset and each receiver
//     deletes its own row matching that content, or nothing (see
//     DELETE_BY_CONTENT in sync/changeset.ts - a stale log line is
//     recoverable, a wrong-row delete is not).
//
// What is not restored: ptModifier (the trade reset it to 1; its prior value
// was never recorded) and jersey numbers are reassigned rather than restored
// (players prefer their old numbers, which are free again, so in practice
// they come back).
const revertTrade = async (eid: number): Promise<string | undefined> => {
	if (!mayRevertTrades()) {
		return "God Mode is required to revert a trade.";
	}

	const event = await idb.merged.events.get(eid);
	if (!event || event.type !== "trade") {
		return "Trade not found.";
	}

	const plan = await planTradeRevert(event);
	if ("error" in plan) {
		return plan.error;
	}

	const duringSeason = g.get("phase") <= PHASE.PLAYOFFS;

	// To each team what it gave up, and off it the mood charge for that.
	for (const { tid, pids, dpids } of plan.back) {
		let giverSeason;
		if (pids.length > 0) {
			giverSeason = await idb.cache.teamSeasons.indexGet(
				"teamSeasonsBySeasonTid",
				[event.season, tid],
			);
		}

		for (const pid of pids) {
			const p = (await idb.cache.players.get(pid))!;
			p.tid = tid;

			if (duringSeason) {
				const teamJerseyNumbers = await getTeammateJerseyNumbers(tid, [
					pid,
					...pids,
				]);
				player.setJerseyNumber(
					p,
					await player.genJerseyNumber(p, teamJerseyNumbers),
				);
			}

			if (p.transactions) {
				p.transactions = p.transactions.filter(
					(t) => !(t.type === "trade" && t.eid === eid),
				);
			}

			if (giverSeason) {
				takeBackCharge(giverSeason, p, eid);
			}

			await idb.cache.players.put(p);
		}

		if (giverSeason) {
			await idb.cache.teamSeasons.put(giverSeason);
		}

		for (const dpid of dpids) {
			const dp = (await idb.cache.draftPicks.get(dpid))!;
			dp.tid = tid;
			await idb.cache.draftPicks.put(dp);
		}
	}

	await idb.cache.events.delete(eid);
	// The event may live only on disk (the cache holds recent seasons), in
	// which case the delete above recorded no snapshot and would stay local.
	// Re-record it with the row we already loaded, so the content-matched
	// delete reaches every device whatever the cache held.
	changeTracker.record("events", eid, "delete", event);

	await toUI("realtimeUpdate", [["playerMovement"]]);
	await recomputeLocalUITeamOvrs();
	if (g.get("phase") === PHASE.DRAFT) {
		await updatePlayMenu();
	}
};

export default revertTrade;
