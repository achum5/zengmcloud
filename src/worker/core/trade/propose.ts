import { PHASE } from "../../../common/constants.ts";
import { team } from "../index.ts";
import { g } from "../../util/index.ts";
import clear from "./clear.ts";
import { makesNoTrades, NO_MOVES } from "./makeItWork.ts";
import processTrade from "./processTrade.ts";
import summary from "./summary.ts";
import get from "./get.ts";
import { idb } from "../../db/index.ts";
import { hashSavedTrade } from "../../../common/hashSavedTrade.ts";
import { draftTradesOn } from "../sync/draftNight.ts";
import { getTradeBlockedReason } from "../../../common/transactionPhases.ts";
import { ValueChangeCalculator } from "../team/ValueChangeCalculator.ts";
import type { TradeReasons, TradeTeams } from "../../../common/types.ts";
import { smartVanillaOn } from "../realisticFrontOffice/isOn.ts";
import { smartGuardOffer, whyTookOffer } from "../smartCpu/humanTrades.ts";
import { env } from "../../util/env.ts";
import { offerOrAccept } from "./offers.ts";

const accept = async (
	teams: TradeTeams,
	tids: [number, number],
	// Made by two GMs, on their league's server: not one's to take back.
	byBoth = false,
	// Why the CPU team took it, for the Trade Summary.
	reasons?: TradeReasons,
) => {
	const hash = hashSavedTrade(teams);
	const undo = await processTrade(
		teams,
		hash,
		undefined,
		reasons && [undefined, reasons],
	);

	await idb.cache.savedTrades.delete(hash);

	await clear();

	// Auto-sort team rosters
	for (const tid of tids) {
		const t = await idb.cache.teams.get(tid);
		const onlyNewPlayers =
			g.get("userTids").includes(tid) &&
			!g.get("spectator") &&
			t &&
			!t.keepRosterSorted;

		await team.rosterAutoSort(tid, onlyNewPlayers);
	}

	return {
		accepted: true as const,
		message: 'Trade accepted! "Nice doing business with you!"',
		undo: byBoth ? undefined : undo,
	};
};

/**
 * Proposes the current trade in the database.
 *
 * Before proposing the trade, the trade is validated to ensure that all player IDs match up with team IDs.
 *
 * @memberOf core.trade
 * @param {boolean} forceTrade When true (like in God Mode), this trade is accepted regardless of the AI
 * @return {Promise.<boolean, string>} Resolves to an array. The first argument is a boolean for whether the trade was accepted or not. The second argument is a string containing a message to be displayed to the user.
 */
const propose = async (
	forceTrade: boolean = false,
): Promise<
	| Awaited<ReturnType<typeof accept>>
	| {
			accepted: false;
			message: string | null;
			undo?: undefined;
			// It's with the other team's GM.
			offered?: true;
	  }
> => {
	const tradeBlockedReason = getTradeBlockedReason({
		challengeNoTrades: g.get("challengeNoTrades"),
		gameOver: g.get("gameOver"),
		otherTeamsWantToHire: g.get("otherTeamsWantToHire"),
		phase: g.get("phase"),
		spectator: g.get("spectator"),
		tradesAfterDeadline: g.get("tradesAfterDeadline"),
		draftTrades: draftTradesOn(),
	});
	if (tradeBlockedReason) {
		return {
			accepted: false as const,
			message: `Error! You're not allowed to make trades ${
				tradeBlockedReason === "phase" &&
				g.get("phase") === PHASE.AFTER_TRADE_DEADLINE
					? "after the trade deadline"
					: tradeBlockedReason === "draft"
						? "during the draft"
						: "now"
			}.`,
		};
	}

	const { teams } = await get();
	const tids: [number, number] = [teams[0].tid, teams[1].tid];

	// The summary will return a warning if (there is a problem. In that case,
	// that warning will already be pushed to the user so there is no need to
	// return a redundant message here.
	const s = await summary(teams);

	if (s.warning && !forceTrade) {
		return { accepted: false as const, message: null };
	}

	// Another human GM's team (a league mate's, or another of yours in
	// multi-team mode): no AI judges the deal. Their GM accepted it - the Trade
	// page asks before proposing - so a legal deal goes through. On a league's
	// own server, that is theirs to say (offers.ts).
	if (g.get("userTids").includes(teams[1].tid)) {
		if (env.onServer && !forceTrade && !(await offerOrAccept(teams))) {
			const { region, name } = g.get("teamInfoCache")[teams[1].tid]!;
			return {
				accepted: false as const,
				offered: true,
				message: `Offer sent to the ${region} ${name}.`,
			};
		}
		return accept(teams, tids, env.onServer);
	}

	if (makesNoTrades(teams[1].tid) && !forceTrade) {
		return {
			accepted: false as const,
			message: `Trade rejected! "${NO_MOVES}"`,
		};
	}

	const dv = await new ValueChangeCalculator().evaluate({
		tid: teams[1].tid,
		pidsAdd: teams[0].pids,
		pidsRemove: teams[1].pids,
		dpidsAdd: teams[0].dpids,
		dpidsRemove: teams[1].dpids,
		tradingPartnerTid: g.get("userTid"),
	});

	// The smart CPU on vanilla's rules: what vanilla takes, the team may still
	// turn down - against its direction, or a rival contender's gain
	// (smartCpu/humanTrades.ts).
	let reasons: TradeReasons | undefined;
	if (
		dv > 0 &&
		!forceTrade &&
		smartVanillaOn() &&
		!g.get("userTids").includes(teams[1].tid)
	) {
		const offer = [
			teams[1].tid,
			teams[0].tid,
			{ pids: teams[1].pids, dpids: teams[1].dpids },
			{ pids: teams[0].pids, dpids: teams[0].dpids },
		] as const;
		const guard = await smartGuardOffer(...offer);
		if (!guard.ok) {
			return { accepted: false as const, message: guard.message };
		}
		reasons = await whyTookOffer(...offer);
	}

	if (dv > 0 || forceTrade) {
		return accept(teams, tids, false, reasons);
	}

	// Return a different rejection message based on how close we are to a deal. When dv < 0, the closer to 0, the better the trade for the AI.
	let message;

	if (dv > -2) {
		message = "Close, but not quite good enough.";
	} else if (dv > -5) {
		message = "That's not a good deal for me.";
	} else {
		message = "What, are you crazy?!";
	}

	return { accepted: false as const, message: `Trade rejected! "${message}"` };
};

export default propose;
