import { PHASE } from "../../../common/constants.ts";
import { team } from "../index.ts";
import { g } from "../../util/index.ts";
import clear from "./clear.ts";
import { makesNoTrades, NO_MOVES } from "./makeItWork.ts";
import processTrade from "./processTrade.ts";
import summary from "./summary.ts";
import get from "./get.ts";
import { idb } from "../../db/index.ts";
import { formatList } from "../../../common/formatList.ts";
import { hashSavedTrade } from "../../../common/hashSavedTrade.ts";
import { draftTradesOn } from "../sync/draftNight.ts";
import { getTradeBlockedReason } from "../../../common/transactionPhases.ts";
import { ValueChangeCalculator } from "../team/ValueChangeCalculator.ts";
import {
	isMultiTeam,
	tradeSides,
	type TradeSide,
} from "../../../common/tradeSides.ts";
import type { TradeReasons, TradeTeams } from "../../../common/types.ts";
import { smartVanillaOn } from "../realisticFrontOffice/isOn.ts";
import { smartGuardOffer, whyTookOffer } from "../smartCpu/humanTrades.ts";
import { env } from "../../util/env.ts";
import { offerOrAccept } from "./offers.ts";

const accept = async (
	teams: TradeTeams,
	// Made by two GMs or more, on their league's server: not one's to take back.
	byBoth = false,
	// Why each CPU team took it, for the Trade Summary.
	reasons: (TradeReasons | undefined)[] = [],
) => {
	const hash = hashSavedTrade(teams);
	const undo = await processTrade(
		teams,
		hash,
		undefined,
		reasons.some(Boolean) ? reasons : undefined,
	);

	await idb.cache.savedTrades.delete(hash);

	await clear();

	// Auto-sort team rosters
	for (const { tid } of teams) {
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

const REJECTED = "Trade rejected! ";

// A GM by the team's region, as BBGM has it - and its name, where another team
// the user is asking in the same trade is of the same region.
export const gmOf = (tid: number, teams: TradeTeams) => {
	const { region, name } = g.get("teamInfoCache")[tid]!;
	const alike = teams
		.slice(1)
		.some(
			(t) => t.tid !== tid && g.get("teamInfoCache")[t.tid]?.region === region,
		);
	return alike ? `${region} ${name}` : region;
};

// What a CPU team makes of its side of a trade with the user, whoever else is
// in it: it answers as if it made all of it with the user. So a third team
// never gets anybody a deal this one wouldn't take from them straight.
export const askCpu = async (
	side: TradeSide,
	others: readonly TradeSide[],
	{
		valuer = new ValueChangeCalculator(),
		sayWhy = true,
	}: {
		// The same as it always asks, if it's at hand already.
		valuer?: Pick<ValueChangeCalculator, "evaluate">;
		// With its reasons for taking it
		sayWhy?: boolean;
	} = {},
): Promise<
	{ ok: true; reasons?: TradeReasons } | { ok: false; answer: string }
> => {
	const { tid, gives, gets } = side;
	const userTid = g.get("userTid");

	if (makesNoTrades(tid)) {
		return { ok: false, answer: `"${NO_MOVES}"` };
	}

	const dv = await valuer.evaluate({
		tid,
		pidsAdd: gets.pids,
		pidsRemove: gives.pids,
		dpidsAdd: gets.dpids,
		dpidsRemove: gives.dpids,
		tradingPartnerTid: userTid,
		others: others.map((other) => ({
			tid: other.tid,
			pidsAdd: other.gets.pids,
			pidsRemove: other.gives.pids,
		})),
	});

	if (dv > 0) {
		// The smart CPU on vanilla's rules: what vanilla takes, the team may still
		// turn down - against its direction, or a rival contender's gain
		// (smartCpu/humanTrades.ts).
		if (!smartVanillaOn()) {
			return { ok: true };
		}
		const guard = await smartGuardOffer(tid, userTid, gives, gets, others);
		return guard.ok
			? {
					ok: true,
					reasons: sayWhy
						? await whyTookOffer(tid, userTid, gives, gets)
						: undefined,
				}
			: { ok: false, answer: guard.message.replace(REJECTED, "") };
	}

	// Return a different rejection message based on how close we are to a deal. When dv < 0, the closer to 0, the better the trade for the AI.
	return {
		ok: false,
		answer:
			dv > -2
				? '"Close, but not quite good enough."'
				: dv > -5
					? '"That\'s not a good deal for me."'
					: '"What, are you crazy?!"',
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
			// It's with the other team's GM (or GMs).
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

	// The summary will return a warning if (there is a problem. In that case,
	// that warning will already be pushed to the user so there is no need to
	// return a redundant message here.
	const s = await summary(teams);

	if (s.warning && !forceTrade) {
		return { accepted: false as const, message: null };
	}

	const sides = tradeSides(teams);
	const byPerson = (tid: number) => g.get("userTids").includes(tid);

	// Every CPU team in it has to want its side.
	const reasons: (TradeReasons | undefined)[] = teams.map(() => undefined);
	if (!forceTrade) {
		const no: string[] = [];
		for (const [i, side] of sides.entries()) {
			if (i === 0 || byPerson(side.tid)) {
				continue;
			}
			const said = await askCpu(
				side,
				sides.filter((other) => other !== side),
			);
			if (said.ok) {
				reasons[i] = said.reasons;
			} else {
				no.push(
					isMultiTeam(teams)
						? `${gmOf(side.tid, teams)} GM: ${said.answer}`
						: said.answer,
				);
			}
		}
		if (no.length > 0) {
			return {
				accepted: false as const,
				message: `${REJECTED}${no.join(" ")}`,
			};
		}
	}

	// Another human GM's team (a league mate's, or another of yours in
	// multi-team mode): no AI judges their side. Their GM accepted it - the Trade
	// page asks before proposing - so a legal deal goes through. On a league's
	// own server, that is theirs to say (offers.ts).
	const people = teams.slice(1).filter(({ tid }) => byPerson(tid));
	const byBoth = people.length > 0 && env.onServer;
	if (byBoth && !forceTrade) {
		const waitingFor = await offerOrAccept(teams);
		if (waitingFor.length > 0) {
			return {
				accepted: false as const,
				offered: true,
				message: `Offer sent to the ${formatList(
					waitingFor.map((tid) => {
						const { region, name } = g.get("teamInfoCache")[tid]!;
						return `${region} ${name}`;
					}),
				)}.`,
			};
		}
	}

	return accept(teams, byBoth, reasons);
};

export default propose;
