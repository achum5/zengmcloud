import { idb } from "../../db/index.ts";
import { g, helpers } from "../../util/index.ts";
import makeItWork, { makesNoTrades, NO_MOVES } from "./makeItWork.ts";
import summary from "./summary.ts";
import get from "./get.ts";
import { ValueChangeCalculator } from "../team/ValueChangeCalculator.ts";
import { smartVanillaOn } from "../realisticFrontOffice/isOn.ts";
import { ownReadValuer, smartGuardOffer } from "../smartCpu/humanTrades.ts";
import { evenDeal, rosterLimitIssue } from "./fairDeal.ts";
import { isMultiTeam } from "../../../common/tradeSides.ts";
import type { TradeTeams } from "../../../common/types.ts";

const sameDeal = (a: TradeTeams, b: TradeTeams) =>
	([0, 1] as const).every(
		(i) =>
			a[i].tid === b[i].tid &&
			a[i].pids.toString() === b[i].pids.toString() &&
			a[i].dpids.toString() === b[i].dpids.toString(),
	);

// With another human GM's team, there is no AI to satisfy: BBGM's engine adds
// pieces of either team until the deal is even for both (fairDeal.ts).
const makeItFair = async (teams0: TradeTeams) => {
	const balanced = await evenDeal(teams0);
	if (!balanced) {
		return {
			changed: false,
			message: "Nothing would make this fair for both teams.",
		};
	}

	const changed = !sameDeal(balanced.teams, teams0);
	if (changed) {
		const tr = await get();
		tr.teams = balanced.teams;
		await idb.cache.trade.put(tr);
	}

	// Salary cap rules: the page's own warning says what breaks them, as
	// after BBGM's "What would make this deal work?".
	if ((await summary(balanced.teams)).warning) {
		return {
			changed,
			message:
				"This would be fair for both teams if you can get it done without breaking the salary cap rules.",
		};
	}
	const fair = changed
		? "This would be fair for both teams."
		: "This is already fair for both teams.";
	const rosterIssue = await rosterLimitIssue(balanced.teams);
	return {
		changed,
		message: rosterIssue ? `${fair} ${rosterIssue}` : fair,
	};
};

/**
 * Make a trade work
 *
 * This should be called for a trade negotiation, as it will update the trade objectStore.
 *
 * @memberOf core.trade
 * @return {Promise.string} Resolves to a string containing a message to be displayed to the user, as if it came from the AI GM.
 */
const makeItWorkTrade = async () => {
	const tr = await get();
	const teams0 = tr.teams;
	if (isMultiTeam(teams0)) {
		// (The page doesn't ask.)
		return {
			changed: false,
			message: "That only works for a trade between two teams.",
		};
	}
	if (g.get("userTids").includes(teams0[1].tid)) {
		return makeItFair(teams0);
	}
	if (makesNoTrades(teams0[1].tid)) {
		return {
			changed: false,
			message: `${g.get("teamInfoCache")[teams0[1].tid]?.region} GM: "${NO_MOVES}"`,
		};
	}
	const vanilla = new ValueChangeCalculator();
	// The smart CPU on vanilla's rules: what the team would take by its own
	// read too, so the search asks for more (smartCpu/humanTrades.ts).
	const valueChangeCalculator =
		smartVanillaOn() && !g.get("userTids").includes(teams0[1].tid)
			? await ownReadValuer(vanilla)
			: vanilla;
	const teams = await makeItWork(helpers.deepCopy(teams0), {
		holdUserConstant: false,
		valueChangeCalculator,
	});

	// The smart CPU on vanilla's rules: not a deal it would then turn down
	// (smartCpu/humanTrades.ts).
	if (teams && smartVanillaOn() && !g.get("userTids").includes(teams[1].tid)) {
		const guard = await smartGuardOffer(
			teams[1].tid,
			teams[0].tid,
			{ pids: teams[1].pids, dpids: teams[1].dpids },
			{ pids: teams[0].pids, dpids: teams[0].dpids },
		);
		if (!guard.ok) {
			return {
				changed: false,
				message: `${g.get("teamInfoCache")[teams0[1].tid]?.region} GM: ${guard.message.replace("Trade rejected! ", "")}`,
			};
		}
	}

	if (!teams) {
		return {
			changed: false,
			message: `${g.get("teamInfoCache")[teams0[1].tid]?.region} GM: "I can't afford to give up so much."`,
		};
	}

	const s = await summary(teams); // Store AI's proposed trade in database, if it's different

	let updated = false;

	for (const i of [0, 1] as const) {
		if (teams[i].tid !== teams0[i].tid) {
			updated = true;
			break;
		}

		if (teams[i].pids.toString() !== teams0[i].pids.toString()) {
			updated = true;
			break;
		}

		if (teams[i].dpids.toString() !== teams0[i].dpids.toString()) {
			updated = true;
			break;
		}
	}

	if (updated) {
		const tr2 = await get();
		tr2.teams = teams;
		await idb.cache.trade.put(tr2);
	}

	if (s.warning) {
		return {
			changed: updated,
			message: `${
				g.get("teamInfoCache")[teams[1].tid]?.region
			} GM: "Something like this would work if you can figure out how to get it done without breaking the salary cap rules."`,
		};
	}

	return {
		changed: updated,
		message: `${
			g.get("teamInfoCache")[teams[1].tid]?.region
		} GM: "How does this sound?"`,
	};
};

export default makeItWorkTrade;
