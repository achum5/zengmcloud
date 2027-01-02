import { PHASE } from "../../../common/constants.ts";
import type { Player } from "../../../common/types.ts";
import { g } from "../../util/index.ts";
import { getContractSummary } from "../contract/index.ts";
import { getHardCap } from "../../util/getHardCap.ts";
import { waitingToBeTraded } from "../game/tradableOn.ts";

// THE TRADE RULES ON SALARY, AS THE GM KNOWS THEM: whether a team with this
// payroll may take in `incoming` salary and send out `outgoing` - the checks
// trade/summary.ts makes for one side, without reading the league. A real
// offer is one the rules allow (2026-11-14: offers built without them broke
// the rules 84% of the time, half sending the seller more salary than it may
// take, half the buyer too little back). The trade summary still has the
// last word.
export const salaryRules = (
	tid: number,
	// The team's payroll as the trade summary counts it (team.getPayroll).
	payroll: number,
) => {
	const cap = g.get("salaryCap");
	const capType = g.get("salaryCapType");
	const match = g.get("softCapTradeSalaryMatch");
	const ceiling = getHardCap(tid);
	return (incoming: number, outgoing: number) => {
		const after = payroll + incoming - outgoing;
		if (after > cap) {
			if (capType === "soft") {
				const ratio =
					outgoing > 0
						? Math.floor((100 * incoming) / outgoing)
						: incoming > 0
							? Infinity
							: 100;
				if (ratio > match) {
					return false;
				}
			} else if (capType === "hard" && incoming > outgoing) {
				return false;
			}
		}
		return !(
			Number.isFinite(ceiling) &&
			after > ceiling &&
			incoming > outgoing
		);
	};
};

// And how far a side that isn't allowed is from one that is: about how much more
// it would have to send out, or less take in.
export const salaryShort = (tid: number, payroll: number) => {
	const cap = g.get("salaryCap");
	const capType = g.get("salaryCapType");
	const match = g.get("softCapTradeSalaryMatch");
	const ceiling = getHardCap(tid);
	return (incoming: number, outgoing: number) => {
		const after = payroll + incoming - outgoing;
		const more = incoming - outgoing;
		return Math.max(
			0,
			capType === "soft"
				? Math.min(after - cap, (100 * incoming) / match - outgoing)
				: capType === "hard"
					? Math.min(after - cap, more)
					: 0,
			Math.min(after - ceiling, more),
		);
	};
};

// What salaryRules says, asked once.
export const salaryRulesAllow = (
	tid: number,
	payroll: number,
	incoming: number,
	outgoing: number,
) => salaryRules(tid, payroll)(incoming, outgoing);

// THE SIGNING COOL-OFF, AS THE GM KNOWS IT: a player just signed can't be
// traded for 14 games (player/sign.ts; isUntradable), nor a player whose
// deal has run out once the season is over. For a CPU team whatever God
// Mode lets a person do: with God Mode on (as for the Danger Zone's market
// run) the game's own check lets anybody go, and the CPU traded players it
// had signed the week before.
// `lifted`: a look ahead to when every cool-off running now is over (the
// market's, market.ts laterGains).
export const coolOff = { lifted: false };

export const inCoolOff = (p: Player) => waitingToBeTraded(p);

export const smartTradable = (p: Player) => {
	if (inCoolOff(p) && !coolOff.lifted) {
		return false;
	}
	const contract = getContractSummary(p);
	const phase = g.get("phase");
	return !(
		contract &&
		contract.exp <= g.get("season") &&
		phase > PHASE.PLAYOFFS &&
		phase < PHASE.FREE_AGENCY
	);
};
