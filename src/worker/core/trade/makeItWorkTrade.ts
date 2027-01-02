import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import { formatList } from "../../../common/formatList.ts";
import {
	dealsWithTooFew,
	destinationOf,
	isMultiTeam,
	tradeSides,
} from "../../../common/tradeSides.ts";
import type { TradeTeams } from "../../../common/types.ts";
import { smartVanillaOn } from "../realisticFrontOffice/isOn.ts";
import { ownReadValuer } from "../smartCpu/humanTrades.ts";
import { ValueChangeCalculator } from "../team/ValueChangeCalculator.ts";
import { evenDeal, evenFooting, rosterLimitIssue } from "./fairDeal.ts";
import get from "./get.ts";
import makeItWork, {
	askOf,
	makesNoTrades,
	NO_MOVES,
	type TradeValuer,
} from "./makeItWork.ts";
import { askCpu, gmOf } from "./propose.ts";
import summary from "./summary.ts";
import { workForAll, type Approach } from "./workForAll.ts";

const sameDeal = (a: TradeTeams, b: TradeTeams) =>
	a.every((t, i) =>
		(["pids", "dpids"] as const).every(
			(piece) =>
				t[piece].toString() === b[i]![piece].toString() &&
				t[piece].every(
					(id) =>
						destinationOf(a, t, piece, id) ===
						destinationOf(b, b[i]!, piece, id),
				),
		),
	);

// The trade on the Trade page, if it's another one now.
const keep = async (teams: TradeTeams, teams0: TradeTeams) => {
	const changed = !sameDeal(teams, teams0);
	if (changed) {
		const tr = await get();
		tr.teams = teams;
		await idb.cache.trade.put(tr);
	}
	return changed;
};

const byPerson = (tid: number) => g.get("userTids").includes(tid);

// What is still to be got round, if anything: the page's own warning says what
// breaks the rules, as after BBGM's "What would make this deal work?".
const stillWrong = async (teams: TradeTeams) => {
	if (!(await summary(teams)).warning) {
		return;
	}
	return dealsWithTooFew(teams) === undefined
		? "without breaking the salary cap rules"
		: "with every team trading with at least two of the others";
};

// With another human GM's team, there is no AI to satisfy: BBGM's engine adds
// pieces of any team until the deal is even for them all (fairDeal.ts).
const makeItFair = async (teams0: TradeTeams) => {
	const all = isMultiTeam(teams0) ? "every team" : "both teams";
	const balanced = await evenDeal(teams0);
	if (!balanced) {
		return {
			changed: false,
			message: `Nothing would make this fair for ${all}.`,
		};
	}

	const { teams } = balanced;
	const changed = await keep(teams, teams0);

	const wrong = await stillWrong(teams);
	if (wrong) {
		return {
			changed,
			message: `This would be fair for ${all} if you can get it done ${wrong}.`,
		};
	}
	const fair = changed
		? `This would be fair for ${all}.`
		: `This is already fair for ${all}.`;
	const rosterIssue = await rosterLimitIssue(teams);
	return {
		changed,
		message: rosterIssue ? `${fair} ${rosterIssue}` : fair,
	};
};

// How a CPU team is brought to a trade: BBGM's engine, by what the team would
// say to it. What another team put in for the user may be good value and still
// not what this one would take (a prospect, to a team out to win now): then it's
// worked out from the user's own.
const cpuApproach = (
	valuer: TradeValuer,
	answer: (teams: TradeTeams, side: number) => ReturnType<typeof askCpu>,
): Approach => {
	const lean: Approach["lean"] = (teams, side) =>
		valuer.evaluate(askOf(teams, side));
	return {
		lean,
		happy: async (teams, side) => (await lean(teams, side)) > 0,
		workOut: async (teams, side, passOn) => {
			const search = (from: typeof passOn) =>
				makeItWork(teams, {
					holdUserConstant: false,
					passOn: from,
					side,
					valueChangeCalculator: valuer,
				});
			const worked = await search(passOn);
			if (passOn.length === 0 || (worked && (await answer(worked, side)).ok)) {
				return worked;
			}
			return (await search([])) ?? worked;
		},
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
	const { teams: teams0 } = await get();
	const others = teams0.slice(1);
	if (others.every(({ tid }) => byPerson(tid))) {
		return makeItFair(teams0);
	}

	// What GMs say, each or together
	const cpuSays = (tids: number[], words: string) =>
		`${formatList(tids.map((tid) => gmOf(tid, teams0)))} ${tids.length > 1 ? "GMs" : "GM"}: "${words}"`;

	const cpuTids = others.map(({ tid }) => tid).filter((tid) => !byPerson(tid));
	const wontTrade = cpuTids.filter((tid) => makesNoTrades(tid));
	if (wontTrade.length > 0) {
		return { changed: false, message: cpuSays(wontTrade, NO_MOVES) };
	}

	const vanilla = new ValueChangeCalculator();
	// What a CPU team would answer if it were proposed
	const answer = (teams: TradeTeams, side: number) => {
		const sides = tradeSides(teams);
		return askCpu(
			sides[side]!,
			sides.filter((_, i) => i !== side),
			{ valuer: vanilla, sayWhy: false },
		);
	};
	// The smart CPU on vanilla's rules: what the team would take by its own
	// read too, so the search asks for more (smartCpu/humanTrades.ts).
	const cpu = cpuApproach(
		smartVanillaOn() ? await ownReadValuer(vanilla) : vanilla,
		answer,
	);
	const person = evenFooting();
	const { teams, cantDo } = await workForAll(
		teams0,
		others.map(({ tid }) => (byPerson(tid) ? person : cpu)),
	);

	if (!teams) {
		const { tid } = teams0[cantDo]!;
		return {
			changed: false,
			message: byPerson(tid)
				? `Nothing would make this fair for the ${g.get("teamInfoCache")[tid]?.region} ${g.get("teamInfoCache")[tid]?.name}.`
				: cpuSays([tid], "I can't afford to give up so much."),
		};
	}

	// Not a deal one of them would then turn down.
	const no = [];
	for (const [side, { tid }] of teams.entries()) {
		if (cpuTids.includes(tid)) {
			const said = await answer(teams, side);
			if (!said.ok) {
				no.push(`${gmOf(tid, teams0)} GM: ${said.answer}`);
			}
		}
	}
	if (no.length > 0) {
		return { changed: false, message: no.join(" ") };
	}

	const changed = await keep(teams, teams0);
	const wrong = await stillWrong(teams);
	return {
		changed,
		message: cpuSays(
			cpuTids,
			wrong
				? `Something like this would work if you can figure out how to get it done ${wrong}.`
				: "How does this sound?",
		),
	};
};

export default makeItWorkTrade;
