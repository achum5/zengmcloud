import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import { formatList } from "../../../common/formatList.ts";
import {
	dealsWithTooFew,
	destinationOf,
	isMultiTeam,
	tradedWith,
	tradeSides,
	withDestinations,
} from "../../../common/tradeSides.ts";
import type { TradeTeams } from "../../../common/types.ts";
import { smartVanillaOn } from "../realisticFrontOffice/isOn.ts";
import { ownReadValuer } from "../smartCpu/humanTrades.ts";
import { ValueChangeCalculator } from "../team/ValueChangeCalculator.ts";
import {
	dealEvenness,
	evenDeal,
	evenFooting,
	rosterLimitIssue,
} from "./fairDeal.ts";
import changeTeams, { couldComeIn } from "./changeTeams.ts";
import fitCap from "./fitCap.ts";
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
	a.length === b.length &&
	a.every(
		(t, i) =>
			t.tid === b[i]!.tid &&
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

// What came of it: the trade on the Trade page now, if that's another one.
type Kept = { changed: boolean; teams?: TradeTeams };
type Help = Kept & { message: string };

const keep = async (teams: TradeTeams, teams0: TradeTeams): Promise<Kept> => {
	const changed = !sameDeal(teams, teams0);
	if (changed) {
		await changeTeams(teams);
	}
	return { changed, teams: changed ? teams : undefined };
};

// What GMs say, each or together
const cpuSays = (tids: number[], words: string, teams: TradeTeams) =>
	`${formatList(tids.map((tid) => gmOf(tid, teams)))} ${tids.length > 1 ? "GMs" : "GM"}: "${words}"`;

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
const makeItFair = async (teams0: TradeTeams): Promise<Help> => {
	const all = isMultiTeam(teams0) ? "every team" : "both teams";
	const balanced = await evenDeal(teams0);
	if (!balanced) {
		return {
			changed: false,
			message: `Nothing would make this fair for ${all}.`,
		};
	}

	const { teams } = balanced;
	const kept = await keep(teams, teams0);

	const wrong = await stillWrong(teams);
	if (wrong) {
		return {
			...kept,
			message: `This would be fair for ${all} if you can get it done ${wrong}.`,
		};
	}
	const fair = kept.changed
		? `This would be fair for ${all}.`
		: `This is already fair for ${all}.`;
	const rosterIssue = await rosterLimitIssue(teams);
	return {
		...kept,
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
const makeItWorkTrade = async (): Promise<Help> => {
	const { teams: teams0 } = await get();
	const others = teams0.slice(1);
	if (others.every(({ tid }) => byPerson(tid))) {
		return makeItFair(teams0);
	}

	const cpuTids = others.map(({ tid }) => tid).filter((tid) => !byPerson(tid));
	const wontTrade = cpuTids.filter((tid) => makesNoTrades(tid));
	if (wontTrade.length > 0) {
		return { changed: false, message: cpuSays(wontTrade, NO_MOVES, teams0) };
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
				: cpuSays([tid], "I can't afford to give up so much.", teams0),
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

	const kept = await keep(teams, teams0);
	const wrong = await stillWrong(teams);
	return {
		...kept,
		message: cpuSays(
			cpuTids,
			wrong
				? `Something like this would work if you can figure out how to get it done ${wrong}.`
				: "How does this sound?",
			teams0,
		),
	};
};

/**
 * Make the trade on the Trade page work, the salary cap too (fitCap.ts).
 *
 * @param put The pieces this and makeItWorkTrade put in it before, and that are
 * still in it, and the teams brought into it. They aren't what the user asked for, so it is worked
 * out again without them: one that has been ruled out since takes what came with
 * it along.
 */
export const fitCapTrade = async (put: {
	tids: readonly number[];
	pids: readonly number[];
	dpids: readonly number[];
}): Promise<Help> => {
	const tr = await get();
	const teams0 = tr.teams;
	const cpuTids = teams0
		.slice(1)
		.map(({ tid }) => tid)
		.filter((tid) => !byPerson(tid));
	const wontTrade = cpuTids.filter((tid) => makesNoTrades(tid));
	if (wontTrade.length > 0) {
		return { changed: false, message: cpuSays(wontTrade, NO_MOVES, teams0) };
	}

	const byUser = (piece: "pids" | "dpids", id: number) =>
		!put[piece].includes(id);
	const without = teams0.map((t) => ({
		...t,
		pids: t.pids.filter((id) => byUser("pids", id)),
		dpids: t.dpids.filter((id) => byUser("dpids", id)),
	}));
	// (If none of what's left is the user's, it's that which is to fit.)
	const picked = without.some((t) => t.pids.length + t.dpids.length > 0)
		? without
		: teams0;
	const had = teams0.flatMap(({ tid, pids, dpids }) => [
		...pids
			.filter((id) => !byUser("pids", id))
			.map((id) => ({ tid, piece: "pids" as const, id })),
		...dpids
			.filter((id) => !byUser("dpids", id))
			.map((id) => ({ tid, piece: "dpids" as const, id })),
	]);
	const partners = tradedWith(picked);
	const start = withDestinations(
		picked.filter(
			({ tid }, i) =>
				i < 2 || !put.tids.includes(tid) || partners.get(tid)!.size > 0,
		),
	) as TradeTeams;

	// Any CPU team could come into it: a person's only if the user puts it in.
	const others = couldComeIn(
		tr,
		start,
		(await idb.cache.teams.getAll())
			.filter(({ disabled, tid }) => !disabled && !byPerson(tid))
			.map(({ tid }) => tid),
	);

	const teams = await fitCap(start, had, others);
	if (!teams) {
		return {
			changed: false,
			message:
				"Nothing would make this work under the salary cap, even with another team in it.",
		};
	}
	const kept = await keep(teams, teams0);
	const cameIn = teams.find(({ tid }) => !start.some((t) => t.tid === tid));
	const fits = `This fits the salary cap${
		cameIn
			? ` with the ${g.get("teamInfoCache")[cameIn.tid]!.region} ${g.get("teamInfoCache")[cameIn.tid]!.name} in it too`
			: ""
	}.`;
	const cpuTeams = teams.slice(1).filter(({ tid }) => !byPerson(tid));
	if (cpuTeams.length > 0) {
		return {
			...kept,
			message: cpuSays(
				cpuTeams.map(({ tid }) => tid),
				`${fits} How does it sound?`,
				teams,
			),
		};
	}
	const all = isMultiTeam(teams) ? "every team" : "both teams";
	return {
		...kept,
		message: (await dealEvenness(teams)).even
			? `This would be fair for ${all}, and it fits the salary cap.`
			: `This fits the salary cap, but it isn't even for ${all}.`,
	};
};

export default makeItWorkTrade;
