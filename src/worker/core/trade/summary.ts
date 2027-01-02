import { player, team } from "../index.ts";
import { idb } from "../../db/index.ts";
import { g, helpers } from "../../util/index.ts";
import type {
	Player,
	TradeSummary,
	TradeTeams,
} from "../../../common/types.ts";
import { dealsWithTooFew, destinationOf } from "../../../common/tradeSides.ts";
import { orderBy } from "../../../common/utils.ts";
import isUntradable from "./isUntradable.ts";
import { getHardCap } from "../../util/getHardCap.ts";

const getTeamOvr = async (playersRaw: Player[]) => {
	const players = await player.formatAll(playersRaw, {
		attrs: ["injury", "value"],
		fuzz: true,
		ratings: ["ovr", "pos", "ovrs"],
		season: g.get("season"),
		// Feeds team.ovr, never a screen.
		coarsenRatings: false,
	});

	return team.ovr(players);
};

/**
 * Create a summary of the trade, for eventual display to the user.
 *
 * @memberOf core.trade
 * @param {Array.<Object>} teams Array of objects containing the assets for the teams in the trade. The first object is for the user's team and the rest are for the others. Values in the objects are tid (team ID), pids (player IDs) and dpids (draft pick IDs).
 * @return {Promise.Object} Resolves to an object containing the trade summary.
 */
const summary = async (teams: TradeTeams): Promise<TradeSummary> => {
	const s = {
		teams: teams.map(({ tid }) => ({
			name: `${g.get("teamInfoCache")[tid]?.region} ${
				g.get("teamInfoCache")[tid]?.name
			}`,
			ovrAfter: 0,
			ovrBefore: 0,
			payrollAfterTrade: 0,
			payrollBeforeTrade: 0,
			picks: [],
			total: 0,
			trade: [],
			gets: { picks: [], total: 0, trade: [] },
		})),
	} as unknown as TradeSummary;
	const indexByTid = new Map(teams.map(({ tid }, i) => [tid, i]));

	// Calculate properties of the trade
	const staying: Player[][] = [];
	const arriving: Player[][] = teams.map(() => []);
	for (const [i, t] of teams.entries()) {
		const side = s.teams[i]!;
		const getsIt = (piece: "pids" | "dpids", id: number) =>
			indexByTid.get(destinationOf(teams, t, piece, id))!;

		const playersBefore = await idb.cache.players.indexGetAll(
			"playersByTid",
			t.tid,
		);
		const goes = (p: Player) =>
			t.pids.includes(p.pid) && !isUntradable(p).untradable;
		const playersOrdered = orderBy(
			playersBefore.filter((p) => goes(p)),
			"valueFuzz",
			"desc",
		);
		side.trade = await player.formatAll(playersOrdered, {
			attrs: ["pid", "name", "contract", "draft"],
			season: g.get("season"),
		});
		side.total = side.trade.reduce((memo, p) => memo + p.contract.amount, 0);
		for (const p of side.trade) {
			s.teams[getsIt("pids", p.pid)]!.gets.trade.push({
				...p,
				fromTid: t.tid,
			});
		}

		const picks = await idb.cache.draftPicks.indexGetAll(
			"draftPicksByTid",
			t.tid,
		);
		for (const dp of picks) {
			if (t.dpids.includes(dp.dpid)) {
				const pick = {
					dpid: dp.dpid,
					desc: await helpers.pickDesc(dp, "short"),
					pick: dp.pick,
					round: dp.round,
					season: dp.season,
				};
				side.picks.push(pick);
				s.teams[getsIt("dpids", dp.dpid)]!.gets.picks.push({
					...pick,
					fromTid: t.tid,
				});
			}
		}

		side.ovrBefore = await getTeamOvr(playersBefore);

		staying[i] = playersBefore.filter((p) => !goes(p));
		for (const p of playersBefore) {
			if (goes(p)) {
				arriving[getsIt("pids", p.pid)]!.push(p);
			}
		}
	}

	const overCap: boolean[] = [];
	const ratios: number[] = [];
	for (const [i, side] of s.teams.entries()) {
		side.ovrAfter = await getTeamOvr([...staying[i]!, ...arriving[i]!]);

		// What it takes in and sends out, in salary.
		const outgoing = side.total;
		const incoming = side.gets.trade.reduce(
			(memo, p) => memo + p.contract.amount,
			0,
		);
		side.gets.total = incoming;

		if (outgoing > 0) {
			ratios[i] = Math.floor((100 * incoming) / outgoing);
		} else if (incoming > 0) {
			ratios[i] = Infinity;
		} else {
			ratios[i] = 100;
		}

		side.payrollBeforeTrade = (await team.getPayroll(teams[i]!.tid)) / 1000;
		side.payrollAfterTrade = side.payrollBeforeTrade + incoming - outgoing;
		overCap[i] = side.payrollAfterTrade > g.get("salaryCap") / 1000;
	}

	const softCapTradeSalaryMatch = g.get("softCapTradeSalaryMatch");

	// Each team has to keep to the cap's rules on its own. The first that
	// doesn't is the one the warning is about.
	const overSoftCap =
		g.get("salaryCapType") === "soft"
			? s.teams.findIndex(
					(_, i) => ratios[i]! > softCapTradeSalaryMatch && overCap[i],
				)
			: -1;

	const overHardCap =
		g.get("salaryCapType") === "hard"
			? s.teams.findIndex(
					(side, i) =>
						overCap[i] && side.payrollAfterTrade > side.payrollBeforeTrade,
				)
			: -1;

	// Secondary hard cap: an absolute ceiling for bound teams. Being over it does
	// NOT freeze a team out of trading - it only stops them TAKING MONEY ON. A
	// deal that leaves their payroll flat or lower is fine however far over they
	// are, which is what keeps pick-for-pick swaps and salary dumps available;
	// picks carry no salary, and blocking those was just a team stuck.
	let hardCapCeiling: { name: string; over: number; added: number } | undefined;
	for (const [i, side] of s.teams.entries()) {
		const ceiling = getHardCap(teams[i]!.tid) / 1000;
		const after = side.payrollAfterTrade;
		const added = after - side.payrollBeforeTrade;
		if (Number.isFinite(ceiling) && after > ceiling && added > 0) {
			hardCapCeiling = { name: side.name, over: after - ceiling, added };
			break;
		}
	}

	const tooFew = dealsWithTooFew(teams);

	if (hardCapCeiling) {
		s.warning = `This trade is not allowed because it adds ${helpers.formatCurrency(
			hardCapCeiling.added,
			"M",
		)} to the payroll of the ${
			hardCapCeiling.name
		} and puts them over their hard cap by ${helpers.formatCurrency(
			hardCapCeiling.over,
			"M",
		)}.`;
		s.warningAmount = hardCapCeiling.over;
	} else if (overSoftCap >= 0) {
		const side = s.teams[overSoftCap]!;
		// The over-cap team receives `incoming` and sends `outgoing` (both in $M).
		// To satisfy the match (receives <= match% of what it sends) the cheapest
		// literal fix is to send out more salary; this is exactly how much more.
		const incoming = side.gets.total;
		const outgoing = side.total;
		const extraOutgoing = (100 * incoming) / softCapTradeSalaryMatch - outgoing;
		s.warning = `The ${side.name} are over the salary cap, so the players it receives must have a combined salary of less than ${softCapTradeSalaryMatch}% of the salaries of the players it trades away. Currently, that value is ${ratios[overSoftCap]}%. They'd need to trade away about ${helpers.formatCurrency(
			extraOutgoing,
			"M",
		)} more in salary to make it work.`;
		s.warningAmount = ratios[overSoftCap];
	} else if (overHardCap >= 0) {
		const side = s.teams[overHardCap]!;
		const amountIncrease = side.payrollAfterTrade - side.payrollBeforeTrade;
		const amountOverCap = side.payrollAfterTrade - g.get("salaryCap") / 1000;
		s.warning = `This trade is not allowed because it increases the payroll of the ${
			side.name
		} by ${helpers.formatCurrency(
			amountIncrease,
			"M",
		)} and puts them over the salary cap by ${helpers.formatCurrency(
			amountOverCap,
			"M",
		)}.`;
		s.warningAmount = amountOverCap;
	} else if (
		tooFew !== undefined &&
		teams.some(({ pids, dpids }) => pids.length > 0 || dpids.length > 0)
	) {
		s.warning = `Every team in this trade has to trade with at least two of the others. The ${
			s.teams[indexByTid.get(tooFew)!]!.name
		} don't yet.`;
	}

	return s;
};

export default summary;
