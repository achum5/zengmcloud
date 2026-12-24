import { PHASE, POSITION_COUNTS } from "../../../common/constants.ts";
import { bySport } from "../../../common/sportFunctions.ts";
import type { FlatContractInfo, Player } from "../../../common/types.ts";
import { last } from "../../../common/utils.ts";
import { g } from "../../util/index.ts";
import { getHardCap } from "../../util/getHardCap.ts";
import { getContractSummaryOrThrow } from "../contract/index.ts";
import { player, team } from "../index.ts";
import { smartVanillaOn } from "../realisticFrontOffice/isOn.ts";
import { smartVanillaReSign } from "../smartCpu/vanilla.ts";
import { ValueChangeCalculator } from "../team/ValueChangeCalculator.ts";

// Whether a team the computer runs re-signs a player of its own whose contract
// is up, for what he asks. Signs him if so. One for all of a summer's, the best
// of each team first: who has been re-signed counts for the next.
export const cpuReSigner = async (
	// Everybody on a team.
	players: readonly Player[],
) => {
	// Figure out how many players are needed at each position, beyond who is already signed
	type PositionInfo = Record<
		string,
		{
			count: number;
			maxValue: number;
		}
	>;
	const positionInfoByTid = new Map<number, PositionInfo>();

	if (Object.keys(POSITION_COUNTS).length > 0) {
		for (let tid = 0; tid < g.get("numTeams"); tid++) {
			const positionInfo: PositionInfo = {};
			for (const [pos, count] of Object.entries(POSITION_COUNTS)) {
				positionInfo[pos] = {
					count,
					maxValue: 0,
				};
			}
			positionInfoByTid.set(tid, positionInfo);
		}

		for (const p of players) {
			// Only expiring contracts and hard cap rookies!
			if (getContractSummaryOrThrow(p).exp <= g.get("season")) {
				continue;
			}

			const positionInfo = positionInfoByTid.get(p.tid);
			const pos = last(p.ratings).pos;

			if (positionInfo !== undefined && positionInfo[pos] !== undefined) {
				positionInfo[pos].count -= 1;
				if (p.value > positionInfo[pos].maxValue) {
					positionInfo[pos].maxValue = p.value;
				}
			}
		}
	}

	const payrollsByTid = new Map<number, number>();

	// Payrolls are also needed to enforce the secondary hard cap on re-signings,
	// so they are computed unconditionally.
	{
		for (let tid = 0; tid < g.get("numTeams"); tid++) {
			// Payroll for next season, so it doesn't include expiring contracts or unsigned draft picks. Explicit season because the phase isn't updated to RESIGN_PLAYERS until after this function, so the default payroll season would still be this season.
			payrollsByTid.set(tid, await team.getPayroll(tid, g.get("season") + 1));
		}
	}

	const valueChangeCalculator = new ValueChangeCalculator();

	return async (
		p: Player,
		contractDemand: FlatContractInfo,
		draftPick: boolean,
	): Promise<boolean> => {
		let reSignPlayer = true;

		const contract = {
			...contractDemand,
		};
		const payroll = payrollsByTid.get(p.tid);

		const positionInfo = positionInfoByTid.get(p.tid);
		const pos = last(p.ratings).pos;

		if (g.get("salaryCapType") === "hard") {
			if (payroll === undefined) {
				throw new Error(
					"Payroll should always be defined if there is a hard cap",
				);
			}
			if (contract.amount + payroll > g.get("salaryCap")) {
				reSignPlayer = false;
			}

			// Don't go beyond roster needs by position
			if (
				bySport({
					baseball: true,
					basketball: false,
					football: true,
					hockey: true,
				}) &&
				positionInfo !== undefined &&
				positionInfo[pos] !== undefined &&
				positionInfo[pos].count <= 0 &&
				positionInfo[pos].maxValue > p.value
			) {
				reSignPlayer = false;
			}

			// Always sign rookies
			if (draftPick) {
				reSignPlayer = true;
			}
		}

		// Secondary hard cap: a bound team can't re-sign a player over it.
		// Newly-drafted rookies are exempt, so a capped team never has to
		// orphan its own draft picks (their rookie-scale deals are cheap).
		const hardCap = getHardCap(p.tid);
		if (
			!draftPick &&
			Number.isFinite(hardCap) &&
			payroll !== undefined &&
			contract.amount + payroll > hardCap
		) {
			reSignPlayer = false;
		}

		if (reSignPlayer) {
			const mood = await player.moodInfo(p, p.tid, {
				contract: contractDemand,
			});

			if (!mood.willing) {
				// Player must be willing to sign (includes draft picks and first year after expansion, from moodInfo)
				reSignPlayer = false;
			} else {
				// The smart CPU on vanilla's rules: whether it is better off with
				// him on what he asks (smartCpu/vanilla.ts).
				const smartKeep =
					smartVanillaOn() && !draftPick
						? await smartVanillaReSign(p, contract)
						: undefined;
				// Is team better off without him?
				const dv =
					smartKeep !== undefined
						? 0
						: await valueChangeCalculator.evaluate({
								tid: p.tid,
								pidsAdd: [],
								pidsRemove: [p.pid],
								dpidsAdd: [],
								dpidsRemove: [],
								tradingPartnerTid: undefined,
							});

				// Skip re-signing some low value players, otherwise teams fill up their rosters too readily
				const skipBadPlayer =
					contract.amount < g.get("minContract") * 2 && Math.random() < 0.5;

				// More randomness if hard cap
				const whatever =
					g.get("salaryCapType") === "hard" ? Math.random() > 0.1 : true;

				if (
					draftPick ||
					(mood.willing &&
						(smartKeep ?? (dv < 0 && !skipBadPlayer && whatever)))
				) {
					await player.sign(p, p.tid, contract, PHASE.RESIGN_PLAYERS);

					if (positionInfo !== undefined && positionInfo[pos] !== undefined) {
						positionInfo[pos].count -= 1;
						if (p.value > positionInfo[pos].maxValue) {
							positionInfo[pos].maxValue = p.value;
						}
					}

					if (payroll !== undefined) {
						payrollsByTid.set(p.tid, contract.amount + payroll);
					}

					// Need to recompute team value stuff now that a player was signed
					valueChangeCalculator.invalidateCache({
						teams: [p.tid],
					});
				} else {
					reSignPlayer = false;
				}
			}
		}

		return reSignPlayer;
	};
};
