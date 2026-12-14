import { PLAYER } from "../../../common/constants.ts";
import type { Player } from "../../../common/types.ts";
import { currentOutlook } from "../realisticFrontOffice/market.ts";
import { ensureRetention } from "../realisticFrontOffice/outlook.ts";
import { timed } from "./clock.ts";
import { signedOn, smartSigningPrice, viewFor } from "./signing.ts";
import { VANILLA_FA_CANDIDATES } from "./vanilla.ts";
import type { Holdings } from "./worth.ts";

// WHAT FREE AGENTS ASK, FROM THE TEAMS THAT SIGN THEM (docs/smart-cpu.md,
// "Free agents' asks from the teams' own reads"). A free agent's ask comes
// from the game's auction (freeAgents/normalizeContractDemands.ts): round
// after round every team with room bids, and a player drawing two bids asks
// more, one drawing none asks less, until about one team wants him at his
// price. In vanilla a team bids on players drawn at random by value, as
// vanilla's teams sign. With the smart CPU on, a CPU team signs the free
// agent it gains most from at his ask, by more than its read of him could be
// off (vanilla.ts) - so in the auction each team bids the same way: of the
// ten best free agents it may sign at their asks with the room it has now,
// the one it gains most from, then the best of the rest with the room left.
// A player's ask lands where the teams that will sign him would.
//
// For free agents as free agency opens and in season (a release). Not for
// re-signing's asks: that auction counts every expiring contract as on the
// market, and bidders who go for the best leave everyone past the first few
// dozen with no bid at all - asking the minimum of his own team.
//
// Asks priced by vanilla's bidders were above what any smart team would pay
// for most good free agents: arena leagues ended free agency with most of the
// 55+ unsigned, and they signed on opening night once the preseason's auction
// (with the summer's room spent) had brought their asks down.

// Off, vanilla's bidders, for a run each way (test/smart/loadLeague.ts,
// ASK_SET).
export const smartAskSettings = { on: true };

// A team's gain from a signing at a few salaries, read in between: the
// auction moves asks a little every round, and a read of the team on him is
// a full valuation. As shares of the maximum contract, closer together where
// most asks land; the minimum is read on its own.
const GRID = [0.05, 0.1, 0.16, 0.23, 0.3, 0.38, 0.47, 0.57, 0.68, 0.8, 0.9, 1];

export type AskBidder = {
	// The players a team bids on this round, in order: each the one it gains
	// most from at his ask by more than its margin, among the best by value it
	// may sign with the room it has left.
	bids: <T extends { p: Player; contractAmount: number }>(
		tid: number,
		available: readonly T[],
		capSpace: number,
	) => Promise<T[]>;
};

export const askBidder = async ({
	minContract,
	maxContract,
	termsOf,
}: {
	minContract: number;
	maxContract: number;
	// What he asks for if the auction prices him at this amount.
	termsOf: (p: Player, amount: number) => { amount: number; exp: number };
}): Promise<AskBidder> => {
	const outlook = await currentOutlook();
	const view = viewFor(outlook);
	const amounts = [
		minContract,
		...GRID.map((x) => x * maxContract).filter((x) => x > minContract),
	];
	const held = new Map<number, Holdings>();
	const none = { players: [], picks: [] };
	// By team and player, at each salary read: what signing him gains it, and
	// by how much that clears its margin.
	const reads = new Map<string, { gain: number; over: number }[]>();

	const readAt = (tid: number, h: Holdings, p: Player, i: number) => {
		const terms = termsOf(p, amounts[i]!);
		const gain = smartSigningPrice(
			outlook,
			{ tid, players: h.players, picks: h.picks },
			p,
			terms,
		).net;
		const margin = view.marginNow(tid, none, {
			players: [signedOn(p, tid, terms)],
			picks: [],
		});
		return { gain, over: gain - margin };
	};

	// What signing him at this price gains the team, and past its margin.
	const read = async (tid: number, p: Player, amount: number) => {
		let h = held.get(tid);
		if (!h) {
			h = await view.holdingsOf(tid);
			held.set(tid, h);
		}
		const key = `${tid}:${p.pid}`;
		let at = reads.get(key);
		if (!at) {
			await ensureRetention(outlook, [p], tid);
			at = [];
			reads.set(key, at);
		}
		let i = 0;
		while (i < amounts.length - 2 && amounts[i + 1]! < amount) {
			i += 1;
		}
		const lo = (at[i] ??= readAt(tid, h, p, i));
		const hi = (at[i + 1] ??= readAt(tid, h, p, i + 1));
		const t = Math.min(
			1,
			Math.max(0, (amount - amounts[i]!) / (amounts[i + 1]! - amounts[i]!)),
		);
		return {
			gain: lo.gain + t * (hi.gain - lo.gain),
			over: lo.over + t * (hi.over - lo.over),
		};
	};

	return {
		bids: (tid, available, capSpace) =>
			timed("ask bids", async () => {
				const out: (typeof available)[number][] = [];
				if (!outlook.teams.has(tid)) {
					return out;
				}
				// Free agents only: a player still under contract (the market's
				// stand-ins for next summer's free agents) can't be signed now.
				const byValue = available
					.filter((x) => x.p.tid === PLAYER.FREE_AGENT)
					.sort((a, b) => b.p.value - a.p.value || a.p.pid - b.p.pid);
				let room = capSpace;
				while (room > minContract) {
					let best: { x: (typeof available)[number]; gain: number } | undefined;
					let tried = 0;
					for (const x of byValue) {
						if (tried >= VANILLA_FA_CANDIDATES) {
							break;
						}
						if (out.includes(x) || x.contractAmount > room) {
							continue;
						}
						tried += 1;
						const { gain, over } = await read(tid, x.p, x.contractAmount);
						if (over > 0 && (!best || gain > best.gain)) {
							best = { x, gain };
						}
					}
					if (!best) {
						break;
					}
					out.push(best.x);
					room -= best.x.contractAmount;
				}
				return out;
			}),
	};
};
