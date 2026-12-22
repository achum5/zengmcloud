import { useEffect, useSyncExternalStore } from "react";
import {
	americanToDecimal,
	combinedDecimalOdds,
	decimalToAmerican,
	parlayConflict,
} from "../../../common/sportsbook.ts";
import { useLocal } from "../../util/local.ts";
import { realtimeUpdate } from "../../util/realtimeUpdate.ts";
import { toWorker } from "../../util/toWorker.ts";
import { followed, type SlipPick, without } from "./followed.ts";
import type { Offer, Offers } from "./offers.ts";

// THE BET SLIP: one for the whole book, so picks from several games' pages go
// on the same slip. A pick follows the board: on a page that offers it, it's at
// the price and the line it's at now (`was`: what it was tapped at), and
// `closed` while the board has it down.

type Receipt = { title: string; sub: string; stake: number; toWin: number };

type Slip = {
	// Whose it is: this team's, in this league.
	owner: string;
	picks: SlipPick[];
	parlay: boolean;
	parlayStake: string;
	// What was just placed, till it's dismissed or a new pick goes in.
	receipt?: Receipt[];
	placing: boolean;
	// Why it wasn't placed.
	problem?: string;
	// Pulled up, on a phone.
	open: boolean;
};

const empty = (owner: string): Slip => ({
	owner,
	picks: [],
	parlay: false,
	parlayStake: "",
	placing: false,
	open: false,
});

let slip = empty("");
const subs = new Set<() => void>();
const set = (change: Partial<Slip>) => {
	slip = { ...slip, ...change };
	for (const f of subs) {
		f();
	}
};
const subscribe = (f: () => void) => {
	subs.add(f);
	return () => {
		subs.delete(f);
	};
};

const amount = (text: string) => Math.max(0, Number.parseFloat(text) || 0);

// (How big a roster is, for what can't both win: the awards board knows, and
// its picks are still on the slip on another page.)
let conflictOpts: Parameters<typeof parlayConflict>[1];

const errorText = (error: unknown) =>
	error instanceof Error ? error.message : "Could not place bet.";

export const useBetSlip = ({
	canBet,
	offers,
	page,
	sizes,
	tid,
}: {
	// (Only someone coaching a school bets on the college book.)
	canBet: boolean;
	// Everything this page offers now.
	offers: Offers;
	page: string;
	sizes?: { allStarRosterSize?: number; allRookieSpots?: number };
	tid: number;
}) => {
	const { lid } = useLocal(["lid"]);
	const owner = `${lid}-${tid}`;
	const stored = useSyncExternalStore(subscribe, () => slip);
	const now = stored.owner === owner ? stored : empty(owner);

	useEffect(() => {
		if (sizes) {
			conflictOpts = sizes;
		}
		if (slip.owner !== owner) {
			set(empty(owner));
			return;
		}
		const picks = followed(slip.picks, offers, page);
		if (picks !== slip.picks) {
			set({ picks });
		}
	}, [offers, owner, page, sizes]);

	const { parlayStake, picks } = now;
	const open = picks.filter((pick) => !pick.closed);
	const canParlay = picks.length >= 2;
	const parlay = now.parlay && canParlay;
	const conflict = canParlay
		? parlayConflict(
				picks.map(({ offer }) => offer.market),
				conflictOpts ?? {},
			)
		: undefined;
	const parlayDecimal = combinedDecimalOdds(
		picks.map(({ offer }) => offer.odds),
	);

	const staked = open.filter((pick) => amount(pick.stake) > 0);
	const risk = parlay
		? amount(parlayStake)
		: staked.reduce((sum, pick) => sum + amount(pick.stake), 0);
	const pays = parlay
		? risk * parlayDecimal
		: staked.reduce(
				(sum, pick) =>
					sum + amount(pick.stake) * americanToDecimal(pick.offer.odds),
				0,
			);

	const place = async () => {
		if (slip.placing || risk <= 0) {
			return;
		}
		set({ placing: true, problem: undefined });
		const bet = ({ offer }: SlipPick, stake: number) => ({
			market: offer.market,
			stake,
			americanOdds: offer.odds,
			label: `${offer.title} — ${offer.sub}`,
		});
		const receipt: Receipt[] = parlay
			? [
					{
						title: `${picks.length}-leg parlay`,
						sub: picks.map(({ offer }) => offer.title).join(", "),
						stake: risk,
						toWin: pays - risk,
					},
				]
			: staked.map(({ offer, stake }) => ({
					title: offer.title,
					sub: offer.sub,
					stake: amount(stake),
					toWin: amount(stake) * (americanToDecimal(offer.odds) - 1),
				}));
		try {
			// One call: every pick is checked together, and they all go in or none
			// does.
			await toWorker(
				"main",
				"sportsbookPlaceBetSlip",
				parlay
					? {
							tid,
							parlay: true,
							stake: risk,
							picks: picks.map((pick) => bet(pick, risk)),
						}
					: {
							tid,
							picks: staked.map((pick) => bet(pick, amount(pick.stake))),
						},
			);
			// (Without a stake it wasn't bet: it stays.)
			set({
				picks: without(slip.picks, parlay ? picks : staked),
				parlayStake: "",
				receipt,
			});
		} catch (error) {
			// (On the slip, not in a pop-up: on a phone that covers its button.)
			set({ problem: errorText(error) });
		} finally {
			set({ placing: false });
			// (A line that moved meanwhile: the slip follows the board to it.)
			await realtimeUpdate(["watchList"]);
		}
	};

	return {
		...now,
		canBet,
		canParlay,
		conflict,
		parlay,
		parlayDecimal,
		parlayOdds: decimalToAmerican(parlayDecimal),
		numClosed: picks.length - open.length,
		pays,
		risk,
		place,
		has: (key: string) => picks.some(({ offer }) => offer.key === key),
		toggle: (offer: Offer) => {
			const rest = picks.filter((pick) => pick.offer.key !== offer.key);
			set({
				problem: undefined,
				receipt: undefined,
				picks:
					rest.length < picks.length
						? rest
						: [...picks, { offer, pages: [page], stake: "" }],
			});
		},
		remove: (key: string) => {
			set({
				problem: undefined,
				picks: picks.filter(({ offer }) => offer.key !== key),
			});
		},
		setStake: (key: string, stake: string) => {
			set({
				picks: picks.map((pick) =>
					pick.offer.key === key ? { ...pick, stake } : pick,
				),
			});
		},
		setParlay: (on: boolean) => {
			set({ parlay: on });
		},
		setParlayStake: (stake: string) => {
			set({ parlayStake: stake });
		},
		setOpen: (on: boolean) => {
			set({ open: on });
		},
		clear: () => {
			set(empty(owner));
		},
	};
};

export type BetSlip = ReturnType<typeof useBetSlip>;
