import { useEffect, useMemo, useSyncExternalStore } from "react";
import {
	groupDecimalOdds,
	parlayDecimalOdds,
	parlayGroups,
	parlayName,
	type ParlayLinks,
	type PricedLeg,
} from "../../../common/sameGameParlay.ts";
import {
	americanToDecimal,
	decimalToAmerican,
	marketGid,
	parlayConflict,
} from "../../../common/sportsbook.ts";
import type { SportsbookMarket } from "../../../common/types.ts";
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
	// How its picks from one game go together (the worker works it out), and
	// which picks that's of. No `links`: they can't be priced together.
	linked?: { of: string; links: ParlayLinks | undefined };
	// Goes up when the book turned it down: it's priced anew.
	refused: number;
	// Pulled up, on a phone.
	open: boolean;
};

const empty = (owner: string): Slip => ({
	owner,
	picks: [],
	parlay: false,
	parlayStake: "",
	placing: false,
	refused: 0,
	open: false,
});

let slip = empty("");
const subs = new Set<() => void>();
const replace = (next: Slip) => {
	slip = next;
	for (const f of subs) {
		f();
	}
};
const set = (change: Partial<Slip>) => {
	replace({ ...slip, ...change });
};
const subscribe = (f: () => void) => {
	subs.add(f);
	return () => {
		subs.delete(f);
	};
};

const legOf = ({ offer }: SlipPick): PricedLeg => ({
	americanOdds: offer.odds,
	gid: marketGid(offer.market),
});

// One at a time, and then the latest there is to ask: live, the prices move
// faster than they're worked out.
type Ask = { of: string; markets: SportsbookMarket[] };
let asking = false;
let next: Ask | undefined;
const askLinks = async (ask: Ask) => {
	next = ask;
	if (asking) {
		return;
	}
	asking = true;
	while (next) {
		const { of, markets }: Ask = next;
		next = undefined;
		let links: ParlayLinks | undefined;
		try {
			links = await toWorker("main", "sportsbookParlayLinks", markets);
		} catch (error) {
			console.error("Could not price the parlay", error);
		}
		set({ linked: { of, links } });
	}
	asking = false;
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
			replace(empty(owner));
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
				{ ...conflictOpts, names: picks.map(({ offer }) => offer.title) },
			)
		: undefined;

	// Picks from one game are priced together.
	const groups = parlayGroups(picks.map(legOf));
	const linkedGames = canParlay && groups.some((group) => group.length > 1);
	const of = picks.map(({ offer }) => offer.key).join();
	const ask =
		linkedGames && !conflict && open.length === picks.length
			? `${now.refused} ${picks.map(({ offer }) => `${offer.key} ${offer.title} ${offer.odds}`).join()}`
			: undefined;
	useEffect(() => {
		if (ask !== undefined) {
			void askLinks({
				of: slip.picks.map(({ offer }) => offer.key).join(),
				markets: slip.picks.map(({ offer }) => offer.market),
			});
		}
	}, [ask]);
	const linked = now.linked?.of === of ? now.linked : undefined;
	const links = linkedGames ? linked?.links : undefined;
	const priced = canParlay && (!linkedGames || links !== undefined);
	const { groupDecimals, parlayDecimal } = useMemo(() => {
		const legs = picks.map(legOf);
		return priced
			? {
					groupDecimals: parlayGroups(legs).map((group) =>
						groupDecimalOdds(legs, group, links),
					),
					parlayDecimal: parlayDecimalOdds(legs, links),
				}
			: { groupDecimals: undefined, parlayDecimal: undefined };
	}, [links, picks, priced]);

	const staked = open.filter((pick) => amount(pick.stake) > 0);
	const risk = parlay
		? amount(parlayStake)
		: staked.reduce((sum, pick) => sum + amount(pick.stake), 0);
	const pays = parlay
		? risk * (parlayDecimal ?? 1)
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
						title: parlayName(picks.map(legOf)),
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
							links,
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
			set({ problem: errorText(error), refused: slip.refused + 1 });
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
		// (No price: still being worked out, or it can't be.)
		noPrice: linked !== undefined && links === undefined && linkedGames,
		parlayDecimal,
		parlayOdds:
			parlayDecimal === undefined
				? undefined
				: decimalToAmerican(parlayDecimal),
		// The picks of each game, and what they pay together.
		groups: groups.map((group, i) => ({
			picks: group.map((j) => picks[j]!),
			odds: groupDecimals && decimalToAmerican(groupDecimals[i]!),
		})),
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
			replace(empty(owner));
		},
	};
};

export type BetSlip = ReturnType<typeof useBetSlip>;
