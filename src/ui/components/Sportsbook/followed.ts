import type { Offer, Offers } from "./offers.ts";

// A pick on the slip (betSlip.ts), and how it follows the board.

export type SlipPick = {
	offer: Offer;
	was?: Offer;
	closed?: boolean;
	// The pages that have offered it: only they can tell it's gone.
	pages: string[];
	stake: string;
};

const sameOffer = (a: Offer, b: Offer) =>
	a.odds === b.odds && a.title === b.title;

// The picks as this page has them now. (The same list, if nothing has moved.)
export const followed = (
	picks: SlipPick[],
	offers: Offers,
	page: string,
): SlipPick[] => {
	let moved = false;
	const next = picks.map((pick) => {
		const now = offers.get(pick.offer.key);
		const seen = pick.pages.includes(page);
		if (!now) {
			if (!seen || pick.closed) {
				return pick;
			}
			moved = true;
			return { ...pick, closed: true };
		}
		if (seen && !pick.closed && sameOffer(now, pick.offer)) {
			return pick;
		}
		moved = true;
		const was = pick.was ?? pick.offer;
		return {
			...pick,
			closed: undefined,
			offer: now,
			was: sameOffer(now, was) ? undefined : was,
			pages: seen ? pick.pages : [...pick.pages, page],
		};
	});
	return moved ? next : picks;
};
