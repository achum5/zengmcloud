import { TRADING_CARDS_SHOWN } from "./tradingCardsShown.ts";

// One of the list in cloudChanges.ts.
export type CloudChange = {
	n: number;
	date: string;
	text: string;
	quiet?: boolean;
	// About trading cards: not shown while they are hidden (TRADING_CARDS_SHOWN).
	cards?: boolean;
};

// The changes somebody who has seen up to `last` has not (all of them if
// he has never seen any), newest first.
export const unseenChanges = (
	all: readonly CloudChange[],
	last: number | undefined,
): CloudChange[] =>
	all.filter(
		(c) =>
			!c.quiet &&
			(!c.cards || TRADING_CARDS_SHOWN) &&
			(last === undefined || c.n > last),
	);
