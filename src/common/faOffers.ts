// FREE AGENCY IN A LEAGUE WITH A SERVER OF ITS OWN: what a GM can offer a free
// agent on their board, and the odds it gives them when others want him too
// (worker/core/sync/faBoard.ts).
//
// A team's points are his mood toward it, and one for every 5% it pays above
// his normal price: BBGM's own rate between the two, so whoever pays the more
// he asks of a team he dislikes is level with one he feels nothing about. Each
// point is worth half as much again. Past a few of them another counts half,
// so nobody is ever certain of him.

import { helpers } from "./helpers.ts";
import { roundContract } from "./roundContract.ts";

// Above his normal price, in percent.
export const OFFER_STEP = 5;
export const MOST_OFFER = 50;

const ODDS_BASE = 1.5;
const FULL_POINTS = 2;

export type FaPrice = {
	// What he asks for before his mood is in it, and what he asks of this team.
	normal: number;
	ask: number;
	minContract: number;
	maxContract: number;
};

export const isOffer = (over: unknown): over is number =>
	Number.isInteger(over) &&
	(over as number) > 0 &&
	(over as number) <= MOST_OFFER &&
	(over as number) % OFFER_STEP === 0;

// What an offer comes to: never less than he asks for.
export const offerAmount = (
	{ normal, ask, minContract, maxContract }: FaPrice,
	over = 0,
) =>
	Math.max(
		ask,
		helpers.bound(
			roundContract(normal * (1 + over / 100), minContract),
			minContract,
			maxContract,
		),
	);

// The ones above what he asks for.
export const offersFor = (price: FaPrice) => {
	const offers: { over: number; amount: number }[] = [];
	let last = price.ask;
	for (let over = OFFER_STEP; over <= MOST_OFFER; over += OFFER_STEP) {
		const amount = offerAmount(price, over);
		if (amount > last) {
			offers.push({ over, amount });
			last = amount;
		}
	}
	return offers;
};

export const faPoints = (mood: number, normal: number, amount: number) =>
	mood + Math.max(0, (amount / normal - 1) * (100 / OFFER_STEP));

export const faWeight = (points: number) =>
	ODDS_BASE **
	(points > FULL_POINTS ? FULL_POINTS + (points - FULL_POINTS) / 2 : points);
