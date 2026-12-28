import type { SportsbookBet } from "./types.ts";

// Virtual $ granted to every team each preseason (rolls over year to year), and
// what a wallet starts with.
export const SPORTSBOOK_PRESEASON_GRANT = 1_000_000;

// ONE WALLET, CHANGED ON TWO DEVICES AT ONCE (worker/core/sync/mergeRows.ts): a
// GM bets while a game his other bet is on is simmed and paid out somewhere
// else. Its fields are only right together. The balance of one of the two with
// the bets of the other was a bet won and never paid, or a bet placed that
// wasn't there.
//
// So what this device did, bet by bet, is done to the room's wallet: each bet
// placed, and each one settled that is still open there.

type Wallet = {
	balance: number;
	bets?: SportsbookBet[];
	history?: SportsbookBet[];
};

export const SPORTSBOOK_HISTORY_LIMIT = 60;

// (Two placed at the same moment can have the same number.)
const idOf = (bet: SportsbookBet) => `${bet.betID}/${bet.placedAt}`;

// What settling a bet pays into the wallet.
export const paid = ({ result, stake, decimalOdds }: SportsbookBet) =>
	result === "won"
		? stake * decimalOdds
		: result === "push" || result === "void"
			? stake
			: 0;

export const mergeWallets = (
	base: Wallet | undefined,
	mine: Wallet,
	room: Wallet,
): Wallet => {
	const had = new Set(
		[...(base?.bets ?? []), ...(base?.history ?? [])].map(idOf),
	);
	let bets = [...(room.bets ?? [])];
	const history = [...(room.history ?? [])];
	const settledThere = new Set(history.map(idOf));
	let { balance } = room;
	// What of this device's own balance is a bet's. The rest (a new season's
	// money) goes on top.
	let ofBets = 0;

	const settledHere = (mine.history ?? []).filter(
		(bet) =>
			!had.has(idOf(bet)) ||
			(base?.bets ?? []).some((open) => idOf(open) === idOf(bet)),
	);
	const placedHere = [...(mine.bets ?? []), ...settledHere].filter(
		(bet) => !had.has(idOf(bet)),
	);
	for (const bet of placedHere) {
		ofBets -= bet.stake;
		if (
			settledThere.has(idOf(bet)) ||
			bets.some((b) => idOf(b) === idOf(bet))
		) {
			continue;
		}
		balance -= bet.stake;
		const { result, settledAt, ...placed } = bet;
		bets.push(placed);
	}
	// (Newest first, as they were.)
	for (const bet of settledHere.toReversed()) {
		ofBets += paid(bet);
		if (!bets.some((open) => idOf(open) === idOf(bet))) {
			continue;
		}
		balance += paid(bet);
		bets = bets.filter((open) => idOf(open) !== idOf(bet));
		history.unshift(bet);
	}

	const rest =
		mine.balance - (base?.balance ?? SPORTSBOOK_PRESEASON_GRANT) - ofBets;
	if (Math.abs(rest) > 0.01) {
		balance += rest;
	}

	// Its own number for each.
	let last = Math.max(0, ...[...bets, ...history].map(({ betID }) => betID));
	const numbers = new Set<number>();
	bets = bets.map((bet) => {
		const betID = numbers.has(bet.betID) ? ++last : bet.betID;
		numbers.add(betID);
		return betID === bet.betID ? bet : { ...bet, betID };
	});

	return {
		...mine,
		balance,
		bets,
		history: history.slice(0, SPORTSBOOK_HISTORY_LIMIT),
	};
};
