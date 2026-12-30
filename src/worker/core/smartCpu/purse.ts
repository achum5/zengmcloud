// WHAT A TEAM HAS TO PAY WITH. A buyer's gain from a player is in its own
// titles, but what a seller gets is the buyer's players and picks, worth to
// the seller what they do for it: a favorite's bench does nothing for a team
// out of the race, a prospect the favorite would never play does. So a bid is
// what the pieces a team could give up for him are worth to his team - those
// that are worth the most to the seller for what they cost the buyer first,
// and a part of the last - not what the buyer would gain.

export type Piece = {
	// What giving it up costs the buyer.
	cost: number;
	// What it is worth to the seller.
	worth: number;
};

export class Purse {
	private pieces: Piece[];
	// What is there for nothing: pieces the buyer is no worse off without.
	private free = 0;

	constructor(pieces: readonly Piece[]) {
		this.pieces = [];
		for (const x of pieces) {
			if (!(x.worth > 0)) {
				continue;
			}
			if (x.cost > 0) {
				this.pieces.push(x);
			} else {
				this.free += x.worth;
			}
		}
		this.pieces.sort((a, b) => a.cost / a.worth - b.cost / b.worth);
	}

	// The most the seller could get for this much of the buyer's.
	pays(budget: number) {
		if (budget < 0) {
			return Number.NEGATIVE_INFINITY;
		}
		let left = budget;
		let worth = this.free;
		for (const x of this.pieces) {
			if (x.cost >= left) {
				return worth + (x.worth * left) / x.cost;
			}
			left -= x.cost;
			worth += x.worth;
		}
		return worth;
	}

	// The least it costs the buyer to pay the seller this much; more than it
	// has, Infinity.
	costs(worth: number) {
		let left = worth - this.free;
		let cost = 0;
		for (const x of this.pieces) {
			if (left <= 0) {
				return cost;
			}
			if (x.worth >= left) {
				return cost + (x.cost * left) / x.worth;
			}
			left -= x.worth;
			cost += x.cost;
		}
		return left <= 0 ? cost : Number.POSITIVE_INFINITY;
	}
}
