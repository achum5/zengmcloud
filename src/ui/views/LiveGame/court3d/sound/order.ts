import type { Reel } from "./bank.ts";

// NEVER THE SAME ORDER TWICE: which of a sound's recordings comes next. Gone
// through in a row, round and round, the same clap and the same voice after it
// come back every couple of minutes for a whole game - the surest sign of all
// that nobody is there. So each next one is drawn from those not heard for
// longest, and any two games differ. Those `ahead` are known already, so they
// can be got ready.

// So many of them (a share) are never drawn again too soon.
const REST = 0.6;

// (Its files in turn from its first on, only a building's own of them if it
// has some: see bank.ts Reel.)
export const orderOf = (reel: Reel, ahead: number): Order => {
	const own = reel.own ?? Array.from({ length: reel.n }, (_, k) => k);
	const at = Math.max(0, own.indexOf(reel.first));
	return new Order(
		[...own.slice(at), ...own.slice(0, at)],
		ahead,
		(reel.seed ?? 0) + reel.first + 1,
	);
};

export class Order {
	private readonly of: readonly number[];
	private readonly ahead: number;
	private readonly queue: number[] = [];
	private readonly gone: number[] = [];
	private seed: number;

	// Out of `of`, the first few as they are given.
	constructor(of: readonly number[], ahead: number, seed: number) {
		this.of = of;
		this.ahead = Math.min(ahead, of.length);
		this.seed = Math.round(seed) | 0 || 1;
		for (let k = 0; k < this.ahead; k++) {
			this.queue.push(of[k]!);
		}
	}

	private rand(): number {
		let s = this.seed;
		s ^= s << 13;
		s ^= s >>> 17;
		s ^= s << 5;
		this.seed = s;
		return (s >>> 0) / 4294967296;
	}

	// The k-th from now.
	get(k = 0): number {
		return this.queue[k % this.queue.length]!;
	}

	// Those got ready, in order.
	next(): readonly number[] {
		return this.queue;
	}

	// On past so many.
	on(by = 1) {
		for (let k = 0; k < by; k++) {
			this.gone.push(this.queue.shift()!);
			const free = this.of.filter((j) => !this.queue.includes(j));
			// (Always some to draw from.)
			const rest = Math.min(
				free.length - 1,
				Math.round((this.of.length - this.ahead) * REST),
			);
			while (this.gone.length > Math.max(0, rest)) {
				this.gone.shift();
			}
			const from = free.filter((j) => !this.gone.includes(j));
			this.queue.push(
				from[Math.min(from.length - 1, Math.floor(this.rand() * from.length))]!,
			);
		}
	}
}
