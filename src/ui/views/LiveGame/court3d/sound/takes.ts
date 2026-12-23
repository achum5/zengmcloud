import type { Reel } from "./bank.ts";
import { type Order, orderOf } from "./order.ts";

// THE TAKES OF A CHEER (a roar, a groan...) OR A VOICE, a different one each
// time, in no set order (see order.ts): so many ready (see bank.ts Reel's `up`), so many of them heard at
// once (`each`: a cheer's two, one from either side; a voice's one) - and
// once they have been, the ones after them got ready in their place.
export class Takes {
	private readonly reel: Reel;
	private readonly each: number;
	private readonly held: number;
	// Those here, by which they are - and the ones just heard, till the next
	// are.
	private readonly ready = new Map<number, AudioBuffer>();
	private last: (AudioBuffer | undefined)[] = [];
	private readonly coming = new Set<number>();
	private readonly order: Order;
	private film: (AudioBuffer | undefined)[] | undefined;

	constructor(reel: Reel, each: number) {
		this.reel = reel;
		this.held = reel.up.length;
		this.each = Math.min(each, this.held);
		this.order = orderOf(reel, this.held);
		// (Its own from here on: see Reel.)
		for (const [k, buf] of reel.up.splice(0).entries()) {
			this.ready.set(this.order.get(k), buf);
		}
	}

	// How many there are at once.
	get sides(): number {
		return this.each;
	}

	// The k-th of those next up.
	get(k: number): AudioBuffer | undefined {
		const j = this.order.get(k);
		return this.film?.[j] ?? this.ready.get(j) ?? this.last[k];
	}

	// Heard: on to the next. (One not here by the next time: the last one
	// again.)
	turn() {
		const { n, load } = this.reel;
		if (n <= this.each) {
			return;
		}
		const heard = Array.from({ length: this.each }, (_, k) => this.get(k));
		this.order.on(this.each);
		if (this.film) {
			return;
		}
		this.last = heard;
		const want = new Set(this.order.next());
		for (const j of this.ready.keys()) {
			if (!want.has(j)) {
				this.ready.delete(j);
			}
		}
		for (const j of want) {
			if (this.ready.has(j) || this.coming.has(j)) {
				continue;
			}
			this.coming.add(j);
			void load(j).then((buf) => {
				this.coming.delete(j);
				// (Gone by meanwhile: not kept.)
				if (buf && this.order.next().includes(j)) {
					this.ready.set(j, buf);
					if (this.ready.size >= this.held) {
						this.last = [];
					}
				}
			});
		}
	}

	// (A film's: all of them here before it starts.)
	async all() {
		this.film = await Promise.all(
			Array.from({ length: this.reel.n }, (_, k) => this.reel.load(k)),
		);
	}
}
