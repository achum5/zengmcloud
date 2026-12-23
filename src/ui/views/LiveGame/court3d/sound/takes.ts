import type { Reel } from "./bank.ts";

// THE TAKES OF A CHEER (a roar, a groan...), a different one each time: so
// many ready at once - as many as are heard at once (see bank.ts Reel's
// `up`) - and once they have been, the ones after them got ready in their
// place.
export class Takes {
	private readonly reel: Reel;
	private readonly ready: AudioBuffer[];
	private at: number;
	private film: (AudioBuffer | undefined)[] | undefined;

	constructor(reel: Reel) {
		this.reel = reel;
		this.ready = [...reel.up];
		this.at = reel.first;
	}

	// How many there are at once.
	get sides(): number {
		return this.ready.length;
	}

	// The k-th of those ready.
	get(k: number): AudioBuffer | undefined {
		return this.film?.[(this.at + k) % this.reel.n] ?? this.ready[k];
	}

	// Heard: on to the next. (One not here by the next time: the last one
	// again.)
	turn() {
		const { n, load } = this.reel;
		const sides = this.ready.length;
		if (n <= sides) {
			return;
		}
		this.at = (this.at + sides) % n;
		if (this.film) {
			return;
		}
		const at = this.at;
		for (let k = 0; k < sides; k++) {
			void load((at + k) % n).then((buf) => {
				if (buf && at === this.at) {
					this.ready[k] = buf;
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
