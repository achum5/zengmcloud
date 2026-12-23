import type { Reel } from "./bank.ts";

// THE BUILDING'S SOUND SYSTEM, one of its uses (a timeout's music, the
// beat under a possession, the defense's: see music.ts): a few records for
// it, a different one each time it comes on, each from its top - the beat
// drops as they set up - and going round for as long as it is wanted. Only
// one that is on is held: decoded as it is wanted, in a moment (see bank.ts
// Reel), and let go once it is over.

// Each runs on this far (s) into its own start again, so that it goes round
// on the beat with no seam: from here to its loop's length after here.
const ON = 0.1;
// Off this long (s) and it is over: the next time, the next record. (Less,
// and it was only turned down.)
const OVER = 0.7;

export class Records {
	private readonly ctx: BaseAudioContext;
	private readonly into: AudioNode;
	private readonly reel: Reel | undefined;
	private readonly whole: readonly (AudioBuffer | undefined)[];
	private readonly n: number;
	private at: number;
	private src: AudioBufferSourceNode | undefined;
	private wantedAt = -Infinity;
	private coming = false;
	private film: (AudioBuffer | undefined)[] | undefined;

	// Out of `of`: records got ready one by one, or some all held (a sound
	// pack's).
	constructor(
		ctx: BaseAudioContext,
		into: AudioNode,
		of: Reel | readonly AudioBuffer[],
	) {
		this.ctx = ctx;
		this.into = into;
		this.reel = "load" in of ? of : undefined;
		this.whole = "load" in of ? [] : of;
		this.n = "load" in of ? of.n : of.length;
		this.at = "load" in of ? of.first : 0;
	}

	private start(buf: AudioBuffer, when: number) {
		const src = this.ctx.createBufferSource();
		src.buffer = buf;
		src.loop = true;
		const secs = this.reel?.loops?.[this.at];
		if (secs !== undefined) {
			src.loopStart = ON;
			src.loopEnd = ON + secs;
		}
		src.connect(this.into);
		src.start(when);
		this.src = src;
	}

	// Wanted or not at `when` on the sound clock (s): called every frame, in
	// order.
	run(on: boolean, when: number) {
		if (on) {
			this.wantedAt = when;
			if (this.src || this.coming) {
				return;
			}
			const here = this.film?.[this.at] ?? this.whole[this.at];
			if (here) {
				this.start(here, when);
			} else if (this.reel) {
				this.coming = true;
				void this.reel.load(this.at).then((buf) => {
					this.coming = false;
					const now = this.ctx.currentTime;
					if (!buf) {
						// (It didn't come: another, next time.)
						this.at = (this.at + 1) % this.n;
					} else if (!this.src && now - this.wantedAt < OVER) {
						this.start(buf, now);
					}
				});
			}
		} else if (this.src && when - this.wantedAt > OVER) {
			const src = this.src;
			this.src = undefined;
			src.onended = () => src.disconnect();
			src.stop(when);
			this.at = (this.at + 1) % this.n;
		}
	}

	// (A film's: all of them here before it starts.)
	async all() {
		const { reel } = this;
		if (reel) {
			this.film = await Promise.all(
				Array.from({ length: reel.n }, (_, k) => reel.load(k)),
			);
		}
	}

	stop() {
		// (And none started after this.)
		this.wantedAt = -Infinity;
		if (this.src) {
			try {
				this.src.stop();
			} catch {
				// (Never started.)
			}
			this.src.disconnect();
			this.src = undefined;
		}
	}
}
