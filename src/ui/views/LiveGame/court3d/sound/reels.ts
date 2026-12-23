import type { Reel } from "./bank.ts";
import { type Order, orderOf } from "./order.ts";

// THE CROWD, PLAYED STRAIGHT THROUGH: each of its layers (see bank.ts - a
// murmur up to the building shaking) is minutes of a real arena's crowd, cut
// in pieces a few seconds long and heard one after another in order, each
// fading into the next. One recording at a time, never a few laid over each
// other: what makes a crowd sound like people is what stands out of it - a
// clap close by, one voice, a whistle down the row - and laying copies over
// each other fills in every gap between them till it is only a hiss
// (measured: a broadcast's crowd swings half again as much from moment to
// moment as ours did, up where voices and claps are).
//
// Only the pieces about to be heard are held: the one playing, and the next
// of each layer (the one after that got ready once the one before is over) - so minutes of it take no more of a phone's memory than a
// few seconds. The rest wait as they came, a few tens of KB a piece (see
// bank.ts Reel).

// Each piece fades into the next over this long (s).
export const JOIN = 0.6;
// A layer wanted again comes in over this long (s): the crowd's own level
// is eased in over about a tenth of a second (engine.ts CROWD_EASE).
const WAKE = 0.06;
// A recording of a pack's own (one long loop, not cut in pieces): stretches
// of it this long (s), each from somewhere else in it.
const STRETCH_SHORTEST = 5;
const STRETCH_LONGEST = 9;
// (An mp3 may end in a few hundredths of nothing.)
const TAIL = 0.04;
// A pack's are in one channel: two runs of it, one either side.
const PAN = 0.65;
// ALL ROUND YOU: a layer of the site's is one ear's worth a file, a different
// one in each - as a broadcast's crowd is, its microphones a building apart
// (the crowd's own channels of eight broadcasts, 12-23: alike by nothing at
// all). One recording for both, and eighteen thousand people are a point
// between the speakers: a small room with a few in it.
const EARS = 1;

// THE SAME PIECE IS NEVER THE SAME TWICE: from a little way into it, a little
// faster or slower, and as like as not with its left for its right.
const FROM_MOST = 1.2;
const RATE = 0.05;
export type Stretch = {
	buf: AudioBuffer;
	from: number;
	// (Of the recording.)
	secs: number;
	rate?: number;
	turned?: boolean;
};

// ONE LAYER OF THE CROWD: what is heard next of it.
export type CrowdLayer = {
	// Both ears' own (or one channel, to be put either side).
	wide: boolean;
	next: (rand: () => number) => Stretch | undefined;
	// One of them has been heard out.
	over?: () => void;
	// (A film's: all of it here first.)
	all?: () => Promise<void>;
};

// A layer in pieces, one after another in no set order, from its `first` on:
// `up`, that one, is here already; `load` decodes the others. One not here
// in time: more of the last one, from somewhere else in it.
export class ReelLayer implements CrowdLayer {
	readonly wide = true;
	private readonly reel: Reel;
	private readonly order: Order;
	private up: AudioBuffer | undefined;
	private last: AudioBuffer | undefined;
	private coming = false;
	// How many of its pieces are on the sound clock.
	private on = 0;
	private whole: (AudioBuffer | undefined)[] | undefined;

	constructor(reel: Reel) {
		this.reel = reel;
		this.order = orderOf(reel, 1);
		// (Its own from here on: see bank.ts Reel.)
		this.up = reel.up.splice(0)[0];
	}

	private fetch() {
		if (this.up || this.coming || this.whole) {
			return;
		}
		this.coming = true;
		const k = this.order.get();
		void this.reel.load(k).then((buf) => {
			this.coming = false;
			if (buf) {
				this.up = buf;
				this.last = undefined;
			} else {
				// (It didn't come: another, next time.)
				this.order.on();
			}
		});
	}

	next(rand: () => number): Stretch | undefined {
		const fresh = this.whole ? this.whole[this.order.get()] : this.up;
		if (fresh) {
			this.last = fresh;
			this.up = undefined;
			this.order.on();
			if (this.on === 0) {
				this.fetch();
			}
			this.on++;
			const from = rand() * Math.min(FROM_MOST, fresh.duration / 4);
			return {
				buf: fresh,
				from,
				secs: fresh.duration - from - TAIL,
				rate: 1 + (rand() * 2 - 1) * RATE,
				turned: rand() < 0.5,
			};
		}
		this.fetch();
		const buf = this.last;
		if (!buf) {
			return undefined;
		}
		this.on++;
		const secs = buf.duration * 0.6;
		return { buf, from: rand() * (buf.duration - secs - TAIL), secs };
	}

	// (The one before the last of them over: the next got ready - never three
	// of them held.)
	over() {
		this.on--;
		if (this.on <= 1) {
			this.fetch();
		}
	}

	async all() {
		this.whole = await Promise.all(
			Array.from({ length: this.reel.n }, (_, k) => this.reel.load(k)),
		);
	}
}

// One that is one ear's worth a file (see bank.ts Reel's `ears`): its files
// shared out between the two, so that no one of them is ever heard in both.
export const earsOf = (reel: Reel): [ReelLayer, ReelLayer] => {
	const up = reel.up.splice(0);
	const ear = (e: number) => {
		const first = (reel.first + e) % reel.n;
		return new ReelLayer({
			...reel,
			first,
			own: Array.from({ length: reel.n }, (_, k) => k).filter(
				(k) => k % 2 === first % 2,
			),
			seed: (reel.seed ?? 0) + e * 0x51ed27,
			up: up[e] ? [up[e]] : [],
		});
	};
	return [ear(0), ear(1)];
};

// A layer that is a recording or two held whole (a sound pack's).
export class WholeLayer implements CrowdLayer {
	readonly wide: boolean;
	private readonly bufs: readonly AudioBuffer[];

	constructor(bufs: readonly AudioBuffer[]) {
		this.bufs = bufs;
		this.wide = bufs.every((b) => b.numberOfChannels > 1);
	}

	next(rand: () => number): Stretch | undefined {
		const buf =
			this.bufs[
				Math.min(this.bufs.length - 1, Math.floor(rand() * this.bufs.length))
			];
		if (!buf) {
			return undefined;
		}
		const secs = Math.min(
			buf.duration * 0.9,
			STRETCH_SHORTEST + rand() * (STRETCH_LONGEST - STRETCH_SHORTEST),
		);
		return { buf, from: rand() * Math.max(0, buf.duration - secs), secs };
	}
}

// (The rise and fall of a piece, as a curve the sound clock follows: as loud
// all the while the two cross.)
const CURVE_POINTS = 33;
const curve = (up: boolean): Float32Array => {
	const c = new Float32Array(CURVE_POINTS);
	for (let i = 0; i < CURVE_POINTS; i++) {
		const u = (i / (CURVE_POINTS - 1)) * (Math.PI / 2);
		c[i] = up ? Math.sin(u) : Math.cos(u);
	}
	return c;
};
const RISE = curve(true);
const FALL = curve(false);

type Run = {
	layer: CrowdLayer;
	pan: number;
	// When the next piece starts on the sound clock (the one playing starts
	// fading out then).
	next: number;
};

export class CrowdReels {
	private readonly ctx: BaseAudioContext;
	private readonly into: readonly AudioNode[];
	private runs: Run[][] = [];
	private readonly playing = new Set<AudioBufferSourceNode>();
	private seed: number;

	constructor(ctx: BaseAudioContext, into: readonly AudioNode[], seed = 1) {
		this.ctx = ctx;
		this.into = into;
		this.seed = seed | 0 || 1;
	}

	// (The same stretches every time for the same game: a film made again
	// sounds the same.)
	private readonly rand = (): number => {
		let s = this.seed;
		s ^= s << 13;
		s ^= s >>> 17;
		s ^= s << 5;
		this.seed = s;
		return (s >>> 0) / 4294967296;
	};

	// (Two of them: one for each ear.)
	setLayers(
		layers: (CrowdLayer | readonly [CrowdLayer, CrowdLayer] | undefined)[],
	) {
		const next = -Infinity;
		this.runs = layers.map((l) =>
			!l
				? []
				: "next" in l
					? l.wide
						? [{ layer: l, pan: 0, next }]
						: [
								{ layer: l, pan: -PAN, next },
								{ layer: l, pan: PAN, next },
							]
					: [
							{ layer: l[0], pan: -EARS, next },
							{ layer: l[1], pan: EARS, next },
						],
		);
	}

	// (A film's: everything here before it starts.)
	async all() {
		await Promise.all(this.runs.flat().map(({ layer }) => layer.all?.()));
	}

	// How many pieces are playing (for the tests).
	get heard(): number {
		return this.playing.size;
	}

	private piece(j: number, run: Run, at: number, rise: number): boolean {
		const { layer } = run;
		const s = layer.next(this.rand);
		if (!s) {
			return false;
		}
		const ctx = this.ctx;
		const secs = s.secs / (s.rate ?? 1);
		const cross = Math.min(JOIN, secs / 2);
		const src = ctx.createBufferSource();
		src.buffer = s.buf;
		src.playbackRate.value = s.rate ?? 1;
		const g = ctx.createGain();
		g.gain.value = 0;
		g.gain.setValueCurveAtTime(RISE, at, Math.min(rise, cross));
		g.gain.setValueCurveAtTime(FALL, at + secs - cross, cross);
		src.connect(g);
		let tail: AudioNode = g;
		if (run.pan !== 0 && typeof ctx.createStereoPanner === "function") {
			const p = ctx.createStereoPanner();
			p.pan.value = run.pan;
			g.connect(p);
			tail = p;
		}
		let split: AudioNode | undefined;
		if (
			s.turned &&
			s.buf.numberOfChannels === 2 &&
			typeof ctx.createChannelSplitter === "function"
		) {
			split = ctx.createChannelSplitter(2);
			const both = ctx.createChannelMerger(2);
			tail.connect(split);
			split.connect(both, 0, 1);
			split.connect(both, 1, 0);
			tail = both;
		}
		tail.connect(this.into[j]!);
		this.playing.add(src);
		src.onended = () => {
			this.playing.delete(src);
			layer.over?.();
			src.disconnect();
			g.disconnect();
			split?.disconnect();
			tail.disconnect();
		};
		src.start(at, s.from);
		src.stop(at + secs);
		run.next = at + secs - cross;
		return true;
	}

	// Each layer that is `wanted` kept going from `now` through `until` on
	// the sound clock (s): one still going is carried on from where its next
	// piece is due; one that has stopped starts again now.
	run(wanted: readonly boolean[], now: number, until: number) {
		for (const [j, runs] of this.runs.entries()) {
			if (!wanted[j]) {
				continue;
			}
			for (const run of runs) {
				if (run.next < now && !this.piece(j, run, now, WAKE)) {
					continue;
				}
				while (run.next < until) {
					if (!this.piece(j, run, run.next, JOIN)) {
						break;
					}
				}
			}
		}
	}

	stopAll() {
		for (const src of this.playing) {
			src.onended = null;
			try {
				src.stop();
			} catch {
				// (Never started.)
			}
			src.disconnect();
		}
		this.playing.clear();
		for (const runs of this.runs) {
			for (const run of runs) {
				run.next = -Infinity;
			}
		}
	}
}
