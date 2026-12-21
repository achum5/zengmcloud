// THE CROWD, NEVER THE SAME TWICE: each of its layers (see bank.ts - a
// murmur up to the building shaking) heard as a run of overlapping stretches
// of its recording, each from a place picked at random, a shade higher or
// lower, from somewhere else round the bowl - one fading out as the next
// comes in, at the same power all the while (a sine's rise under a cosine's
// fall: the two never add up to more or less than one recording). Nothing
// comes round again: a recording played round and round repeats every time
// it gets back to where it was (a ten-second layer heard as two copies half
// a loop apart repeated every five seconds), and a real crowd never does.
// Two such runs a layer, one either side of the building.
//
// Only a layer the crowd is heard through is kept going (see engine.ts
// crowdTo); one wanted again starts at once, fading in quickly.

// A stretch this long (s), picked between these.
const GRAIN_SHORTEST = 2.2;
const GRAIN_LONGEST = 3.8;
// Each fades into the next over this long (s).
const GRAIN_CROSS = 1.1;
// A layer wanted again comes in over this long (s): the crowd's own level
// is eased in over about a tenth of a second (engine.ts CROWD_EASE).
const GRAIN_WAKE = 0.06;
// Up to this much higher or lower (of its pitch) - a crowd's voice is many
// voices: a little either way is still the same crowd.
const GRAIN_PITCH = 0.035;
// Its place in the bowl: a run's own side of the building, between so far
// over and so far.
const PAN_NEAR = 0.2;
const PAN_FAR = 0.85;
// The two runs of a layer, one either side.
const SIDES = [-1, 1] as const;

// (The rise and fall of a stretch, as a curve the sound clock follows.)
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
	side: number;
	// When the next stretch starts on the sound clock (the one playing
	// starts fading out then).
	next: number;
};

export class CrowdGrains {
	private readonly ctx: BaseAudioContext;
	private readonly into: readonly AudioNode[];
	private bufs: (AudioBuffer | undefined)[] = [];
	private readonly runs: Run[][];
	private readonly playing = new Set<AudioBufferSourceNode>();
	private seed: number;

	constructor(ctx: BaseAudioContext, into: readonly AudioNode[], seed = 1) {
		this.ctx = ctx;
		this.into = into;
		this.runs = into.map(() =>
			SIDES.map((side) => ({ side, next: -Infinity })),
		);
		this.seed = seed | 0 || 1;
	}

	// (The same stretches, places and pitches every time for the same game:
	// a film made again sounds the same.)
	private rand(): number {
		let s = this.seed;
		s ^= s << 13;
		s ^= s >>> 17;
		s ^= s << 5;
		this.seed = s;
		return (s >>> 0) / 4294967296;
	}

	setBuffers(bufs: (AudioBuffer | undefined)[]) {
		this.bufs = bufs;
	}

	// How many stretches are playing (for the tests).
	get heard(): number {
		return this.playing.size;
	}

	private grain(j: number, run: Run, at: number, rise: number) {
		const buf = this.bufs[j];
		if (!buf) {
			return;
		}
		const ctx = this.ctx;
		const rate = 1 + (this.rand() * 2 - 1) * GRAIN_PITCH;
		const most = (buf.duration / rate) * 0.9;
		const len = Math.min(
			most,
			GRAIN_SHORTEST + this.rand() * (GRAIN_LONGEST - GRAIN_SHORTEST),
		);
		const cross = Math.min(GRAIN_CROSS, len / 2);
		const from = this.rand() * Math.max(0, buf.duration - len * rate);
		const src = ctx.createBufferSource();
		src.buffer = buf;
		src.playbackRate.value = rate;
		const g = ctx.createGain();
		g.gain.value = 0;
		const r = Math.min(rise, cross);
		g.gain.setValueCurveAtTime(RISE, at, r);
		g.gain.setValueCurveAtTime(FALL, at + len - cross, cross);
		src.connect(g);
		let tail: AudioNode = g;
		if (typeof ctx.createStereoPanner === "function") {
			const p = ctx.createStereoPanner();
			p.pan.value = run.side * (PAN_NEAR + this.rand() * (PAN_FAR - PAN_NEAR));
			g.connect(p);
			tail = p;
		}
		tail.connect(this.into[j]!);
		this.playing.add(src);
		src.onended = () => {
			this.playing.delete(src);
			src.disconnect();
			g.disconnect();
			tail.disconnect();
		};
		src.start(at, from);
		src.stop(at + len);
		run.next = at + len - cross;
	}

	// Each layer that is `wanted` kept going from `now` through `until` on
	// the sound clock (s): a run still going is carried on from where its
	// next stretch is due; one that has stopped starts again now.
	run(wanted: readonly boolean[], now: number, until: number) {
		for (const [j, runs] of this.runs.entries()) {
			if (!wanted[j] || !this.bufs[j]) {
				continue;
			}
			for (const run of runs) {
				if (run.next < now) {
					this.grain(j, run, now, GRAIN_WAKE);
				}
				while (run.next < until) {
					this.grain(j, run, run.next, GRAIN_CROSS);
				}
			}
		}
	}

	stopAll() {
		for (const src of this.playing) {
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
