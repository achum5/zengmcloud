// THE CROWD AS THE BUILDING'S OWN MICROPHONES HAVE IT: a game's crowd is
// heard through microphones hung over the bowl, close to the fans - the
// voices in the middle of it, the clapping and the shouting bright on top.
// The crowd's recordings are each as their own microphone had them (the
// site's own are cut to a broadcast's already; a sound pack's can be
// anything). So the
// crowd is brought to that one sound by its recordings' own measured
// spectrum: how much of their sound is down low and up high against the
// middle, and by how much the crowd's tone has to lift (or cut) either end
// to get there - whatever the recordings are.
//
// And the air on top: every recording of the crowd is held at 24 kHz (see
// bank.ts rateOf), so there is nothing in it above 12 kHz - the sizzle of
// the clapping, the hiss of a roar. That is noise, and as loud as the
// crowd's own top end just under it: made again from the crowd's top end
// as it goes (its level, put on noise above it), not held.

// The bands measured (Hz): the building's own rumble, the low under the
// middle, the middle, the high end, and the very top.
export const DEEP_BAND: [number, number] = [45, 115];
export const LOW_BAND: [number, number] = [90, 280];
export const MID_BAND: [number, number] = [450, 2200];
export const HIGH_BAND: [number, number] = [2800, 5600];
export const TOP_BAND: [number, number] = [5600, 10_500];
// How the building's microphones have the crowd: so many dB under the
// middle down low, and up top (a broadcast's crowd: its own channels, the
// announcers in none of them).
export const LOW_WANT = -10.5;
// THE BUILDING ITSELF: eighteen thousand people, its air, its sound system
// through the floor - a low rumble under all of it, on every broadcast (13
// of them, 11 cities, 12-23: most as loud down here as the crowd's own
// middle, the leanest some 14 dB under it). Recordings of a crowd made on
// something small have next to none. (Kept to the lean side of them.)
export const DEEP_WANT = -14;
export const HIGH_WANT = -7.1;
export const TOP_WANT = -11.1;
// Never more lift or cut than these (dB): the low end less (lifted far, a
// phone's little speaker only rattles).
const LOW_LIFT_MOST = 8;
const DEEP_LIFT_MOST = 13;
const HIGH_LIFT_MOST = 9;
const TOP_LIFT_MOST = 10;
const CUT_MOST = 6;
// Where the low end's and the top's lift turn in (Hz).
export const LOW_TURN = 220;
// (The rumble's in a hump round here, less of it again right at the bottom.)
export const DEEP_AT = 78;
const DEEP_WIDTH = 0.9;
export const HIGH_TURN = 3000;
export const TOP_TURN = 5000;

// (Measured off this many stretches of a recording, of this many samples.)
const FRAMES = 12;
const N = 2048;

// A plain FFT, in place (N a power of two): magnitudes are all that's read.
const fft = (re: Float64Array, im: Float64Array) => {
	const n = re.length;
	for (let i = 1, j = 0; i < n; i++) {
		let bit = n >> 1;
		for (; j & bit; bit >>= 1) {
			j ^= bit;
		}
		j ^= bit;
		if (i < j) {
			[re[i], re[j]] = [re[j]!, re[i]!];
			[im[i], im[j]] = [im[j]!, im[i]!];
		}
	}
	for (let len = 2; len <= n; len <<= 1) {
		const a = (-2 * Math.PI) / len;
		const wr = Math.cos(a);
		const wi = Math.sin(a);
		for (let i = 0; i < n; i += len) {
			let cr = 1;
			let ci = 0;
			for (let k = 0; k < len / 2; k++) {
				const p = i + k;
				const q = p + len / 2;
				const tr = re[q]! * cr - im[q]! * ci;
				const ti = re[q]! * ci + im[q]! * cr;
				re[q] = re[p]! - tr;
				im[q] = im[p]! - ti;
				re[p] = re[p]! + tr;
				im[p] = im[p]! + ti;
				const nr = cr * wr - ci * wi;
				ci = cr * wi + ci * wr;
				cr = nr;
			}
		}
	}
};

export type Bands = {
	deep: number;
	low: number;
	mid: number;
	high: number;
	top: number;
};
export type Tone = Omit<Bands, "mid"> & { gain: number };

// How much of a recording's sound (power) is in each band, read off a few
// stretches of it.
export const bandsOf = (x: Float32Array, rate: number): Bands => {
	const out = { deep: 0, low: 0, mid: 0, high: 0, top: 0 };
	if (x.length < N) {
		return out;
	}
	const re = new Float64Array(N);
	const im = new Float64Array(N);
	const hz = rate / N;
	for (let f = 0; f < FRAMES; f++) {
		const at = Math.floor(((x.length - N) * (f + 0.5)) / FRAMES);
		for (let i = 0; i < N; i++) {
			const w = 0.5 - 0.5 * Math.cos((2 * Math.PI * i) / (N - 1));
			re[i] = x[at + i]! * w;
			im[i] = 0;
		}
		fft(re, im);
		for (let k = 1; k < N / 2; k++) {
			const f0 = k * hz;
			const p = re[k]! * re[k]! + im[k]! * im[k]!;
			if (f0 >= DEEP_BAND[0] && f0 < DEEP_BAND[1]) {
				out.deep += p;
			}
			if (f0 >= LOW_BAND[0] && f0 < LOW_BAND[1]) {
				out.low += p;
			} else if (f0 >= MID_BAND[0] && f0 < MID_BAND[1]) {
				out.mid += p;
			} else if (f0 >= HIGH_BAND[0] && f0 < HIGH_BAND[1]) {
				out.high += p;
			} else if (f0 >= TOP_BAND[0] && f0 < TOP_BAND[1]) {
				out.top += p;
			}
		}
	}
	return out;
};

const kept = new WeakMap<AudioBuffer, Bands>();
const bandsKept = (buf: AudioBuffer): Bands => {
	let b = kept.get(buf);
	if (!b) {
		b = bandsOf(buf.getChannelData(0), buf.sampleRate);
		kept.set(buf, b);
	}
	return b;
};

// THE CROWD'S TONE (dB of lift - or cut - down low and up top) for these
// recordings of it, all of them together.
export const crowdToneOf = (
	bufs: readonly (AudioBuffer | undefined)[],
): Tone => {
	// (Each recording's own ends against its own middle, in dB - each as
	// much as the next, however loud or odd one of them is.)
	let deep = 0;
	let low = 0;
	let high = 0;
	let top = 0;
	let n = 0;
	const db = (a: number, m: number) => 10 * Math.log10(Math.max(1e-12, a) / m);
	for (const b of bufs) {
		if (!b) {
			continue;
		}
		const x = bandsKept(b);
		if (!(x.mid > 0)) {
			continue;
		}
		deep += db(x.deep, x.mid);
		low += db(x.low, x.mid);
		high += db(x.high, x.mid);
		top += db(x.top, x.mid);
		n++;
	}
	if (n === 0) {
		return { deep: 0, low: 0, high: 0, top: 0, gain: 1 };
	}
	const fit = (have: number, want: number, most: number) =>
		Math.min(most, Math.max(-CUT_MOST, want - have));
	const lo = fit(low / n, LOW_WANT, LOW_LIFT_MOST);
	// (Over what the low end's lift does for it, as the top's is.)
	const dp = fit(deep / n + lo, DEEP_WANT, DEEP_LIFT_MOST);
	const hi = fit(high / n, HIGH_WANT, HIGH_LIFT_MOST);
	// (Over what the high end's lift does for it already.)
	const tp = fit(top / n + hi, TOP_WANT, TOP_LIFT_MOST);
	// (As loud all told as before: the crowd's level is set by its
	// recordings' own loudness - see engine.ts bedMix. The rumble isn't
	// counted: an ear hardly does.)
	const P = (d: number) => 10 ** (d / 10);
	const gain = Math.sqrt(
		(1 + P(low / n) + P(high / n) + P(top / n)) /
			(1 + P(low / n + lo) + P(high / n + hi) + P(top / n + hi + tp)),
	);
	return { deep: dp, low: lo, high: hi, top: tp, gain };
};

// THE AIR: the crowd's top end just under where its recordings stop (Hz),
// its level put on noise from a little above there - as loud, band for band
// (`AIR_LEVEL`), as the crowd's own top end falls away.
const AIR_FROM: [number, number] = [6000, 11000];
const AIR_TURN = 11000;
const AIR_FALL = 15000;
// (The top end's level, followed this quickly: Hz.)
const AIR_FOLLOW = 25;
export const AIR_LEVEL = 0.12;
// (Noise for it: this long, gone round and round.)
const NOISE_SECS = 1;

// THE LOUDER THEY ARE, THE LESS OF IT IS DOWN LOW: a building sat talking is
// half rumble; up and shouting, every voice in it is higher and harder. (On the
// broadcasts a home basket brings the middle and the top of the crowd up by
// some 4 dB and what is under 250 Hz not at all; the biggest of them the very
// top most of all.) So much off the low end, and on to the top, with all of it
// up (dB) - from the murmur of play on.
export const LEAN_LOW = -5;
export const LEAN_HIGH = 1.5;
export const LEAN_FROM = 0.3;
// (In steps too small to hear, each put straight there: a filter on its way
// somewhere is worked out anew for every sample, and the crowd's level never
// stands still.)
const LEAN_STEPS = 24;
export const leanOf = (level: number): number =>
	Math.round(
		LEAN_STEPS *
			Math.min(1, Math.max(0, (level - LEAN_FROM) / (1 - LEAN_FROM))),
	) / LEAN_STEPS;

export type CrowdTone = { into: AudioNode; out: AudioNode; nodes: AudioNode[] };

// The crowd's tone, between `into` (what the crowd is heard through) and
// `out`; `set` it once its recordings are in.
export const crowdTone = (
	ctx: BaseAudioContext,
): CrowdTone & {
	set: (tone: Tone) => void;
	// (This far up - see leanOf - at `when`.)
	lean: (by: number, when: number) => void;
} => {
	const nodes: AudioNode[] = [];
	const into = ctx.createGain();
	const out = ctx.createGain();
	nodes.push(into, out);
	if (typeof ctx.createBiquadFilter !== "function") {
		into.connect(out);
		return { into, out, nodes, set: () => {}, lean: () => {} };
	}
	const deep = ctx.createBiquadFilter();
	deep.type = "peaking";
	deep.frequency.value = DEEP_AT;
	deep.Q.value = DEEP_WIDTH;
	deep.gain.value = 0;
	const low = ctx.createBiquadFilter();
	low.type = "lowshelf";
	low.frequency.value = LOW_TURN;
	low.gain.value = 0;
	const high = ctx.createBiquadFilter();
	high.type = "highshelf";
	high.frequency.value = HIGH_TURN;
	high.gain.value = 0;
	const top = ctx.createBiquadFilter();
	top.type = "highshelf";
	top.frequency.value = TOP_TURN;
	top.gain.value = 0;
	into.connect(deep);
	deep.connect(low);
	low.connect(high);
	high.connect(top);
	top.connect(out);
	nodes.push(deep, low, high, top);
	// (Only where the device's sound goes above where the recordings stop.)
	if (
		ctx.sampleRate > 2 * AIR_TURN * 1.1 &&
		typeof ctx.createWaveShaper === "function"
	) {
		const band = ctx.createBiquadFilter();
		band.type = "bandpass";
		band.frequency.value = Math.sqrt(AIR_FROM[0] * AIR_FROM[1]);
		band.Q.value = band.frequency.value / (AIR_FROM[1] - AIR_FROM[0]);
		const rect = ctx.createWaveShaper();
		const c = new Float32Array(1025);
		for (let i = 0; i < c.length; i++) {
			c[i] = Math.abs((i / (c.length - 1)) * 2 - 1);
		}
		rect.curve = c;
		const follow = ctx.createBiquadFilter();
		follow.type = "lowpass";
		follow.frequency.value = AIR_FOLLOW;
		follow.Q.value = 0.5;
		// (A band of noise's level against its mean rectified: √(π/2).)
		const scale = ctx.createGain();
		scale.gain.value = AIR_LEVEL * Math.sqrt(Math.PI / 2);
		const amp = ctx.createGain();
		amp.gain.value = 0;
		const sr = ctx.sampleRate;
		const len = Math.floor(NOISE_SECS * sr);
		const noise = ctx.createBuffer(2, len, sr);
		for (let ch = 0; ch < 2; ch++) {
			const x = noise.getChannelData(ch);
			let s = 0x1234567 + ch * 0x9e3779b;
			for (let i = 0; i < len; i++) {
				s ^= s << 13;
				s ^= s >>> 17;
				s ^= s << 5;
				// (Unit power.)
				x[i] = ((s >>> 0) / 4294967296 - 0.5) * Math.sqrt(12);
			}
		}
		const src = ctx.createBufferSource();
		src.buffer = noise;
		src.loop = true;
		const hp1 = ctx.createBiquadFilter();
		hp1.type = "highpass";
		hp1.frequency.value = AIR_TURN;
		// (Falling away up top, as a crowd's does.)
		const hp2 = ctx.createBiquadFilter();
		hp2.type = "lowpass";
		hp2.frequency.value = AIR_FALL;
		hp2.Q.value = 0.5;
		// The top end's level, on the noise, through to the crowd's sound
		// (the noise's spread over all the device's sound, the top end's over
		// its band: as loud a hertz).
		const wide = ctx.createGain();
		wide.gain.value = Math.sqrt(sr / 2 / (AIR_FROM[1] - AIR_FROM[0]));
		top.connect(band);
		band.connect(rect);
		rect.connect(follow);
		follow.connect(scale);
		scale.connect(amp.gain);
		src.connect(amp);
		amp.connect(hp1);
		hp1.connect(hp2);
		hp2.connect(wide);
		wide.connect(out);
		src.start();
		nodes.push(band, rect, follow, scale, amp, src, hp1, hp2, wide);
	}
	let own = { low: 0, high: 0 };
	return {
		into,
		out,
		nodes,
		lean: (by: number, when: number) => {
			low.gain.setValueAtTime(own.low + LEAN_LOW * by, when);
			high.gain.setValueAtTime(own.high + LEAN_HIGH * by, when);
		},
		set: (tone: Tone) => {
			own = tone;
			deep.gain.value = tone.deep;
			low.gain.value = tone.low;
			high.gain.value = tone.high;
			top.gain.value = tone.top;
			out.gain.value = tone.gain;
		},
	};
};
