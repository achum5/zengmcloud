import {
	type Bank,
	type BedLevel,
	loudOf,
	onsetOf,
	type Slot,
	type SoundEra,
	SWELLS,
} from "./bank.ts";
import type { CrowdNight } from "./crowd.ts";
import {
	ECHO_PA,
	hash01,
	type Bus,
	type Heard,
	MIX,
	type SoundFilm,
	type SoundScore,
} from "./mix.ts";
import { CrowdGrains } from "./grains.ts";
import { MUSIC_KINDS, type MusicLevels } from "./music.ts";
import { crowdTone, crowdToneOf } from "./tone.ts";

// THE GAME'S SOUND, PLAYED: each sound on the floor and each roar of the
// crowd the court put down for a frame (see score.ts - what and when, and
// where it is heard from) put on the device's own sound clock just ahead of
// the picture, and the crowd's level and the building's music set every
// frame. The whole building rings with it (see arenaEcho). It runs on the
// device's audio thread, started from the page's - the only thread a
// device's sound can be played from: the court says each frame's sound in a
// message (see ../wall.ts), wherever the court is.

// Never more sounds at once than this: a scramble's are let go first.
const VOICES_MOST = 28;
// How quickly the crowd's level follows (s, a time constant).
const CROWD_EASE = 0.12;
// The four layers of the crowd, from a murmur up (see bank.ts).
const BEDS: BedLevel[] = [0, 1, 2, 3];
// A slam has no recording of its own: the iron hit as hard as it gets
// (heavier: played lower), the glass and the stanchion shaking with it, and
// the net - at so long after (s), so loud and so low against the slot's own.
type Layer = { slot: Slot; after: number; gain: number; rate: number };
const LAYERS: Partial<Record<Slot, Layer[]>> = {
	dunk: [
		{ slot: "rim", after: 0, gain: 1.2, rate: 0.84 },
		{ slot: "glass", after: 0.012, gain: 0.75, rate: 0.88 },
		{ slot: "swish", after: 0.06, gain: 0.7, rate: 1 },
	],
};
// A sound this long (s) or longer lasts (see Heard): a dribble's or a
// catch's is over as it lands, whatever the speed.
const LASTS_FROM = 0.5;
// A crowd's layer kept going (see grains.ts) this long (s) after it was
// last wanted - while its level dies away - and put down this far ahead of
// the sound clock.
const BED_HOLD = 0.8;
const BED_AHEAD = 0.35;
// (A layer this quiet in the crowd isn't heard.)
const BED_HEARD = 0.002;
// THE SAME SOUND, HIT HARDER: of a sound's takes, the brighter the harder
// it was hit (a ball slammed into the iron rings higher than one rolling
// round it) - a take picked by how hard (see Heard), give or take this
// share of them.
const HARD_SLOTS = new Set<Slot>([
	"dribble",
	"floor",
	"catch",
	"swish",
	"rim",
	"glass",
	"block",
	"squeak",
]);
const HARD_SPREAD = 0.35;
// How bright a take is: its sound's change sample to sample against the
// sound itself (more of it up high, the more).
const brightOf = (buf: AudioBuffer): number => {
	const x = buf.getChannelData(0);
	let e = 0;
	let d = 0;
	for (let i = 1; i < x.length; i++) {
		e += x[i]! * x[i]!;
		const v = x[i]! - x[i - 1]!;
		d += v * v;
	}
	return e > 0 ? d / e : 0;
};
// (A sound heard from far down the floor has lost its top end: see
// placeOf. Up to here (Hz) nothing is lost that the floor's recordings have.)
const TONE_FULL = 12000;
// A crowd letting go is at full voice this long after its moment (s): its
// recording started that far before where its crowd gets there (see
// onsetOf) - a basket's roar on the basket, not a beat after it, whatever
// the recording's own lead-in.
const SWELL_LEAD = 0.3;
// A sound cut short (see Heard's lasts) dies away over this long (s).
const CUT_FADE = 0.03;

// THE CROWD AS LOUD AS ITS LEVEL (0 to 1): from its quietest layer's
// loudness (dB, read off the recordings - the site's or a sound pack's)
// up evenly in dB, by as much as the layers span - no less than the
// footage's murmur to a building shaking - so a basket's lift is as loud
// whatever the layers are. Heard through the two layers either side of
// that loudness, each by how much of it makes it up (their crowds crossing
// from one to the other); what the layers can't reach made up in gain.
const SPAN_LEAST = 12;
const MAKEUP_MOST = 4;
export const bedMix = (
	level: number,
	loud: readonly (number | undefined)[],
): number[] => {
	const w = loud.map(() => 0);
	const have = loud.flatMap((q, j) => (q === undefined ? [] : [j]));
	if (have.length === 0) {
		return w;
	}
	const q = (j: number) => loud[j]!;
	const P = (db: number) => 10 ** (db / 10);
	const q0 = q(have[0]!);
	const top = Math.max(...have.map(q));
	const want =
		q0 + Math.min(1, Math.max(0, level)) * Math.max(SPAN_LEAST, top - q0);
	for (let k = 0; k + 1 < have.length; k++) {
		const a = have[k]!;
		const b = have[k + 1]!;
		if (want >= Math.min(q(a), q(b)) && want <= Math.max(q(a), q(b))) {
			const span = P(q(b)) - P(q(a));
			const x = Math.abs(span) < 1e-15 ? 0.5 : (P(want) - P(q(a))) / span;
			w[a] = Math.sqrt(Math.max(0, 1 - x));
			w[b] = Math.sqrt(Math.min(1, Math.max(0, x)));
			return w;
		}
	}
	// (Past the loudest layer - or a pack's out of order: the nearest one.)
	const near = have.reduce((m, j) =>
		Math.abs(q(j) - want) < Math.abs(q(m) - want) ? j : m,
	);
	w[near] = Math.min(MAKEUP_MOST, Math.sqrt(P(want) / P(q(near))));
	return w;
};

// THE BUILDING'S ECHO: how an arena rings - the first few hard reflections
// off the floor and the glass of the boxes, then a long wash dying away
// (about two seconds; the highs sooner, soaked up by the crowd), a little
// different in each ear. Made, not recorded: once for a device's sound.
const ECHO_SECS = 2.2;
const ECHO_LOW = 1.9;
const ECHO_HIGH = 0.85;
const ECHO_WAIT = 0.022;
const REFLECTIONS: [number, number][] = [
	[0.011, 0.55],
	[0.019, 0.42],
	[0.027, 0.35],
	[0.041, 0.3],
	[0.058, 0.22],
	[0.079, 0.18],
];
const echoes = new WeakMap<BaseAudioContext, AudioBuffer>();
export const arenaEcho = (ctx: BaseAudioContext): AudioBuffer => {
	const kept = echoes.get(ctx);
	if (kept) {
		return kept;
	}
	const sr = ctx.sampleRate;
	const n = Math.floor(ECHO_SECS * sr);
	const buf = ctx.createBuffer(2, n, sr);
	for (let c = 0; c < 2; c++) {
		const x = buf.getChannelData(c);
		let s = 0x9e3779b9 ^ (c * 0x85ebca6b);
		const rand = () => {
			s ^= s << 13;
			s ^= s >>> 17;
			s ^= s << 5;
			return (s >>> 0) / 4294967296 - 0.5;
		};
		// (The low wash: noise through a gentle low pass.)
		let low = 0;
		const k = 1 - Math.exp((-2 * Math.PI * 1800) / sr);
		const w = Math.floor(ECHO_WAIT * sr);
		for (let i = w; i < n; i++) {
			const t = (i - w) / sr;
			const r = rand();
			low += k * (r - low);
			const swell = Math.min(1, t / 0.03);
			x[i] =
				swell *
				(1.6 * low * Math.exp((-6.91 * t) / ECHO_LOW) +
					0.5 * r * Math.exp((-6.91 * t) / ECHO_HIGH));
		}
		for (const [at, a] of REFLECTIONS) {
			const i = Math.floor((at + 0.003 * c) * sr);
			x[i]! += a * (rand() < 0 ? -1 : 1) * 4;
		}
		// (As loud out as in, all told.)
		let e = 0;
		for (let i = 0; i < n; i++) {
			e += x[i]! * x[i]!;
		}
		const g = e > 0 ? 1 / Math.sqrt(e) : 0;
		for (let i = 0; i < n; i++) {
			x[i]! *= g;
		}
	}
	echoes.set(ctx, buf);
	return buf;
};

export class GameSound {
	private readonly ctx: BaseAudioContext;
	// The game's own fade (in as it plays, out paused) into how loud the
	// device has it, into a limiter: the loudest moment never cracks.
	private readonly out: GainNode;
	private readonly master: GainNode;
	private readonly limiter: DynamicsCompressorNode | undefined;
	private readonly floor: GainNode;
	private readonly crowd: GainNode;
	private readonly bedGains: GainNode[];
	// The crowd through the building's microphones (see tone.ts), and its
	// layers as stretches that never come round again (grains.ts).
	private readonly tone: ReturnType<typeof crowdTone>;
	private readonly grains: CrowdGrains;
	private readonly bedWant: number[] = BEDS.map(() => -Infinity);
	private readonly music: GainNode;
	private readonly musicGains: GainNode[];
	// Each sound out through its own (see mix.ts Bus).
	private readonly buses: GainNode[];
	// The building's echo, and what goes into it.
	private readonly echo: ConvolverNode | undefined;
	private readonly echoIn: GainNode;
	private loops: AudioScheduledSourceNode[] = [];
	private bank: Bank | undefined;
	// Each sound's takes from the softest-sounding up (see HARD_SLOTS).
	private readonly byHard = new Map<Slot, AudioBuffer[]>();
	// How loud each of the crowd's layers is (see bedMix).
	private bedLoud: (number | undefined)[] = BEDS.map(() => undefined);
	// The night, and the building's era: the court works out its sound by
	// them (see score.ts SoundScorer).
	readonly night: CrowdNight;
	readonly era: SoundEra;
	private voices = 0;
	// (A film's sounds are all put down at its start, to be heard over all
	// of it: none of them at once, so none let go - see hearAll.)
	private filming = false;
	private level = -1;
	private levelSet = -Infinity;
	private tune: MusicLevels | undefined;
	private tuneSet = -Infinity;
	private dead = false;

	constructor(
		ctx: BaseAudioContext,
		dest: AudioNode,
		night: CrowdNight,
		era: SoundEra = "system",
		volume = 1,
	) {
		this.ctx = ctx;
		this.night = night;
		this.era = era;
		this.master = ctx.createGain();
		this.master.gain.value = volumeGain(volume);
		if (typeof ctx.createDynamicsCompressor === "function") {
			const l = ctx.createDynamicsCompressor();
			l.threshold.value = -4;
			l.knee.value = 3;
			l.ratio.value = 12;
			l.attack.value = 0.003;
			l.release.value = 0.25;
			this.master.connect(l);
			l.connect(dest);
			this.limiter = l;
		} else {
			this.master.connect(dest);
		}
		this.out = ctx.createGain();
		this.out.gain.value = 0;
		this.out.connect(this.master);
		this.echoIn = ctx.createGain();
		if (typeof ctx.createConvolver === "function") {
			const c = ctx.createConvolver();
			c.normalize = false;
			c.buffer = arenaEcho(ctx);
			this.echoIn.connect(c);
			c.connect(this.out);
			this.echo = c;
		}
		this.floor = ctx.createGain();
		this.floor.connect(this.out);
		this.crowd = ctx.createGain();
		this.tone = crowdTone(ctx);
		this.crowd.connect(this.tone.into);
		this.tone.out.connect(this.out);
		this.bedGains = BEDS.map(() => {
			const g = ctx.createGain();
			g.gain.value = 0;
			g.connect(this.crowd);
			return g;
		});
		this.grains = new CrowdGrains(ctx, this.bedGains, 0x2545f491);
		this.music = ctx.createGain();
		this.music.connect(this.out);
		const musicEcho = ctx.createGain();
		musicEcho.gain.value = ECHO_PA;
		this.music.connect(musicEcho);
		musicEcho.connect(this.echoIn);
		this.musicGains = MUSIC_KINDS.map(() => {
			const g = ctx.createGain();
			g.gain.value = 0;
			g.connect(this.music);
			return g;
		});
		this.buses = [this.floor, this.crowd, this.music];
		if (night.empty) {
			this.crowd.gain.value = 0;
			this.music.gain.value = 0;
		}
	}

	// How loud this device has it (0 to 1).
	setVolume(v: number) {
		this.master.gain.setTargetAtTime(volumeGain(v), this.ctx.currentTime, 0.05);
	}

	// The sounds, once they are here: the crowd's layers ready (see
	// grains.ts) and the building's music going from now on (silent till
	// wanted), each from its own point in its loop; the crowd's tone fitted
	// to its recordings (tone.ts); each sound's takes put in order of how
	// hard they sound.
	setBank(bank: Bank) {
		if (this.dead) {
			return;
		}
		this.bank = bank;
		const ctx = this.ctx;
		const loop = (
			buf: AudioBuffer | undefined,
			into: GainNode,
			from: number,
		) => {
			if (!buf) {
				return;
			}
			const src = ctx.createBufferSource();
			src.buffer = buf;
			src.loop = true;
			src.connect(into);
			src.start(0, (from * buf.duration) % buf.duration);
			this.loops.push(src);
		};
		const beds = BEDS.map((level) => bank.get(`bed${level}`)?.[0]);
		for (const [j, buf] of beds.entries()) {
			this.bedLoud[j] = buf ? loudOf(buf) : undefined;
		}
		this.grains.stopAll();
		this.grains.setBuffers(beds);
		this.level = -1;
		for (const [j, kind] of MUSIC_KINDS.entries()) {
			loop(bank.get(kind)?.[0], this.musicGains[j]!, j * 0.37);
		}
		const tone = crowdToneOf([
			...beds,
			...[...SWELLS].flatMap((slot) => bank.get(slot) ?? []),
		]);
		this.tone.set(tone.low, tone.high, tone.gain);
		this.byHard.clear();
		for (const slot of HARD_SLOTS) {
			const takes = bank.get(slot);
			if (takes && takes.length > 1) {
				const b = new Map(takes.map((t) => [t, brightOf(t)]));
				this.byHard.set(
					slot,
					[...takes].sort((p, q) => b.get(p)! - b.get(q)!),
				);
			}
		}
		// (Where each crowd's recording gets there, read now - not as the
		// game goes.)
		for (const slot of SWELLS) {
			for (const take of bank.get(slot) ?? []) {
				onsetOf(take);
			}
		}
	}

	// The sounds in: whether they have the organist's riffs (see score.ts).
	get organ(): boolean {
		return !!this.bank?.has("organSting");
	}

	private play(
		slot: Slot,
		when: number,
		gain: number,
		near: number,
		pan: number,
		echo: number,
		key: number,
		bus: GainNode,
		fine: boolean,
		rate = 1,
		pace = 1,
		lasts = 0,
		hard = -1,
		tone = 0,
	) {
		const takes = this.byHard.get(slot) ?? this.bank?.get(slot);
		if (!takes || takes.length === 0) {
			// (One made of others: see LAYERS.)
			const layers = LAYERS[slot];
			if (layers && !this.bank?.has(slot)) {
				for (const l of layers) {
					this.play(
						l.slot,
						when + l.after,
						gain * l.gain,
						near,
						pan,
						echo,
						key + l.after,
						bus,
						fine,
						rate * l.rate,
						pace,
						lasts,
						hard,
						tone,
					);
				}
			}
			return;
		}
		const g0 = gain * near;
		if (g0 <= 0.001 || (this.voices >= VOICES_MOST && fine && !this.filming)) {
			return;
		}
		const ctx = this.ctx;
		const src = ctx.createBufferSource();
		// (How hard, give or take: see HARD_SLOTS - or any of them.)
		const pick =
			hard >= 0 && this.byHard.has(slot)
				? Math.min(
						1,
						Math.max(0, hard + (hash01(key, 1) - 0.5) * 2 * HARD_SPREAD),
					)
				: hash01(key, 1);
		const take =
			takes[Math.min(takes.length - 1, Math.floor(pick * takes.length))]!;
		src.buffer = take;
		// (Each a little different: a few percent in pitch and level.)
		src.playbackRate.value = rate * (0.96 + 0.08 * hash01(key, 2));
		const g = ctx.createGain();
		g.gain.value = g0 * (0.88 + 0.24 * hash01(key, 3));
		src.connect(g);
		let tail: AudioNode = g;
		// (Far off: its top end lost on the way.)
		let dull: BiquadFilterNode | undefined;
		if (
			tone > 0 &&
			tone < TONE_FULL &&
			typeof ctx.createBiquadFilter === "function"
		) {
			dull = ctx.createBiquadFilter();
			dull.type = "lowpass";
			dull.frequency.value = tone;
			dull.Q.value = 0.6;
			tail.connect(dull);
			tail = dull;
		}
		if (pan !== 0 && typeof ctx.createStereoPanner === "function") {
			const p = ctx.createStereoPanner();
			p.pan.value = pan;
			tail.connect(p);
			tail = p;
		}
		tail.connect(bus);
		let send: GainNode | undefined;
		if (this.echo && echo > 0) {
			send = ctx.createGain();
			send.gain.value = echo;
			tail.connect(send);
			send.connect(this.echoIn);
		}
		const start = Math.max(ctx.currentTime, when);
		// (A crowd letting go: from just before it gets there.)
		const from = SWELLS.has(slot)
			? Math.min(take.duration * 0.5, Math.max(0, onsetOf(take) - SWELL_LEAD))
			: 0;
		const sounds = (take.duration - from) / src.playbackRate.value;
		let keep: number | undefined;
		if (lasts > 0 && lasts < sounds) {
			// (Cut short where it ends - a squeak with the slide.)
			keep = Math.max(CUT_FADE, lasts);
			g.gain.setValueAtTime(g.gain.value, start + keep - CUT_FADE);
			g.gain.linearRampToValueAtTime(0, start + keep);
		} else if (pace > 1.01 && sounds > LASTS_FROM) {
			// (Faster than real time, one that lasts dies away within its
			// stretch of the game: see Heard.)
			const within = sounds / pace;
			g.gain.setValueAtTime(g.gain.value, start + within * 0.6);
			g.gain.setTargetAtTime(0, start + within * 0.6, within * 0.1);
			keep = within * 1.1;
		}
		this.voices++;
		src.onended = () => {
			this.voices--;
			src.disconnect();
			g.disconnect();
			dull?.disconnect();
			tail.disconnect();
			send?.disconnect();
		};
		src.start(start, from);
		if (keep !== undefined) {
			src.stop(start + keep);
		}
	}

	// One sound the court put down, `base` on the sound clock its frame's
	// moment.
	private heard(h: Heard, base: number) {
		this.play(
			h.slot,
			base + h.after,
			h.gain,
			h.near,
			h.pan,
			h.echo,
			h.key,
			this.buses[h.bus as Bus]!,
			h.fine,
			h.rate,
			h.pace,
			h.lasts,
			h.hard,
			h.tone,
		);
	}

	private crowdTo(level: number, when: number, ease: boolean) {
		// (Each frame only if it moved: the sound clock's list of changes
		// kept short.)
		if (
			ease &&
			Math.abs(level - this.level) < 0.01 &&
			when - this.levelSet < 0.25
		) {
			return;
		}
		this.level = level;
		this.levelSet = when;
		const w = bedMix(level, this.bedLoud);
		for (const [j, v] of w.entries()) {
			if (v > BED_HEARD) {
				this.bedWant[j] = when;
			}
		}
		for (const [j, g] of this.bedGains.entries()) {
			if (ease) {
				g.gain.setTargetAtTime(w[j]!, when, CROWD_EASE);
			} else {
				g.gain.linearRampToValueAtTime(w[j]!, when);
			}
		}
	}

	// The crowd's layers it is heard through at `when` kept going up to
	// `until` (see grains.ts).
	private bedsOn(when: number, until: number) {
		const wanted = this.bedWant.map((w) => when - w <= BED_HOLD);
		this.grains.run(wanted, when, until);
	}

	private musicTo(tune: MusicLevels, when: number, ease: boolean) {
		const was = this.tune;
		if (
			ease &&
			was &&
			MUSIC_KINDS.every((k) => Math.abs(tune[k] - was[k]) < 0.01) &&
			when - this.tuneSet < 0.25
		) {
			return;
		}
		this.tune = tune;
		this.tuneSet = when;
		for (const [j, kind] of MUSIC_KINDS.entries()) {
			const g = this.musicGains[j]!.gain;
			const to =
				(MIX[kind === "musicBreak" && this.era === "organ" ? "organ" : kind] ??
					0.4) * tune[kind];
			if (ease) {
				g.setTargetAtTime(to, when, CROWD_EASE);
			} else {
				g.linearRampToValueAtTime(to, when);
			}
		}
	}

	// ONE FRAME'S SOUND, as the court worked it out (see score.ts).
	hear(sc: SoundScore) {
		if (this.dead || !this.bank) {
			return;
		}
		const now = this.ctx.currentTime;
		// The crowd and the music as the moment has them, whatever else.
		this.crowdTo(sc.level, now, true);
		this.bedsOn(now, now + BED_AHEAD);
		this.musicTo(sc.tune, now, true);
		if (sc.held) {
			this.out.gain.setTargetAtTime(sc.on ? 1 : 0, now, 0.1);
			return;
		}
		this.out.gain.setTargetAtTime(1, now, 0.15);
		// (Sent a little early by however long the device takes to get it
		// out - a Bluetooth earbud's wait, say - so it lands with its
		// picture.)
		const late = Math.min(
			0.1,
			(this.ctx as Partial<AudioContext>).outputLatency ?? 0,
		);
		const base = now - late;
		for (let i = 0; i < sc.n; i++) {
			this.heard(sc.heard[i]!, base);
		}
	}

	// A FILM'S SOUND (see film tooling and score.ts film): onto a sound
	// clock starting at 0, for an OfflineAudioContext to render.
	hearAll(film: SoundFilm) {
		if (!this.bank) {
			return;
		}
		this.filming = true;
		this.out.gain.setValueAtTime(1, 0);
		for (const { when, level, tune } of film.levels) {
			this.crowdTo(level, when, false);
			this.bedsOn(when, when + BED_AHEAD);
			this.musicTo(tune, when, false);
		}
		for (const h of film.heard) {
			this.heard(h, 0);
		}
	}

	dispose() {
		this.dead = true;
		const now = this.ctx.currentTime;
		this.out.gain.cancelScheduledValues(now);
		this.out.gain.setTargetAtTime(0, now, 0.05);
		const { master, limiter, echo, echoIn, grains, tone } = this;
		const sources = this.loops;
		setTimeout(() => {
			grains.stopAll();
			for (const n of tone.nodes) {
				const src = n as Partial<AudioScheduledSourceNode>;
				if (typeof src.stop === "function") {
					try {
						src.stop();
					} catch {
						// (Never started.)
					}
				}
				n.disconnect();
			}
			for (const s of sources) {
				try {
					s.stop();
				} catch {
					// (Never started.)
				}
				s.disconnect();
			}
			echoIn.disconnect();
			echo?.disconnect();
			master.disconnect();
			limiter?.disconnect();
		}, 300);
	}
}

// The whole game this much louder than its sounds as mixed (MIX): about a
// TV game's level, the limiter keeping the loudest moments in. (A slider's
// half way is about half as loud to the ear.)
const LOUDNESS = 1.7;
const volumeGain = (v: number) => {
	const u = Math.min(1, Math.max(0, v));
	return LOUDNESS * u * u;
};
