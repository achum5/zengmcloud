import type { Camera } from "../camera.ts";
import type { CourtTimeline } from "../director.ts";
import { onFeetAt } from "../evaluate.ts";
import { stunnedAt, timeoutRoarAt } from "../scene.ts";
import type { Bank, BedLevel, Slot, SoundEra } from "./bank.ts";
import { cuesOf, firstCueAt, squeaksIn, type Cue } from "./cues.ts";
import { crowdOf, levelAt, type CrowdNight, type Reaction } from "./crowd.ts";
import { MUSIC_KINDS, musicAt, riffsOf, type MusicLevels } from "./music.ts";

// THE GAME'S SOUND, PLAYED: each sound on the floor and each roar of the
// crowd put on the device's own sound clock just ahead of the picture (see
// cues.ts and crowd.ts for what and when), and the crowd's level and the
// building's music (music.ts) set every frame. Each sound is heard from
// where it is as the camera has it - off to the side it is on, fainter and
// more of the building's echo the further off - and the whole building
// rings with it (see arenaEcho). It runs on the device's audio thread; the
// page only looks up the next tenth of a second of the timeline each frame.

// How far ahead of the picture each sound is put down (ms of real time).
const LOOK_MS = 120;
// A jump ahead further than this (ms of timeline) is a cut - a skip, the
// next of the key plays, joining late: what it jumped past goes unheard.
const JUMP_MS = 1500;
// Faster than this, only the big sounds: no dribbles, no hops of the ball.
const FINE_MOST = 1.6;
// Faster than this (a stretch run through fast), only the horn and the
// crowd's level.
const ANY_MOST = 3.2;
// Never more sounds at once than this: a scramble's are let go first.
const VOICES_MOST = 28;
// How quickly the crowd's level follows (s, a time constant).
const CROWD_EASE = 0.12;
// The four layers of the crowd, from a murmur up (see bank.ts).
const BEDS: BedLevel[] = [0, 1, 2, 3];
// How loud each sort of sound is, against the others (the recordings are
// cut to the same peak - the floor's - or the same loudness - the crowd's
// and the music's: see public/audio/game/SOURCES.md).
const MIX: Partial<Record<Slot, number>> = {
	dribble: 0.42,
	floor: 0.4,
	squeak: 0.22,
	catch: 0.3,
	swish: 0.5,
	rim: 0.55,
	glass: 0.5,
	block: 0.55,
	whistle: 0.5,
	whistleLong: 0.55,
	horn: 0.5,
	hornShort: 0.42,
	buzzer: 0.4,
	cheer: 0.8,
	roar: 0.9,
	groan: 0.6,
	ooh: 0.6,
	boo: 0.6,
	applause: 0.6,
	musicBreak: 0.5,
	musicDead: 0.4,
	musicDefense: 0.45,
	organ: 0.5,
	organSting: 0.45,
};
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
// WHERE IT IS HEARD FROM (see placeOf): a sound this many times further off
// than the spot the camera looks at is this much fainter (the power of the
// distance, a little under the open air's 1 - a building's echo makes up
// some), and has more of the echo; no fainter or nearer than these.
const FAR_POWER = 0.8;
const GAIN_LEAST = 0.3;
const GAIN_MOST = 1.6;
// How much of each sound goes on to the building's echo: off the floor,
// up close and far off; the crowd's own (already in its recordings: a
// little); the horn's and the music's, out of speakers up in the rafters.
const ECHO_NEAR = 0.16;
const ECHO_FAR = 0.5;
const ECHO_CROWD = 0.08;
const ECHO_PA = 0.32;
// Across the picture: as far to the side as the edge of it, this far over.
const PAN_EDGE = 0.75;
// In close on the play (a narrower shot than this, feet across) the floor
// is a little louder - and from a wider one quieter: no more than these.
const SHOT_WIDTH = 60;
const CLOSE_MOST = 1.35;
const WIDE_LEAST = 0.8;
// The crowd's layers each from two places in the one recording, off to
// either side: as wide as the building, no more held than one.
const BED_SPREAD = 0.65;
// The road fans: a few of them, off in a corner.
const ROAD_GAIN = 0.35;
const ROAD_PAN = 0.55;

// THE BUILDING AS THE PICTURE HAS IT TOO (see scene.ts): roaring into a
// timeout called against a run, up on its feet for the last possessions of
// a close one - and stood there silent after a road basket then, for a few
// seconds, before it comes back (sat down) or doesn't.
const TIMEOUT_ROAR = 0.75;
const ON_FEET = 0.12;
const STUNNED_LEVEL = 0.1;
const STUNNED_IN = 400;
const STUNNED_MS = 3500;
const STUNNED_BACK = 3000;
export const crowdLevelAt = (
	tl: CourtTimeline,
	t: number,
	night: CrowdNight,
): number => {
	if (tl.warmup) {
		return 0.12;
	}
	let level = levelAt(tl, t, night) + ON_FEET * onFeetAt(tl, t);
	level = Math.max(level, TIMEOUT_ROAR * timeoutRoarAt(tl, t));
	const since = stunnedAt(tl, t);
	if (since !== undefined && since >= STUNNED_IN) {
		const e = since - STUNNED_IN;
		const k =
			e < STUNNED_MS ? 1 : Math.max(0, 1 - (e - STUNNED_MS) / STUNNED_BACK);
		level = level * (1 - k) + Math.min(level, STUNNED_LEVEL) * k;
	}
	return Math.min(1, Math.max(0, level));
};

// The same take, pitch and level for the same moment every time it plays.
const hash01 = (t: number, k: number) => {
	let h = Math.imul(Math.round(t * 7) ^ (k * 0x9e3779b1), 0x85ebca6b);
	h ^= h >>> 13;
	h = Math.imul(h, 0xc2b2ae35);
	h ^= h >>> 16;
	return (h >>> 0) / 4294967296;
};

const slotOf = (c: Cue): Slot =>
	c.kind === "whistle" && c.long
		? "whistleLong"
		: c.kind === "horn" && c.short
			? "hornShort"
			: c.kind;

// The weight of each crowd layer at a level (0 to 1): between the two
// either side of it, evenly loud through the change.
const bedWeights = (level: number): number[] => {
	const p = Math.min(BEDS.length - 1, Math.max(0, level * (BEDS.length - 1)));
	const k = Math.floor(p);
	const u = p - k;
	return BEDS.map((_, j) =>
		j === k
			? Math.cos((u * Math.PI) / 2)
			: j === k + 1
				? Math.sin((u * Math.PI) / 2)
				: 0,
	);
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

// Where a sound is heard from, as the camera has it.
type Place = { gain: number; pan: number; echo: number };
const nowhere: Place = { gain: 1, pan: 0, echo: ECHO_PA };
// A sound at (x, y, z) feet: off to the side of the picture it is on, as
// faint as it is far off against the spot the camera looks at (and the
// whole floor louder in close on the play), more of the echo the further.
export const placeOf = (
	cam: Camera | undefined,
	x: number | undefined,
	y: number | undefined,
	z: number | undefined,
	out: Place,
): Place => {
	if (!cam || x === undefined) {
		out.gain = 1;
		out.pan = 0;
		out.echo = x === undefined ? ECHO_PA : ECHO_NEAR;
		return out;
	}
	const { pos, fwd, right } = cam;
	const dx = x - pos.x;
	const dy = (y ?? 25) - pos.y;
	const dz = (z ?? 0) - pos.z;
	const dist = Math.max(1, Math.hypot(dx, dy, dz));
	// (The spot looked at: where the camera's middle meets the floor.)
	const ref = fwd.z < -0.05 ? -pos.z / fwd.z : dist;
	const far = dist / Math.max(1, ref);
	// (Feet across the picture at that spot, from the lens.)
	const width = (cam.viewW * ref) / Math.max(1, cam.f);
	const close = Math.min(
		CLOSE_MOST,
		Math.max(WIDE_LEAST, Math.pow(SHOT_WIDTH / Math.max(1, width), 0.35)),
	);
	out.gain = Math.min(
		GAIN_MOST,
		Math.max(GAIN_LEAST, close * Math.pow(far, -FAR_POWER)),
	);
	// (How far over, against how far over the picture's edge is there.)
	const side = (dx * right.x + dy * right.y + dz * right.z) / dist;
	const edge = Math.max(0.05, width / 2 / Math.max(1, ref));
	out.pan = Math.max(-PAN_EDGE, Math.min(PAN_EDGE, (side / edge) * PAN_EDGE));
	out.echo = Math.min(
		ECHO_FAR,
		ECHO_NEAR + (ECHO_FAR - ECHO_NEAR) * Math.max(0, far - 0.7),
	);
	return out;
};

export type SoundFrame = {
	tl: CourtTimeline;
	// Where the picture is (timeline ms), and how fast it is going through
	// it (times real time; 0 standing still).
	t: number;
	rate: number;
	// Playing: not paused, nothing shown again in place of the game.
	on: boolean;
	// The camera the picture is drawn from.
	cam: Camera | undefined;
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
	private readonly music: GainNode;
	private readonly musicGains: GainNode[];
	// The building's echo, and what goes into it.
	private readonly echo: ConvolverNode | undefined;
	private readonly echoIn: GainNode;
	private loops: AudioScheduledSourceNode[] = [];
	private bank: Bank | undefined;
	private readonly night: CrowdNight;
	private readonly era: SoundEra;
	private tl: CourtTimeline | undefined;
	// Timeline ms put down up to, and where the picture was last.
	private next = 0;
	private last = 0;
	private cue = 0;
	private reaction = 0;
	private riff = 0;
	private voices = 0;
	private level = -1;
	private levelSet = -Infinity;
	private tune: MusicLevels | undefined;
	private tuneSet = -Infinity;
	private dead = false;
	// (Kept, not made each frame.)
	private readonly place: Place = { gain: 1, pan: 0, echo: ECHO_NEAR };
	private readonly squeaks: Cue[] = [];
	private cam: Camera | undefined;
	private cueAt = 0;
	private cueRate = 1;
	private cueT = 0;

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
		this.crowd.connect(this.out);
		this.bedGains = BEDS.map(() => {
			const g = ctx.createGain();
			g.gain.value = 0;
			g.connect(this.crowd);
			return g;
		});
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
		if (night.empty) {
			this.crowd.gain.value = 0;
			this.music.gain.value = 0;
		}
	}

	// How loud this device has it (0 to 1).
	setVolume(v: number) {
		this.master.gain.setTargetAtTime(volumeGain(v), this.ctx.currentTime, 0.05);
	}

	// The sounds, once they are here: the crowd's layers and the building's
	// music going from now on (silent till wanted), each from its own point
	// in its loop - each crowd layer from two points, one either side.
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
			pan: number,
		) => {
			if (!buf) {
				return;
			}
			const src = ctx.createBufferSource();
			src.buffer = buf;
			src.loop = true;
			if (pan !== 0 && typeof ctx.createStereoPanner === "function") {
				const p = ctx.createStereoPanner();
				p.pan.value = pan;
				src.connect(p);
				p.connect(into);
			} else {
				src.connect(into);
			}
			src.start(0, (from * buf.duration) % buf.duration);
			this.loops.push(src);
		};
		for (const [j, level] of BEDS.entries()) {
			const buf = bank.get(`bed${level}`)?.[0];
			loop(buf, this.bedGains[j]!, j * 0.37, -BED_SPREAD);
			loop(buf, this.bedGains[j]!, j * 0.37 + 0.5, BED_SPREAD);
		}
		for (const [j, kind] of MUSIC_KINDS.entries()) {
			loop(bank.get(kind)?.[0], this.musicGains[j]!, j * 0.37, 0);
		}
	}

	private play(
		slot: Slot,
		when: number,
		gain: number,
		place: Place,
		key: number,
		bus: GainNode,
		fine: boolean,
		rate = 1,
	) {
		const takes = this.bank?.get(slot);
		if (!takes || takes.length === 0) {
			// (One made of others: see LAYERS.)
			const layers = LAYERS[slot];
			if (layers && !this.bank?.has(slot)) {
				for (const l of layers) {
					this.play(
						l.slot,
						when + l.after,
						gain * l.gain,
						place,
						key + l.after,
						bus,
						fine,
						rate * l.rate,
					);
				}
			}
			return;
		}
		const g0 = gain * place.gain;
		if (g0 <= 0.001 || (this.voices >= VOICES_MOST && fine)) {
			return;
		}
		const ctx = this.ctx;
		const src = ctx.createBufferSource();
		src.buffer = takes[Math.floor(hash01(key, 1) * takes.length)]!;
		// (Each a little different: a few percent in pitch and level.)
		src.playbackRate.value = rate * (0.96 + 0.08 * hash01(key, 2));
		const g = ctx.createGain();
		g.gain.value = g0 * (0.88 + 0.24 * hash01(key, 3));
		src.connect(g);
		let tail: AudioNode = g;
		if (place.pan !== 0 && typeof ctx.createStereoPanner === "function") {
			const p = ctx.createStereoPanner();
			p.pan.value = place.pan;
			g.connect(p);
			tail = p;
		}
		tail.connect(bus);
		let send: GainNode | undefined;
		if (this.echo && place.echo > 0) {
			send = ctx.createGain();
			send.gain.value = place.echo;
			tail.connect(send);
			send.connect(this.echoIn);
		}
		this.voices++;
		src.onended = () => {
			this.voices--;
			src.disconnect();
			g.disconnect();
			tail.disconnect();
			send?.disconnect();
		};
		src.start(Math.max(ctx.currentTime, when));
	}

	// When a moment of the timeline is heard on the sound clock (see putDown).
	private whenOf(x: number) {
		return this.cueAt + Math.max(0, x - this.cueT) / this.cueRate / 1000;
	}

	private cueOut(c: Cue) {
		const rate = this.cueRate;
		if (rate > ANY_MOST && c.kind !== "horn") {
			return;
		}
		if (rate > FINE_MOST && c.fine) {
			return;
		}
		const slot = slotOf(c);
		this.play(
			slot,
			this.whenOf(c.t),
			(MIX[slot] ?? 0.5) * (0.4 + 0.6 * c.hard),
			placeOf(this.cam, c.x, c.y, c.z, this.place),
			c.t,
			this.floor,
			!!c.fine,
		);
	}

	// Each cue and roar from `from` up to `to` (timeline ms), the picture at
	// t on the sound clock at `now`, going `rate` times real time.
	private putDown(
		tl: CourtTimeline,
		from: number,
		to: number,
		t: number,
		now: number,
		rate: number,
	) {
		this.cueAt = now;
		this.cueT = t;
		this.cueRate = rate;
		const cues = cuesOf(tl);
		for (; this.cue < cues.length && cues[this.cue]!.t < to; this.cue++) {
			const c = cues[this.cue]!;
			if (c.t >= from) {
				this.cueOut(c);
			}
		}
		// (The sneakers, only at a pace they are heard at - worked out only
		// then.)
		if (rate <= FINE_MOST) {
			for (const c of squeaksIn(tl, from, to, this.squeaks)) {
				this.cueOut(c);
			}
		}
		const reactions: Reaction[] = crowdOf(tl).reactions;
		const place = this.place;
		for (
			;
			this.reaction < reactions.length && reactions[this.reaction]!.t < to;
			this.reaction++
		) {
			const r = reactions[this.reaction]!;
			if (r.t < from || rate > ANY_MOST) {
				continue;
			}
			place.gain = 1;
			place.pan = r.home ? 0 : hash01(r.t, 4) < 0.5 ? -ROAD_PAN : ROAD_PAN;
			place.echo = ECHO_CROWD;
			this.play(
				r.kind,
				this.whenOf(r.t),
				(MIX[r.kind] ?? 0.5) * r.size * (r.home ? 1 : ROAD_GAIN),
				place,
				r.t + 0.5,
				this.crowd,
				false,
			);
		}
		// The organist: a riff into a long dead ball.
		if (this.bank?.has("organSting")) {
			const riffs = riffsOf(tl, this.era);
			for (; this.riff < riffs.length && riffs[this.riff]! < to; this.riff++) {
				const r = riffs[this.riff]!;
				if (r < from || rate > ANY_MOST) {
					continue;
				}
				this.play(
					"organSting",
					this.whenOf(r),
					MIX.organSting ?? 0.45,
					nowhere,
					r + 0.25,
					this.music,
					false,
				);
			}
		}
	}

	// Picked up again at t: nothing before it played.
	private jumpTo(tl: CourtTimeline, t: number) {
		this.cue = firstCueAt(cuesOf(tl), t);
		const reactions = crowdOf(tl).reactions;
		let lo = 0;
		let hi = reactions.length;
		while (lo < hi) {
			const mid = (lo + hi) >> 1;
			if (reactions[mid]!.t < t) {
				lo = mid + 1;
			} else {
				hi = mid;
			}
		}
		this.reaction = lo;
		const riffs = riffsOf(tl, this.era);
		this.riff = riffs.findIndex((r) => r >= t);
		if (this.riff < 0) {
			this.riff = riffs.length;
		}
		this.next = t;
		this.last = t;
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
		const w = bedWeights(level);
		for (const [j, g] of this.bedGains.entries()) {
			if (ease) {
				g.gain.setTargetAtTime(w[j]!, when, CROWD_EASE);
			} else {
				g.gain.linearRampToValueAtTime(w[j]!, when);
			}
		}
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

	// ONE FRAME, as the picture is drawn.
	tick(f: SoundFrame) {
		if (this.dead || !this.bank) {
			return;
		}
		const now = this.ctx.currentTime;
		const { tl, t, rate } = f;
		this.cam = f.cam;
		if (tl !== this.tl) {
			this.tl = tl;
			this.jumpTo(tl, t);
		}
		// The crowd and the music as the moment has them, whatever else.
		this.crowdTo(crowdLevelAt(tl, t, this.night), now, true);
		this.musicTo(musicAt(tl, t, this.era), now, true);
		if (!f.on || rate <= 0) {
			this.out.gain.setTargetAtTime(f.on ? 1 : 0, now, 0.1);
			this.jumpTo(tl, t);
			return;
		}
		this.out.gain.setTargetAtTime(1, now, 0.15);
		if (t < this.last - 30 || t > this.next + JUMP_MS) {
			this.jumpTo(tl, t);
		}
		this.last = t;
		// (Sent a little early by however long the device takes to get it
		// out - a Bluetooth earbud's wait, say - so it lands with its
		// picture.)
		const late = Math.min(
			0.1,
			(this.ctx as Partial<AudioContext>).outputLatency ?? 0,
		);
		const to = t + LOOK_MS * rate;
		if (to > this.next) {
			this.putDown(tl, this.next, to, t, now - late, rate);
			this.next = to;
		}
	}

	// A FILM'S SOUND (see film tooling): all of [t0, t1] at real speed onto
	// a sound clock starting at 0 - the crowd's level set every tenth of a
	// second - for an OfflineAudioContext to render, heard from `cam`.
	putDownAll(
		tl: CourtTimeline,
		t0: number,
		t1: number,
		cam: Camera | undefined,
	) {
		if (!this.bank) {
			return;
		}
		this.tl = tl;
		this.cam = cam;
		this.jumpTo(tl, t0);
		this.out.gain.setValueAtTime(1, 0);
		for (let t = t0; t <= t1; t += 100) {
			this.crowdTo(crowdLevelAt(tl, t, this.night), (t - t0) / 1000, false);
			this.musicTo(musicAt(tl, t, this.era), (t - t0) / 1000, false);
		}
		this.putDown(tl, t0, t1, t0, 0, 1);
	}

	dispose() {
		this.dead = true;
		const now = this.ctx.currentTime;
		this.out.gain.cancelScheduledValues(now);
		this.out.gain.setTargetAtTime(0, now, 0.05);
		const { master, limiter, echo, echoIn } = this;
		const sources = this.loops;
		setTimeout(() => {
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
