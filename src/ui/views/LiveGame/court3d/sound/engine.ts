import { type ArenaSound, arenaSoundOf } from "./arena.ts";
import {
	type Bank,
	type BedLevel,
	loudOf,
	type Slot,
	type SoundEra,
	SWELLS,
	swellOf,
	VOICE_SLOTS,
} from "./bank.ts";
import { ClockWatch } from "./context.ts";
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
import { floorGain, hallGain } from "./mics.ts";
import { CHANTS, MUSIC_KINDS, type MusicLevels } from "./music.ts";
import { Records } from "./records.ts";
import { CrowdReels, ReelLayer, WholeLayer } from "./reels.ts";
import { Takes } from "./takes.ts";
import { crowdTone, crowdToneOf } from "./tone.ts";

// THE GAME'S SOUND, PLAYED: each sound on the floor and each roar of the
// crowd the court put down for a frame (see score.ts - what and when, and
// where it is heard from) put on the device's own sound clock just ahead of
// the picture, and the crowd's level and the building's music set every
// frame. The whole building rings with it (see bank.ts echoOf). It runs on the
// device's audio thread, started from the page's - the only thread a
// device's sound can be played from: the court says each frame's sound in a
// message (see ../wall.ts), wherever the court is.

// Never more sounds at once than this: a scramble's are let go first.
const VOICES_MOST = 28;
// How quickly the crowd's level follows, and the music's (s, a time
// constant).
const CROWD_EASE = 0.12;
const TUNE_EASE = 0.05;
// (Music this quiet isn't on.)
const TUNE_HEARD = 0.01;
// THE BUILDING'S MUSIC, HEARD FROM THE FLOOR: out of speakers up over it and
// round the bowl, as much of it off the building (ECHO_PA) as straight from
// them - straight, this much of it.
const TUNE_STRAIGHT = 0.6;
// (And not all its boom: out on a floor a speaker's deepest notes carry, the
// ones over them hardly - a broadcast's are some 2 dB under a record's own.)
const TUNE_DEEP = 4;
const TUNE_DEEP_UNDER = 85;
const TUNE_BOOM = -6.5;
const TUNE_BOOM_AT = 140;
const TUNE_BOOM_WIDTH = 0.8;
// THE CROWD CHANTING, HEARD FROM THE FLOOR: from all the way round the bowl,
// a hundred feet off and more - most of it off the building.
const CHANT_STRAIGHT = 0.5;
const CHANT_ECHO = 1.1;
// The four layers of the crowd, from a murmur up (see bank.ts).
const BEDS: BedLevel[] = [0, 1, 2, 3];
// THE FLOOR AS A BROADCAST HAS IT: microphones by the baskets and along the
// floor, turned up till every bounce, every squeak and every pass is there
// over the crowd, and squeezed so that the hard ones don't jump out of it:
// over this (dB) only one part in so many gets through, all of it brought
// up by as much as that takes off (the compressor's own doing) - about 6 dB.
const FLOOR_THRESHOLD = -20;
const FLOOR_RATIO = 3;

// THE BROADCAST'S DESK: the whole mix evened before it goes out, ahead of the
// watcher's own volume (behind it, turning the sound down turned the evening
// off). Heard without the announcers, nothing on TV, not a roar and not a
// horn, goes more than 4-6 dB over the middle of play. Nothing gets near full
// out of it either, so this is the limiter too. `DESK_TRIM` takes back what the
// compressor adds by itself.
const DESK_THRESHOLD = -19;
const DESK_KNEE = 8;
const DESK_RATIO = 4;
const DESK_TRIM = 0.78;
// AS WIDE AS A BROADCAST: its microphones are a court apart, one side's in the
// left and the other's in the right, so the two are never the same sound -
// alike by about 0.4 (13 broadcasts, 12-23: from not at all to 0.8), where a
// floor recorded through one microphone is alike by 1, all of it a point
// between the speakers. What is in the middle is put to the sides as well, a
// little later (s) and up on one as much as it is down on the other: apart
// in two ears, and out of a phone's one speaker exactly what it was. So much
// of the crowd and the floor's life, and of what stands out on the floor (it
// has its own place: see score.ts placeOf); none of the deep (Hz: a room's
// rumble comes from nowhere); the later the higher or lower it is, turning
// here (Hz), so that no one note of it is lost.
const WIDE_CROWD = 0.42;
const WIDE_LIFE = 0.6;
const WIDE_FLOOR = 0.4;
const WIDE_AFTER = 0.0113;
const WIDE_FROM = 170;
const WIDE_TURN = 900;
// A sound this long (s) or longer lasts (see Heard): a dribble's or a
// catch's is over as it lands, whatever the speed.
const LASTS_FROM = 0.5;
// A crowd's layer kept going (see reels.ts) this long (s) after it was
// last wanted - while its level dies away - and put down this far ahead of
// the sound clock: further than the page is mostly held up between two frames,
// so that the crowd goes on through it.
const BED_HOLD = 0.8;
const BED_AHEAD = 1.5;
// How far behind the page a device's sound may come out (s: a pair of earbuds
// takes up to a third of a second), and by how much it has to change to be
// told to the court (see hear).
const LATE_MOST = 0.4;
const LATE_STEP = 0.015;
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
	"land",
	"body",
	"slap",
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
// THE TOP OF THE FLOOR: soles and the ball off the wood are bright close to a
// microphone - what is over here (Hz) in a broadcast's floor is this much (dB)
// more than the recordings keep of it.
const FLOOR_TOP_TURN = 6000;
const FLOOR_TOP = 7;
// (A sound heard from far down the floor has lost its top end: see
// placeOf. Up to here (Hz) nothing is lost that the floor's recordings have.)
const TONE_FULL = 12000;
// A crowd letting go is at full voice this long after its moment (s): its
// recording started that far before where its crowd gets there (see
// swellOf) - a basket's roar on the basket, not a beat after it, whatever
// the recording's own lead-in - and is this loud there (dB, at MIX 1),
// whatever it was recorded at. The whole building's comes from both sides:
// two of its recordings at once, one off either way.
const SWELL_LEAD = 0.3;
const SWELL_LOUD = -22;
const SWELL_PAN = 0.6;
// A sound cut short (see Heard's lasts) dies away over this long (s).
const CUT_FADE = 0.03;

// THE CROWD AS LOUD AS ITS LEVEL (0 to 1): evenly in dB from its quietest
// up, by as much as a broadcast's is - play already loud, a basket some 3 dB
// over it and the biggest 5 or 6 (off the arena's sound by itself, no
// announcers in it; the crowd letting go on top of its layers is part of
// that) - whatever its layers were recorded at. Heard through one layer at a time (see reels.ts), each for its share
// of the range, but where one gives way to the next (`LAYER_CROSS` of the
// level either side); under `LAYER_FROM` always the quietest.
const CROWD_QUIET = -39;
const CROWD_SPAN = 22;
const LAYER_FROM = 0.15;
const LAYER_CROSS = 0.05;
const MAKEUP_MOST = 8;
export const bedMix = (
	level: number,
	loud: readonly (number | undefined)[],
	more = 0,
): number[] => {
	const w = loud.map(() => 0);
	const have = loud.flatMap((q, j) => (q === undefined ? [] : [j]));
	const n = have.length;
	if (n === 0) {
		return w;
	}
	const l = Math.min(1, Math.max(0, level));
	const want = CROWD_QUIET + CROWD_SPAN * l + more;
	const gain = (j: number) =>
		Math.min(MAKEUP_MOST, 10 ** ((want - loud[j]!) / 20));
	if (n === 1) {
		w[have[0]!] = gain(have[0]!);
		return w;
	}
	const each = (1 - LAYER_FROM) / n;
	const k = Math.min(n - 1, Math.max(1, Math.round((l - LAYER_FROM) / each)));
	const u = (l - LAYER_FROM - k * each) / (2 * LAYER_CROSS) + 0.5;
	const x = (Math.min(1, Math.max(0, u)) * Math.PI) / 2;
	const a = have[k - 1]!;
	const b = have[k]!;
	w[a] = u >= 1 ? 0 : gain(a) * Math.cos(x);
	w[b] = u <= 0 ? 0 : gain(b) * Math.sin(x);
	return w;
};

export class GameSound {
	private readonly ctx: BaseAudioContext;
	// The game's own fade (in as it plays, out paused) into how loud the
	// device has it, into the desk: the loudest moment never cracks.
	private readonly out: GainNode;
	private readonly master: GainNode;
	private readonly desk: DynamicsCompressorNode | undefined;
	// What of each goes to the sides (see WIDE_CROWD).
	private readonly sides: GainNode | undefined;
	private readonly floor: GainNode;
	private readonly floorMics: DynamicsCompressorNode | undefined;
	// (Out of them, as far up as they are.)
	private readonly up: GainNode;
	// (And how much of what they hear is let into the building's echo.)
	private readonly floorEcho: GainNode;
	// All but the floor - the crowd, the music, the horn, the ring of the
	// building - as loud as the microphones have it (see mics.ts).
	private readonly hall: GainNode;
	private readonly crowd: GainNode;
	private readonly bedGains: GainNode[];
	// The crowd through the building's microphones (see tone.ts), and its
	// layers played straight through (reels.ts).
	private readonly tone: ReturnType<typeof crowdTone>;
	private readonly reels: CrowdReels;
	// Life on the floor - the ten of them calling out to each other, both
	// benches on at them, their feet going - played the same way.
	private readonly life: GainNode;
	private readonly court: CrowdReels;
	private readonly bedWant: number[] = BEDS.map(() => -Infinity);
	private readonly music: GainNode;
	private readonly musicGains: GainNode[];
	private readonly chant: GainNode;
	// Each sound out through its own (see mix.ts Bus).
	private readonly buses: GainNode[];
	// The building's echo, and what goes into it.
	private readonly echo: ConvolverNode | undefined;
	private readonly echoIn: GainNode;
	private records: (Records | undefined)[] = [];
	private bank: Bank | undefined;
	// Each sound's takes from the softest-sounding up (see HARD_SLOTS).
	private readonly byHard = new Map<Slot, AudioBuffer[]>();
	// The crowd letting go, and the voices on the floor, their takes in turn
	// (see takes.ts).
	private readonly turns = new Map<Slot, Takes>();
	// How loud each of the crowd's layers is (see bedMix).
	private bedLoud: (number | undefined)[] = BEDS.map(() => undefined);
	// The night, and the building's era: the court works out its sound by
	// them (see score.ts SoundScorer).
	readonly night: CrowdNight;
	readonly era: SoundEra;
	private readonly arena: ArenaSound;
	private voices = 0;
	// (A film's sounds are all put down at its start, to be heard over all
	// of it: none of them at once, so none let go - see hearAll.)
	private filming = false;
	private level = -1;
	private levelSet = -Infinity;
	private tune: MusicLevels | undefined;
	private tuneSet = -Infinity;
	private micsSet = -1;
	private lineSet = -1;
	private lifeSet = -1;
	private dead = false;
	// Whether the device's sound is going at all (see hear).
	private readonly clock = new ClockWatch();
	// How long it takes to get out (s), as last told.
	private late = 0;
	// Told how long this device's sound takes to get out (ms), when it changes:
	// the court puts each sound down that much sooner (see score.ts).
	onLate: ((ms: number) => void) | undefined;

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
		this.arena = arenaSoundOf(night.arena);
		this.master = ctx.createGain();
		this.master.gain.value = volumeGain(volume);
		this.master.connect(dest);
		this.out = ctx.createGain();
		this.out.gain.value = 0;
		if (typeof ctx.createDynamicsCompressor === "function") {
			const c = ctx.createDynamicsCompressor();
			c.threshold.value = DESK_THRESHOLD;
			c.knee.value = DESK_KNEE;
			c.ratio.value = DESK_RATIO;
			c.attack.value = 0.003;
			c.release.value = 0.25;
			const trim = ctx.createGain();
			trim.gain.value = DESK_TRIM;
			this.out.connect(c);
			c.connect(trim);
			trim.connect(this.master);
			this.desk = c;
		} else {
			this.out.connect(this.master);
		}
		this.sides = this.apart();
		this.hall = ctx.createGain();
		this.hall.connect(this.out);
		this.echoIn = ctx.createGain();
		this.floorEcho = ctx.createGain();
		this.floorEcho.connect(this.echoIn);
		if (typeof ctx.createConvolver === "function") {
			// (What it rings with comes in with the sounds: see setBank.)
			const c = ctx.createConvolver();
			c.normalize = false;
			this.echoIn.connect(c);
			c.connect(this.hall);
			this.echo = c;
		}
		this.floor = ctx.createGain();
		this.up = ctx.createGain();
		let top: AudioNode = this.out;
		if (typeof ctx.createBiquadFilter === "function") {
			const shelf = ctx.createBiquadFilter();
			shelf.type = "highshelf";
			shelf.frequency.value = FLOOR_TOP_TURN;
			shelf.gain.value = FLOOR_TOP;
			shelf.connect(this.out);
			top = shelf;
		}
		this.up.connect(top);
		this.aside(this.up, WIDE_FLOOR);
		if (typeof ctx.createDynamicsCompressor === "function") {
			const c = ctx.createDynamicsCompressor();
			c.threshold.value = FLOOR_THRESHOLD;
			c.knee.value = 10;
			c.ratio.value = FLOOR_RATIO;
			c.attack.value = 0.002;
			c.release.value = 0.12;
			this.floor.connect(c);
			c.connect(this.up);
			this.floorMics = c;
		} else {
			this.floor.connect(this.up);
		}
		this.life = ctx.createGain();
		this.life.gain.value = MIX.court ?? 0.35;
		this.life.connect(top);
		this.aside(this.life, WIDE_LIFE);
		this.court = new CrowdReels(ctx, [this.life], 0x1b56c4e9);
		this.crowd = ctx.createGain();
		this.tone = crowdTone(ctx);
		this.crowd.connect(this.tone.into);
		this.tone.out.connect(this.hall);
		this.aside(this.tone.out, WIDE_CROWD);
		this.bedGains = BEDS.map(() => {
			const g = ctx.createGain();
			g.gain.value = 0;
			g.connect(this.crowd);
			return g;
		});
		this.reels = new CrowdReels(ctx, this.bedGains, 0x2545f491);
		this.music = ctx.createGain();
		let tune: AudioNode = this.music;
		if (typeof ctx.createBiquadFilter === "function") {
			const deep = ctx.createBiquadFilter();
			deep.type = "lowshelf";
			deep.frequency.value = TUNE_DEEP_UNDER;
			deep.gain.value = TUNE_DEEP;
			const boom = ctx.createBiquadFilter();
			boom.type = "peaking";
			boom.frequency.value = TUNE_BOOM_AT;
			boom.Q.value = TUNE_BOOM_WIDTH;
			boom.gain.value = TUNE_BOOM;
			tune.connect(deep);
			deep.connect(boom);
			tune = boom;
		}
		const straight = ctx.createGain();
		straight.gain.value = TUNE_STRAIGHT;
		tune.connect(straight);
		straight.connect(this.hall);
		const musicEcho = ctx.createGain();
		musicEcho.gain.value = ECHO_PA;
		tune.connect(musicEcho);
		musicEcho.connect(this.echoIn);
		this.chant = ctx.createGain();
		this.chant.gain.value = CHANT_STRAIGHT;
		this.chant.connect(this.crowd);
		const chantEcho = ctx.createGain();
		chantEcho.gain.value = CHANT_ECHO / CHANT_STRAIGHT;
		this.chant.connect(chantEcho);
		chantEcho.connect(this.echoIn);
		this.musicGains = MUSIC_KINDS.map((kind) => {
			const g = ctx.createGain();
			g.gain.value = 0;
			g.connect(CHANTS.has(kind) ? this.chant : this.music);
			return g;
		});
		this.buses = [this.floor, this.crowd, this.music, this.hall];
		if (night.empty) {
			this.crowd.gain.value = 0;
			this.music.gain.value = 0;
			this.chant.gain.value = 0;
		}
	}

	// The way to the sides: into it what is in the middle, out of it the same
	// a little later, up on the left as much as down on the right.
	private apart(): GainNode | undefined {
		const ctx = this.ctx;
		if (
			typeof ctx.createDelay !== "function" ||
			typeof ctx.createChannelMerger !== "function" ||
			typeof ctx.createBiquadFilter !== "function"
		) {
			return undefined;
		}
		const into = ctx.createGain();
		// (Both ears' as one.)
		into.channelCount = 1;
		into.channelCountMode = "explicit";
		const later = ctx.createDelay(0.05);
		later.delayTime.value = WIDE_AFTER;
		const deep = ctx.createBiquadFilter();
		deep.type = "highpass";
		deep.frequency.value = WIDE_FROM;
		const turn = ctx.createBiquadFilter();
		turn.type = "allpass";
		turn.frequency.value = WIDE_TURN;
		const other = ctx.createGain();
		other.gain.value = -1;
		const both = ctx.createChannelMerger(2);
		into.connect(later);
		later.connect(deep);
		deep.connect(turn);
		turn.connect(both, 0, 0);
		turn.connect(other);
		other.connect(both, 0, 1);
		both.connect(this.out);
		return into;
	}
	private aside(from: AudioNode, much: number) {
		if (this.sides) {
			const g = this.ctx.createGain();
			g.gain.value = much;
			from.connect(g);
			g.connect(this.sides);
		}
	}

	// How loud this device has it (0 to 1).
	setVolume(v: number) {
		this.master.gain.setTargetAtTime(volumeGain(v), this.ctx.currentTime, 0.05);
	}

	// The sounds, once they are here: the crowd's layers ready (see
	// reels.ts) and the building's music (records.ts); the crowd's tone fitted
	// to its recordings (tone.ts); each sound's takes put in order of how
	// hard they sound.
	setBank(bank: Bank) {
		if (this.dead) {
			return;
		}
		this.bank = bank;
		if (this.echo && bank.echo) {
			this.echo.buffer = bank.echo;
		}
		const layerOf = (slot: Slot) => {
			const whole = bank.get(slot);
			const reel = bank.reels.get(slot);
			return whole?.[0]
				? { of: whole, loud: loudOf(whole[0]), layer: new WholeLayer(whole) }
				: reel
					? { of: [...reel.up], loud: reel.loud, layer: new ReelLayer(reel) }
					: undefined;
		};
		this.court.stopAll();
		this.court.setLayers([layerOf("court")?.layer]);
		const beds = BEDS.map((level) => layerOf(`bed${level}`));
		this.bedLoud = beds.map((b) => b?.loud);
		this.reels.stopAll();
		this.reels.setLayers(beds.map((b) => b?.layer));
		this.level = -1;
		for (const r of this.records) {
			r?.stop();
		}
		this.records = MUSIC_KINDS.map((kind, j) => {
			const takes = bank.get(kind);
			const of = takes?.[0] ? takes : bank.reels.get(kind);
			return of ? new Records(this.ctx, this.musicGains[j]!, of) : undefined;
		});
		const tone = crowdToneOf([
			...beds.flatMap((b) => b?.of ?? []),
			...[...SWELLS].flatMap((slot) => bank.get(slot) ?? []),
		]);
		this.tone.set(tone);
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
		// (Where each crowd's recording gets there, and how loud, read now -
		// not as the game goes.)
		this.turns.clear();
		for (const slot of SWELLS) {
			const reel = bank.reels.get(slot);
			if (reel) {
				this.turns.set(slot, new Takes(reel, 2));
			}
			for (const take of bank.get(slot) ?? []) {
				swellOf(take);
			}
		}
		for (const slot of VOICE_SLOTS) {
			const reel = bank.reels.get(slot);
			if (reel) {
				this.turns.set(slot, new Takes(reel, 1));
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
		nth = 0,
	) {
		const turn = this.turns.get(slot)?.get(nth);
		const takes = turn
			? [turn]
			: (this.byHard.get(slot) ?? this.bank?.get(slot));
		if (!takes || takes.length === 0) {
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
			takes[
				(Math.min(takes.length - 1, Math.floor(pick * takes.length)) + nth) %
					takes.length
			]!;
		src.buffer = take;
		// (Each a little different: a few percent in pitch and level.)
		src.playbackRate.value = rate * (0.96 + 0.08 * hash01(key, 2));
		const g = ctx.createGain();
		const swell = SWELLS.has(slot) ? swellOf(take) : undefined;
		g.gain.value =
			g0 *
			(0.88 + 0.24 * hash01(key, 3)) *
			(swell ? 10 ** ((SWELL_LOUD - swell.loud) / 20) : 1);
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
			send.connect(bus === this.floor ? this.floorEcho : this.echoIn);
		}
		const start = Math.max(ctx.currentTime, when);
		// (A crowd letting go: from just before it gets there.)
		const from = swell
			? Math.min(take.duration * 0.5, Math.max(0, swell.at - SWELL_LEAD))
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
		// (The whole building's: from both sides - see SWELL_PAN.)
		const turns = this.turns.get(h.slot);
		const sides =
			h.pan === 0 &&
			SWELLS.has(h.slot) &&
			(turns?.sides ?? this.bank?.get(h.slot)?.length ?? 0) > 1
				? 2
				: 1;
		for (let k = 0; k < sides; k++) {
			this.play(
				h.slot,
				base + h.after,
				h.gain,
				h.near,
				sides === 1 ? h.pan : k === 0 ? -SWELL_PAN : SWELL_PAN,
				h.echo,
				h.key,
				this.buses[h.bus as Bus]!,
				h.fine,
				h.rate,
				h.pace,
				h.lasts,
				h.hard,
				h.tone,
				k,
			);
		}
		turns?.turn();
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
		const w = bedMix(level, this.bedLoud, this.arena.loud);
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
	// `until` (see reels.ts).
	private bedsOn(when: number, until: number) {
		const wanted = this.bedWant.map((w) => when - w <= BED_HOLD);
		this.reels.run(wanted, when, until);
	}

	// The floor's microphones this far up (`mics`; `line`, those a man at the
	// line is under; `life`, how loud the ten of them are to them: see mics.ts). In an empty gym nobody has a hand on them.
	private micsTo(
		mics: number,
		line: number,
		life: number,
		when: number,
		ease: boolean,
	) {
		this.court.run([true], when, when + BED_AHEAD);
		const all = this.night.empty ? 1 : mics;
		const near = Math.max(all, line);
		if (
			ease &&
			Math.abs(all - this.micsSet) < 0.01 &&
			Math.abs(near - this.lineSet) < 0.01 &&
			Math.abs(life - this.lifeSet) < 0.03
		) {
			return;
		}
		this.micsSet = all;
		this.lineSet = near;
		this.lifeSet = life;
		const to = (g: GainNode, v: number) => {
			if (ease) {
				g.gain.setTargetAtTime(v, when, CROWD_EASE);
			} else {
				g.gain.linearRampToValueAtTime(v, when);
			}
		};
		to(this.life, (MIX.court ?? 0.35) * life * floorGain(all));
		to(this.hall, hallGain(all));
		to(this.up, floorGain(near));
		to(this.floorEcho, floorGain(near));
	}

	private musicTo(tune: MusicLevels, when: number, ease: boolean) {
		for (const [j, kind] of MUSIC_KINDS.entries()) {
			this.records[j]?.run(tune[kind] > TUNE_HEARD, when);
		}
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
					0.5) * tune[kind];
			if (ease) {
				g.setTargetAtTime(to, when, TUNE_EASE);
			} else {
				g.linearRampToValueAtTime(to, when);
			}
		}
	}

	// ONE FRAME'S SOUND, as the court worked it out (see score.ts).
	hear(sc: SoundScore) {
		// (THE SOUND CLOCK STOOD STILL - no tap yet, a call, the phone locked:
		// nothing put on it. It would all wait there, every whistle and basket
		// since, and be heard at once when it is started.)
		if (this.dead || !this.bank || !this.clock.moves(this.ctx)) {
			return;
		}
		const now = this.ctx.currentTime;
		// The crowd and the music as the moment has them, whatever else.
		this.crowdTo(sc.level, now, true);
		this.bedsOn(now, now + BED_AHEAD);
		this.micsTo(sc.mics, sc.line, sc.life, now, true);
		this.musicTo(sc.tune, now, true);
		if (sc.held) {
			this.out.gain.setTargetAtTime(sc.on ? 1 : 0, now, 0.1);
			return;
		}
		this.out.gain.setTargetAtTime(1, now, 0.15);
		// (Sent a little early by however long the device takes to get it
		// out - a Bluetooth earbud's wait, say - so it lands with its
		// picture: and looked for that much further ahead, by the court.)
		const late = Math.min(
			LATE_MOST,
			(this.ctx as Partial<AudioContext>).outputLatency || 0,
		);
		if (Math.abs(late - this.late) > LATE_STEP) {
			this.late = late;
			this.onLate?.(late * 1000);
		}
		const base = now - this.late;
		for (let i = 0; i < sc.n; i++) {
			this.heard(sc.heard[i]!, base);
		}
	}

	// A FILM'S SOUND (see film tooling and score.ts film): onto a sound
	// clock starting at 0, for an OfflineAudioContext to render (all of the
	// crowd here first: see allIn).
	async allIn() {
		await Promise.all([
			this.reels.all(),
			this.court.all(),
			...[...this.turns.values(), ...this.records].map((r) => r?.all()),
		]);
	}
	hearAll(film: SoundFilm) {
		if (!this.bank) {
			return;
		}
		this.filming = true;
		this.out.gain.setValueAtTime(1, 0);
		for (const { when, level, mics, line, life, tune } of film.levels) {
			this.crowdTo(level, when, false);
			this.bedsOn(when, when + BED_AHEAD);
			this.micsTo(mics, line, life, when, false);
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
		const { master, desk, echo, echoIn, reels, court, tone, floorMics } = this;
		const records = this.records;
		setTimeout(() => {
			reels.stopAll();
			court.stopAll();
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
			for (const r of records) {
				r?.stop();
			}
			echoIn.disconnect();
			echo?.disconnect();
			floorMics?.disconnect();
			master.disconnect();
			desk?.disconnect();
		}, 300);
	}
}

// The whole game this much louder than its sounds as mixed (MIX): about a
// TV game's level, the desk keeping the loudest moments in. (A slider's
// half way is about half as loud to the ear.)
const LOUDNESS = 2.2;
const volumeGain = (v: number) => {
	const u = Math.min(1, Math.max(0, v));
	return LOUDNESS * u * u;
};
