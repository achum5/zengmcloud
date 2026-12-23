import { type ArenaSound, arenaSoundOf } from "./arena.ts";
import type { CueKind } from "./cues.ts";
import { holdSize } from "../held.ts";
import type { ReactionKind } from "./crowd.ts";
import { fileBytes, keepOnly } from "./files.ts";
import type { MusicKind } from "./music.ts";

// THE SOUNDS THEMSELVES: real recordings, a few takes of each so nothing
// repeats exactly - every one free to use (CC0), from Freesound, kept in
// public/audio/game (where each came from: its SOURCES.md). A sound with
// none is not heard.

export type BedLevel = 0 | 1 | 2 | 3;
export type Slot =
	| CueKind
	| "whistleLong"
	// The scorer's horn: a short blast of the period's (a timeout, a sub).
	| "hornShort"
	// Life on the floor: the ten of them talking, the benches and the coaches
	// shouting, their feet (see mics.ts).
	| "court"
	// A foot put down on his run (see cues.ts stepsIn).
	| "step"
	// The crowd's sound at four levels: a murmur, into it, loud, the
	// building shaking (see engine.ts).
	| `bed${BedLevel}`
	| ReactionKind
	// The building's music (see music.ts).
	| MusicKind
	// The old barns' organ, played through a break, under a possession and
	// for the defense (see the eras below); and the organist's riff into a
	// long dead ball, then and now.
	| "organ"
	| "organOffense"
	| "organDefense"
	| "organSting";

// A SOUND WITH MORE OF IT THAN IS HELD AT ONCE: `n` files, tens of KB each,
// fetched as they come up and kept on the device (files.ts), and only what
// is about to be heard decoded, a few seconds of it, by `load`. A layer of the
// crowd's, minutes of a real arena's cut in pieces heard one after another
// (reels.ts), each as loud as the next (`loud`: dB of its mean power); the
// takes of a cheer (takes.ts); the records of one of the sound system's
// uses (records.ts), each going round over so long (`loops`, s). From the
// `first` on - another each game - those of them wanted at once here
// already (`up`) - till whoever plays them takes them for its own, so that one
// heard and done with is let go of.
export type Reel = {
	n: number;
	loud: number;
	loops?: readonly number[];
	first: number;
	// Which of them this building has (all, unsaid), what pitch it plays them
	// at, and what order they come in (see arena.ts and order.ts).
	own?: readonly number[];
	pitch?: number;
	seed?: number;
	// One ear's worth a file, a different one heard in each (see reels.ts
	// earsOf): an even number of them.
	ears?: boolean;
	up: AudioBuffer[];
	load: (k: number) => Promise<AudioBuffer | undefined>;
};

// Every sound's takes, and what is in pieces - and how the building rings.
export class Bank extends Map<Slot, AudioBuffer[]> {
	readonly reels = new Map<Slot, Reel>();
	echo: AudioBuffer | undefined;
}

// HOW A BUILDING RINGS: what comes back of a clap on its floor to the
// microphones beside it. From an NBA arena, next to nothing for the first
// tenth of a second - its walls are that far off, and what comes back sooner
// says a small room, however long it rolls on after - then a wash of it from
// all round, low, for a second and a half; from an old barn, smaller and harder, sooner
// and shorter (see tools/court3d-sound/echo/mkhall.py). A small gym's is worked
// out from its shape - ten thousands of rays let go on the floor, off the wood,
// the walls, the roof (arena.py beside it) - and comes straight back, eight dB
// louder. Each file cut to its own peak: `gain`, how loud it is (the arena's as
// loud out as in).
export type Building = "arena" | "hall" | "gym";
const ECHOES: Record<Building, { file: string; gain: number }> = {
	arena: { file: "echo-arena", gain: 0.0426 },
	hall: { file: "echo-hall", gain: 0.0446 },
	gym: { file: "echo-gym", gain: 0.1972 },
};
// By how many it holds (unsaid: an arena, or in the organ's day a hall).
const GYM_MOST = 9500;
const HALL_MOST = 14500;
export const buildingOf = (
	capacity: number | undefined,
	era: SoundEra,
): Building =>
	capacity !== undefined && capacity > 0 && capacity <= GYM_MOST
		? "gym"
		: era === "organ" ||
			  (capacity !== undefined && capacity > 0 && capacity <= HALL_MOST)
			? "hall"
			: "arena";
// (An mp3 may start with a few hundredths of nothing: from its first knock,
// so the echo never comes late.)
const ECHO_FROM = 0.1;
// (How far one dies away over its file, dB.)
const RING_DB = 60;
const echoOf = async (
	ctx: BaseAudioContext,
	building: Building,
	ring: number,
): Promise<AudioBuffer | undefined> => {
	const { file, gain } = ECHOES[building];
	try {
		// (At the device's own rate: what it is played through goes by that.)
		const buf = await ctx.decodeAudioData(await fileBytes(one(file)[0]!));
		const chans = Array.from({ length: buf.numberOfChannels }, (_, c) =>
			buf.getChannelData(c),
		);
		let most = 0;
		for (const x of chans) {
			for (const v of x) {
				most = Math.max(most, Math.abs(v));
			}
		}
		let from = 0;
		while (
			from < buf.length &&
			chans.every((x) => Math.abs(x[from]!) < ECHO_FROM * most)
		) {
			from++;
		}
		const out = ctx.createBuffer(
			chans.length,
			Math.max(1, buf.length - from),
			buf.sampleRate,
		);
		// (A building that rings shorter: dying away that much sooner, no
		// quieter at first.)
		const secs = out.length / buf.sampleRate;
		const sooner =
			(RING_DB / secs) * (1 / ring - 1) * (Math.LN10 / 20 / buf.sampleRate);
		for (const [c, x] of chans.entries()) {
			const y = x.slice(from);
			for (let i = 0; i < y.length; i++) {
				y[i]! *= gain * Math.exp(-sooner * i);
			}
			out.copyToChannel(y, c);
		}
		return out;
	} catch {
		return undefined;
	}
};

// The recordings chosen for each sound: its takes (paths under public/),
// and for one that goes round and round, how long it runs before it comes
// round (s). A loop's file runs on LOOP_JOIN past that - what came next
// where it was cut - and that is faded in under its start, so it comes
// round with no seam (an mp3 starts and ends with a few ms of nothing, so a
// plain loop of one would tick). Or files only some of which are held at
// once (see Reel): `up` of them from the start. Or the same recordings as another sound's (a sound pack's for that one too,
// unless it has its own: see loadBank).
export type Sound =
	| { files: string[]; loop?: number }
	| {
			reel: string[];
			up: number;
			loud: number;
			loops?: number[];
			ears?: boolean;
	  }
	| { like: Slot };
const DIR = "/audio/game/";
// (Bumped when a file of the same name is cut again.)
const V = 9;
const takes = (name: string, n: number): string[] =>
	Array.from({ length: n }, (_, k) => `${DIR}${name}-${k}.mp3?v=${V}`);
const one = (name: string): string[] => [`${DIR}${name}.mp3?v=${V}`];
// (Every piece of the crowd's is cut to this loudness.)
const REEL_LOUD = -20.3;
// (The first of each ear's: see Reel.)
const reel = (name: string, n: number): Sound => ({
	reel: takes(name, n),
	up: 2,
	loud: REEL_LOUD,
	ears: true,
});
// (A cheer's: two at once, one from either side - see engine.ts SWELL_PAN.)
const swell = (name: string, n: number): Sound => ({
	reel: takes(name, n),
	up: 2,
	loud: REEL_LOUD,
});
// (A voice's: as many ready as may come close together.)
// (How many there are of each.)
const SHOUTS = 14;
const CALLS = 11;
const YELLS = 5;
const BENCHES = 4;
const voices = (name: string, n: number, up: number): Sound => ({
	reel: takes(name, n),
	up,
	loud: REEL_LOUD,
});
// (Cut to whole bars, each as loud as the next to the ear - and running on
// into its own start again: see records.ts.)
const RECORD_LOUD = -20;
const records = (name: string, loops: number[]): Sound => ({
	reel: takes(name, loops.length),
	up: 0,
	loud: RECORD_LOUD,
	loops,
});
export const SOUNDS: Partial<Record<Slot, Sound>> = {
	// A man's dribble, in a big gym; the loose ball's hops the same.
	dribble: { files: takes("dribble", 8) },
	floor: { like: "dribble" },
	// Sneakers on a wood floor, out of real games' own: chirps, up where a
	// broadcast has them (5 to 8 kHz), nothing of the room they were in.
	squeak: { files: takes("squeak", 14) },
	catch: { files: takes("catch", 5) },
	block: { files: takes("block", 3) },
	// His feet: a rubber sole on a wood floor; both of them, and all of him,
	// coming down out of the air.
	step: { files: takes("step", 6) },
	land: { files: takes("land", 3) },
	// Chest on chest, a shoulder into a screen; a man onto the wood.
	body: { files: takes("body", 4) },
	fall: { files: takes("fall", 3) },
	// Palm on palm; a bench's folding chair up off the wood, and set down on it.
	slap: { files: takes("slap", 5) },
	chair: { files: takes("chair", 3) },
	// The iron let go of, sprung back up.
	spring: { files: takes("spring", 2) },
	// Only the net: its cords whipped up and through (no thump of a ball).
	swish: { files: takes("swish", 6) },
	// A ball off a real rim, the hoop's own ring under it.
	rim: { files: takes("rim", 6) },
	// A slam: the iron pulled down and let go, the stanchion shaken and the
	// glass with it, the net snapped through.
	dunk: { files: takes("dunk", 3) },
	glass: { files: takes("glass", 5) },
	// An official's whistle - three pitches at once, some of them blown in
	// quick bursts, as an NBA game's are; a long blast for a foul.
	whistle: { files: takes("whistle", 4) },
	whistleLong: { files: takes("whistleLong", 4) },
	// A real game horn: the period's in full, a short blast of it for the
	// scorer (a timeout, a sub) and the shot clock.
	horn: { files: takes("horn", 1) },
	hornShort: { files: takes("hornShort", 1) },
	buzzer: { files: takes("buzzer", 1) },
	// Voices off the floor and the benches, real ones out of real games (see
	// voices.ts): never the same one twice running.
	shout: voices("shout", SHOUTS, 4),
	call: voices("call", CALLS, 2),
	yell: voices("yell", YELLS, 1),
	bench: voices("bench", BENCHES, 1),
	// The crowd at three levels: sat watching, into it, up and roaring
	// (Madison Square Garden, TD Garden and others). A sound pack may have a
	// fourth, the building shaking.
	bed0: reel("bed0", 24),
	bed1: reel("bed1", 20),
	bed2: reel("bed2", 12),
	cheer: swell("cheer", 11),
	roar: swell("roar", 14),
	groan: swell("groan", 6),
	ooh: swell("ooh", 6),
	boo: swell("boo", 5),
	applause: swell("applause", 3),
	// A few fans near a microphone, not the building: the road team's, up at
	// its baskets, and one pocket or another of the home crowd's.
	fans: { ...swell("fans", 6), up: 1 } as Sound,
	// The building's music: a timeout's, a dead ball's, the beat under the
	// home team's possession, and the defense's - "DE-FENSE" with the drums,
	// with the organ, the stomps and the claps.
	musicBreak: records(
		"musicBreak",
		[21.33333, 21.33333, 23.27273, 19.2, 20.57143],
	),
	musicDead: records(
		"musicDead",
		[12, 9.6, 11.16279, 14.43609, 7.38462, 9.14286],
	),
	musicOffense: records(
		"musicOffense",
		[
			9.41176, 10.66667, 8.80734, 10.66667, 9.23077, 11.42857, 10, 11.70732,
			9.6, 9.86301, 8.27586, 11.42857,
		],
	),
	musicDefense: records(
		"musicDefense",
		[13.15068, 8, 11.16279, 9.6, 12, 10.43478, 9.375, 8.27586, 12],
	),
	// The hit after a big home basket: an air horn, a train's, the band, the
	// guitars, the organ running up (each over well before it would come
	// round again).
	musicSting: records("musicSting", [3.5, 3.3, 3.7, 3.3, 3.1, 3.3, 3.3]),
	// The crowd's own: over and over, as they get going.
	chantMvp: records("chantMvp", [10.32, 10.32]),
	chantAir: records("chantAir", [10.4]),
	chantDefense: records("chantDefense", [10.43478]),
	organ: { files: one("organ"), loop: 11.5 },
	organOffense: records("organOffense", [15.48387]),
	organDefense: records("organDefense", [13.71429]),
	organSting: { files: takes("organSting", 2) },
};
const LOOP_JOIN = 0.5;

// THE BUILDING'S MUSIC BY ERA: an organist in the old barns - into the
// eighties, the same seasons as their arenas - and the sound system's
// music since. (An old barn with no organ chosen: no music at all, never
// the sound system's.)
export type SoundEra = "organ" | "system";
export const ORGAN_LAST = 1989;
export const soundEraOf = (season: number | undefined): SoundEra =>
	season !== undefined && Number.isFinite(season) && season <= ORGAN_LAST
		? "organ"
		: "system";

// Every sound, and the name a sound pack gives its recordings (see
// pack.ts).
export const SLOTS: Slot[] = [
	"dribble",
	"floor",
	"squeak",
	"catch",
	"swish",
	"rim",
	"glass",
	"dunk",
	"block",
	"step",
	"land",
	"body",
	"fall",
	"slap",
	"chair",
	"spring",
	"whistle",
	"whistleLong",
	"horn",
	"hornShort",
	"buzzer",
	"court",
	"shout",
	"call",
	"yell",
	"bench",
	"bed0",
	"bed1",
	"bed2",
	"bed3",
	"cheer",
	"roar",
	"groan",
	"ooh",
	"boo",
	"applause",
	"fans",
	"musicBreak",
	"musicDead",
	"musicOffense",
	"musicDefense",
	"musicSting",
	"chantMvp",
	"chantAir",
	"chantDefense",
	"organ",
	"organOffense",
	"organDefense",
	"organSting",
];
// Only for one era.
const ERA_ONLY: Partial<Record<Slot, SoundEra>> = {
	musicBreak: "system",
	musicDead: "system",
	musicOffense: "system",
	musicDefense: "system",
	musicSting: "system",
	organ: "organ",
	organOffense: "organ",
	organDefense: "organ",
};
// What the organ has where the sound system has its music (see loadBank).
const ORGANS: [Slot, Slot][] = [
	["organ", "musicBreak"],
	["organOffense", "musicOffense"],
	["organDefense", "musicDefense"],
];

// DECODED AT THE RATE EACH WAS CUT AT, not the device's (a second of
// sound at its own rate is about 190 KB): the floor's sounds, short and
// sharp, at 32 kHz; the crowd, the music and the voices at 24 kHz.
const FLOOR_RATE = 32000;
const CROWD_RATE = 24000;
export const VOICE_SLOTS = new Set<Slot>(["shout", "call", "yell", "bench"]);
const CROWD_SLOTS = new Set<Slot>([
	"cheer",
	"roar",
	"groan",
	"ooh",
	"boo",
	"applause",
	"fans",
]);
export const rateOf = (slot: Slot): number =>
	slot.startsWith("bed") ||
	slot === "court" ||
	slot.startsWith("music") ||
	slot.startsWith("chant") ||
	slot.startsWith("organ") ||
	CROWD_SLOTS.has(slot) ||
	VOICE_SLOTS.has(slot)
		? CROWD_RATE
		: FLOOR_RATE;

// THE CROWD LETTING GO (a cheer, a roar, an ooh...): where in its
// recording the crowd gets there, and how loud a crowd's layer is - both
// read off the recording itself, the site's or a sound pack's, once (see
// engine.ts).
export const SWELLS = new Set<Slot>([
	"cheer",
	"roar",
	"groan",
	"ooh",
	"boo",
	"applause",
	"fans",
]);
// (Read off every few samples: a crowd's noise tells its loudness as well
// from them as from all of them.)
const LOUD_EVERY = 4;
// (Its loudness over a tenth of a second - four fortieths - every fortieth.)
const ONSET_HOP = 0.025;
const ONSET_HOPS = 4;
type Swell = { at: number; loud: number };
const swells = new WeakMap<AudioBuffer, Swell>();
// When it is at full voice (s): first within 6 dB of its loudest - and how
// loud that is (dB of its power then). (Once a recording, when it comes in:
// see engine.ts setBank.)
export const swellOf = (buf: AudioBuffer): Swell => {
	let s = swells.get(buf);
	if (s === undefined) {
		const x = buf.getChannelData(0);
		const hop = Math.max(1, Math.round(ONSET_HOP * buf.sampleRate));
		const hops = Math.floor(x.length / hop);
		const each = new Float64Array(hops);
		for (let k = 0; k < hops; k++) {
			let e = 0;
			for (let i = k * hop; i < (k + 1) * hop; i += LOUD_EVERY) {
				e += x[i]! * x[i]!;
			}
			each[k] = e;
		}
		const win = (k: number) => {
			let e = 0;
			for (let j = k; j < k + ONSET_HOPS; j++) {
				e += each[j]!;
			}
			return e;
		};
		let most = 0;
		for (let k = 0; k + ONSET_HOPS <= hops; k++) {
			most = Math.max(most, win(k));
		}
		let at = 0;
		for (let k = 0; k + ONSET_HOPS <= hops; k++) {
			if (win(k) >= most / 4) {
				at = (k * hop) / buf.sampleRate;
				break;
			}
		}
		const read = ONSET_HOPS * Math.ceil(hop / LOUD_EVERY);
		s = { at, loud: 10 * Math.log10(Math.max(1e-12, most / read)) };
		swells.set(buf, s);
	}
	return s;
};
const louds = new WeakMap<AudioBuffer, number>();
// How loud all of it is (dB of its mean power).
export const loudOf = (buf: AudioBuffer): number => {
	let q = louds.get(buf);
	if (q === undefined) {
		const x = buf.getChannelData(0);
		let e = 0;
		let n = 0;
		for (let i = 0; i < x.length; i += LOUD_EVERY) {
			e += x[i]! * x[i]!;
			n++;
		}
		q = 10 * Math.log10(Math.max(1e-12, e / Math.max(1, n)));
		louds.set(buf, q);
	}
	return q;
};

// Whose recordings a sound plays (its own, or the one it is like).
export const sourceOf = (slot: Slot): Slot => {
	const sound = SOUNDS[slot];
	return sound && "like" in sound ? sound.like : slot;
};
// One that goes round and round (the crowd's layers, the music).
export const loopsRound = (slot: Slot): boolean => {
	const sound = SOUNDS[sourceOf(slot)];
	return (
		slot.startsWith("bed") ||
		slot === "court" ||
		(!!sound &&
			(("loop" in sound && sound.loop !== undefined) ||
				("loops" in sound && sound.loops !== undefined)))
	);
};
// NO LONGER THAN THIS HELD (s): a sound pack's recording past it is cut
// there - a loop's at this and its join (all of the site's own are well
// under).
export const LOOP_LONGEST = 45;
export const TAKE_LONGEST = 10;
export const longestOf = (slot: Slot): number =>
	loopsRound(slot) ? LOOP_LONGEST + LOOP_JOIN : TAKE_LONGEST;

// What the bank holds (bytes), for the 3D log: with, of what isn't held
// whole, the piece of the crowd playing and of the floor's (their next ones are
// here already) and a record on. (Before it is played: see Reel.)
export const bankBytes = (bank: Bank): number => {
	const seen = new Set<AudioBuffer>();
	let n = 0;
	const reels = [...bank.reels.values()];
	for (const on of bank.reels.get("bed0")?.up ?? []) {
		n += on.length * on.numberOfChannels * 4;
	}
	n +=
		Math.max(0, ...reels.flatMap((r) => r.loops ?? [])) *
		rateOf("musicBreak") *
		4;
	for (const bufs of [
		...bank.values(),
		...reels.map((r) => r.up),
		bank.echo ? [bank.echo] : [],
	]) {
		for (const b of bufs) {
			if (!seen.has(b)) {
				seen.add(b);
				n += b.length * b.numberOfChannels * 4;
			}
		}
	}
	return n;
};

let decoder: OfflineAudioContext | undefined;
const decoderAt = (rate: number): OfflineAudioContext | undefined => {
	if (typeof OfflineAudioContext === "undefined") {
		return undefined;
	}
	if (!decoder || decoder.sampleRate !== rate) {
		try {
			decoder = new OfflineAudioContext(1, 1, rate);
		} catch {
			return undefined;
		}
	}
	return decoder;
};

// A recording's bytes as sound, at its slot's rate (see rateOf) - or the
// device's, from `ctx`, where that can't be had.
export const decodeBytes = async (
	data: ArrayBuffer,
	slot: Slot,
	ctx?: BaseAudioContext,
): Promise<AudioBuffer> => {
	const rate = rateOf(slot);
	const low = !ctx || rate < ctx.sampleRate ? decoderAt(rate) : undefined;
	if (low) {
		try {
			// (It takes the bytes for itself: a copy, in case it can't.)
			return await low.decodeAudioData(ctx ? data.slice(0) : data);
		} catch (error) {
			if (!ctx) {
				throw error;
			}
		}
	}
	if (!ctx) {
		throw new Error("No sound here");
	}
	return ctx.decodeAudioData(data);
};

// ONE CHANNEL, NO LONGER THAN `most` (s): every sound is put in its place
// by the engine (see placeOf), so a pair of channels would only be twice
// the held; one cut short dies away over its last moment, not with a click.
// Nor (`fade`: one heard once through) any of the silence round it. After it:
// what is never again within QUIET of its loudest isn't held. Before it: an
// mp3 starts with up to 46 ms of nothing, which some devices' decoders take off
// and some don't (WebKit's on Linux, Apple's before iOS 15) - left on, every
// bounce comes that much after its ball. So each starts where it is first
// within BEFORE of its loudest, whatever decoded it.
const FADE_CUT = 0.03;
const QUIET = 10 ** (-50 / 20);
const BEFORE = 10 ** (-40 / 20);
const heardIn = (buf: AudioBuffer): [number, number] => {
	const chans = Array.from({ length: buf.numberOfChannels }, (_, c) =>
		buf.getChannelData(c),
	);
	let most = 0;
	for (const x of chans) {
		for (let i = 0; i < x.length; i++) {
			most = Math.max(most, Math.abs(x[i]!));
		}
	}
	let end = buf.length;
	while (end > 1 && chans.every((x) => Math.abs(x[end - 1]!) < QUIET * most)) {
		end--;
	}
	let from = 0;
	while (
		from < end - 1 &&
		chans.every((x) => Math.abs(x[from]!) < BEFORE * most)
	) {
		from++;
	}
	return [
		from,
		Math.min(buf.length, end + Math.round(FADE_CUT * buf.sampleRate)),
	];
};
export const fitted = (
	ctx: BaseAudioContext,
	buf: AudioBuffer,
	most: number,
	fade: boolean,
): AudioBuffer => {
	const sr = buf.sampleRate;
	const [from, till] = fade ? heardIn(buf) : [0, buf.length];
	const len = Math.min(till - from, Math.round(most * sr));
	if (buf.numberOfChannels === 1 && len === buf.length) {
		return buf;
	}
	const y = new Float32Array(len);
	const chans = buf.numberOfChannels;
	for (let c = 0; c < chans; c++) {
		const x = buf.getChannelData(c);
		for (let i = 0; i < len; i++) {
			y[i] = y[i]! + x[from + i]! / chans;
		}
	}
	if (fade && from + len < buf.length) {
		const n = Math.min(len, Math.round(FADE_CUT * sr));
		for (let i = 0; i < n; i++) {
			y[len - 1 - i] = y[len - 1 - i]! * (i / n);
		}
	}
	const out = ctx.createBuffer(1, len, sr);
	out.copyToChannel(y, 0);
	return out;
};

// A loop's file cut down to `secs`, what ran on past that faded in under
// its start (see SOUNDS) - so the end runs straight on into the start.
export const joined = (
	ctx: BaseAudioContext,
	buf: AudioBuffer,
	secs: number,
): AudioBuffer => {
	const sr = buf.sampleRate;
	const n = Math.round(LOOP_JOIN * sr);
	const len = Math.round(secs * sr);
	if (len <= n || len + n > buf.length) {
		return buf;
	}
	const out = ctx.createBuffer(buf.numberOfChannels, len, sr);
	for (let c = 0; c < buf.numberOfChannels; c++) {
		const x = buf.getChannelData(c);
		const y = x.slice(0, len);
		for (let i = 0; i < n; i++) {
			const u = i / n;
			y[i] = x[i]! * Math.sqrt(u) + x[len + i]! * Math.sqrt(1 - u);
		}
		out.copyToChannel(y, c);
	}
	return out;
};

// A loop from a recording of no set length (a sound pack's): all of it,
// what ran on past its last LOOP_JOIN faded in under its start.
export const joinedWhole = (
	ctx: BaseAudioContext,
	buf: AudioBuffer,
): AudioBuffer =>
	joined(
		ctx,
		buf,
		(buf.length - Math.round(LOOP_JOIN * buf.sampleRate)) / buf.sampleRate,
	);

// WHERE A TAKE COMES FROM: the site's file (its path), or a sound pack's
// recording (its bytes: see pack.ts).
type Source = string | ArrayBuffer;
const decode = async (
	ctx: BaseAudioContext,
	src: Source,
	slot: Slot,
	loop: number | "whole" | undefined,
): Promise<AudioBuffer> => {
	const data = typeof src === "string" ? await fileBytes(src) : src;
	const buf = fitted(
		ctx,
		await decodeBytes(data, slot, ctx),
		longestOf(slot),
		loop === undefined,
	);
	if (loop === "whole") {
		return joinedWhole(ctx, buf);
	}
	return loop !== undefined ? joined(ctx, buf, loop) : buf;
};

// (Kept while a game is up - shared by the sounds that use the same
// recording - and let go with it: see forgetBank.)
const decoded = new Map<string, Promise<AudioBuffer | undefined>>();
// The game gone: nothing of it held on a phone that has little to spare
// (fetched again from the browser's own cache, and decoded, next game).
export const forgetBank = () => {
	decoded.clear();
	decoder = undefined;
};
const decodeKept = (
	ctx: BaseAudioContext,
	key: string,
	src: Source,
	slot: Slot,
	loop: number | "whole" | undefined,
): Promise<AudioBuffer | undefined> => {
	let p = decoded.get(key);
	if (!p) {
		p = decode(ctx, src, slot, loop).catch(() => {
			// (Asked for again next game.)
			decoded.delete(key);
			return undefined;
		});
		decoded.set(key, p);
	}
	return p;
};

// A sound only some of which is held at once (see Reel), from `start` (0 to
// 1) of the way through its files on. Left out if what it starts with can't
// be had.
const reelOf = async (
	ctx: BaseAudioContext,
	slot: Slot,
	{
		reel: files,
		up: held,
		loud,
		loops,
		ears,
	}: Extract<Sound, { reel: string[] }>,
	start: number,
	arena: ArenaSound,
): Promise<Reel | undefined> => {
	const load = async (k: number): Promise<AudioBuffer | undefined> => {
		try {
			return await decodeBytes(await fileBytes(files[k]!), slot, ctx);
		} catch {
			// (Asked for again when it next comes up.)
			return undefined;
		}
	};
	const n = files.length;
	const own = arena.own(slot, n);
	const of = own ?? files.map((_, k) => k);
	const from = Math.min(of.length - 1, Math.floor(start * of.length));
	const up: AudioBuffer[] = [];
	for (const buf of await Promise.all(
		Array.from({ length: Math.min(of.length, held) }, (_, k) =>
			load(of[(from + k) % of.length]!),
		),
	)) {
		if (!buf) {
			return undefined;
		}
		up.push(buf);
	}
	return {
		n,
		loud,
		loops,
		...(ears ? { ears } : {}),
		first: of[from]!,
		own,
		...(loops && !slot.startsWith("chant") ? { pitch: arena.pitch } : {}),
		seed: Math.floor(start * 0x3fffffff),
		up,
		load,
	};
};

const heard = (bufs: (AudioBuffer | undefined)[]): AudioBuffer[] =>
	bufs.filter((b): b is AudioBuffer => !!b);

// A SOUND PACK, as this device keeps it (see pack.ts): the recordings it
// has for each sound, takes in order. `id` tells one pack from the next.
export type PackTakes = { id: number; takes: Map<Slot, ArrayBuffer[]> };

// Everything, for a device that has turned sound on, for the night's era
// (one that won't come is left out: not heard). A sound pack's recordings
// for a sound in place of the site's - for one like another (see SOUNDS),
// its own or else the other's - and the site's for all it hasn't. In an
// old barn the organ is its music: its loop through a break, under a
// possession and for the defense, and its riff into a long dead ball (see
// music.ts). `start` (0 to 1): how far into what is in pieces the game
// starts - each game somewhere else.
export const loadBank = async (
	ctx: BaseAudioContext,
	era: SoundEra = "system",
	pack?: PackTakes,
	start = Math.random(),
	building: Building = buildingOf(undefined, era),
	arena: ArenaSound = arenaSoundOf(undefined),
): Promise<Bank> => {
	const bank = new Bank();
	const echo = echoOf(ctx, building, arena.ring);
	const slots = SLOTS.filter((slot) => (ERA_ONLY[slot] ?? era) === era);
	await Promise.all(
		slots.map(async (slot) => {
			const from = sourceOf(slot);
			const own = pack?.takes.get(slot);
			const packed = own ?? pack?.takes.get(from);
			let bufs: AudioBuffer[] = [];
			if (pack && packed) {
				const whose = own ? slot : from;
				const loop = loopsRound(slot) ? "whole" : undefined;
				bufs = heard(
					await Promise.all(
						packed.map((data, k) =>
							decodeKept(
								ctx,
								`pack:${pack.id}:${whose}:${k}`,
								data,
								slot,
								loop,
							),
						),
					),
				);
			}
			// (The site's, for one the pack hasn't - or has none of that would
			// play here.)
			const sound = SOUNDS[from];
			if (bufs.length === 0 && sound && "reel" in sound) {
				const r = await reelOf(ctx, slot, sound, start, arena);
				if (r) {
					bank.reels.set(slot, r);
				}
			} else if (bufs.length === 0 && sound && "files" in sound) {
				bufs = heard(
					await Promise.all(
						sound.files.map((u) => decodeKept(ctx, u, u, slot, sound.loop)),
					),
				);
			}
			if (bufs.length > 0) {
				bank.set(slot, bufs);
			}
		}),
	);
	bank.echo = await echo;
	if (era === "organ") {
		for (const [organ, music] of ORGANS) {
			const takes = bank.get(organ);
			const reel = bank.reels.get(organ);
			if (takes) {
				bank.set(music, takes);
			} else if (reel) {
				bank.reels.set(music, reel);
			}
			bank.reels.delete(organ);
		}
	}
	void keepOnly([
		...Object.values(SOUNDS).flatMap((s) =>
			"reel" in s ? s.reel : "files" in s ? s.files : [],
		),
		...Object.values(ECHOES).flatMap(({ file }) => one(file)),
	]).catch(() => {
		// (Only the room they take.)
	});
	// (Counted while it is held: see held.ts.)
	holdSize("sound", bank, bankBytes(bank));
	return bank;
};
