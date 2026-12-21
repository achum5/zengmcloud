import type { CueKind } from "./cues.ts";
import { holdSize } from "../held.ts";
import type { ReactionKind } from "./crowd.ts";
import type { MusicKind } from "./music.ts";

// THE SOUNDS THEMSELVES: real recordings, a few takes of each so nothing
// repeats exactly - every one free to use (CC0), from Freesound, kept in
// public/audio/game (where each came from: its SOURCES.md). A sound with
// none is not heard: a slam is the iron, the net and the glass together
// (see engine.ts's LAYERS).

export type BedLevel = 0 | 1 | 2 | 3;
export type Slot =
	| CueKind
	| "whistleLong"
	// The scorer's horn: a short blast of the period's (a timeout, a sub).
	| "hornShort"
	// The crowd's sound at four levels: a murmur, into it, loud, the
	// building shaking (see engine.ts).
	| `bed${BedLevel}`
	| ReactionKind
	// The building's music (see music.ts).
	| MusicKind
	// The old barns' organ, played through a break (see the eras below); and
	// the organist's riff into a long dead ball, then and now.
	| "organ"
	| "organSting";

export type Bank = Map<Slot, AudioBuffer[]>;

// The recordings chosen for each sound: its takes (paths under public/),
// and for one that goes round and round, how long it runs before it comes
// round (s). A loop's file runs on LOOP_JOIN past that - what came next
// where it was cut - and that is faded in under its start, so it comes
// round with no seam (an mp3 starts and ends with a few ms of nothing, so a
// plain loop of one would tick). Or the same recordings as another sound's
// (a sound pack's for that one too, unless it has its own: see loadBank).
export type Sound = { files: string[]; loop?: number } | { like: Slot };
const DIR = "/audio/game/";
// (Bumped when a file of the same name is cut again.)
const V = 2;
const takes = (name: string, n: number): string[] =>
	Array.from({ length: n }, (_, k) => `${DIR}${name}-${k}.mp3?v=${V}`);
const one = (name: string): string[] => [`${DIR}${name}.mp3?v=${V}`];
export const SOUNDS: Partial<Record<Slot, Sound>> = {
	// A man's dribble, in a big gym; the loose ball's hops the same.
	dribble: { files: takes("dribble", 6) },
	floor: { like: "dribble" },
	// Sneakers on a wood floor: the sole planting, then sliding - one
	// steady pitch, the slip pulses' (pitched to the same one: each man's
	// own is the engine's, see score.ts soleOf), as long as it slides.
	squeak: { files: takes("squeak", 8) },
	catch: { files: takes("catch", 5) },
	block: { files: takes("block", 3) },
	swish: { files: takes("swish", 5) },
	rim: { files: takes("rim", 5) },
	glass: { files: takes("glass", 5) },
	// An official's whistle in a gym (two of them); a long blast for a foul.
	whistle: { files: takes("whistle", 2) },
	whistleLong: { files: takes("whistleLong", 1) },
	// A real game horn: the period's in full, a short blast of it for the
	// scorer (a timeout, a sub) and the shot clock.
	horn: { files: takes("horn", 1) },
	hornShort: { files: takes("hornShort", 1) },
	buzzer: { files: takes("buzzer", 1) },
	// The crowd at four levels (TD Garden, then a big crowd roaring).
	bed0: { files: one("bed0"), loop: 10 },
	bed1: { files: one("bed1"), loop: 10 },
	bed2: { files: one("bed2"), loop: 10 },
	bed3: { files: one("bed3"), loop: 10 },
	cheer: { files: takes("cheer", 3) },
	roar: { files: takes("roar", 2) },
	groan: { files: takes("groan", 2) },
	ooh: { files: takes("ooh", 3) },
	boo: { files: takes("boo", 2) },
	applause: { files: takes("applause", 1) },
	// The building's music: a timeout's, a dead ball's, the defense's beat.
	musicBreak: { files: one("musicBreak"), loop: 21.333 },
	musicDead: { files: one("musicDead"), loop: 10.667 },
	musicDefense: { files: one("musicDefense"), loop: 8.4 },
	organ: { files: one("organ"), loop: 11.5 },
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
	"whistle",
	"whistleLong",
	"horn",
	"hornShort",
	"buzzer",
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
	"musicBreak",
	"musicDead",
	"musicDefense",
	"organ",
	"organSting",
];
// Only for one era.
const ERA_ONLY: Partial<Record<Slot, SoundEra>> = {
	musicBreak: "system",
	musicDead: "system",
	organ: "organ",
};

// DECODED AT THE RATE EACH WAS CUT AT, not the device's (a second of
// sound at its own rate is about 190 KB): the floor's sounds, short and
// sharp, at 32 kHz; the crowd and the music at 24 kHz. All of it held is
// about 11 MB (see bankBytes).
const FLOOR_RATE = 32000;
const CROWD_RATE = 24000;
const CROWD_SLOTS = new Set<Slot>([
	"cheer",
	"roar",
	"groan",
	"ooh",
	"boo",
	"applause",
	"organSting",
]);
export const rateOf = (slot: Slot): number =>
	slot.startsWith("bed") ||
	slot.startsWith("music") ||
	slot === "organ" ||
	CROWD_SLOTS.has(slot)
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
]);
// (Read off every few samples: a crowd's noise tells its loudness as well
// from them as from all of them.)
const LOUD_EVERY = 4;
// (Its loudness over a tenth of a second - four fortieths - every fortieth.)
const ONSET_HOP = 0.025;
const ONSET_HOPS = 4;
const onsets = new WeakMap<AudioBuffer, number>();
// When it is at full voice (s): first within 6 dB of its loudest. (Once a
// recording, when it comes in: see engine.ts setBank.)
export const onsetOf = (buf: AudioBuffer): number => {
	let at = onsets.get(buf);
	if (at === undefined) {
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
		at = 0;
		for (let k = 0; k + ONSET_HOPS <= hops; k++) {
			if (win(k) >= most / 4) {
				at = (k * hop) / buf.sampleRate;
				break;
			}
		}
		onsets.set(buf, at);
	}
	return at;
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
	return !!sound && "loop" in sound && sound.loop !== undefined;
};
// NO LONGER THAN THIS HELD (s): a sound pack's recording past it is cut
// there - a loop's at this and its join (all of the site's own are well
// under).
export const LOOP_LONGEST = 45;
export const TAKE_LONGEST = 10;
export const longestOf = (slot: Slot): number =>
	loopsRound(slot) ? LOOP_LONGEST + LOOP_JOIN : TAKE_LONGEST;

// What the bank holds (bytes), for the 3D log.
export const bankBytes = (bank: Bank): number => {
	const seen = new Set<AudioBuffer>();
	let n = 0;
	for (const bufs of bank.values()) {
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
const FADE_CUT = 0.03;
export const fitted = (
	ctx: BaseAudioContext,
	buf: AudioBuffer,
	most: number,
	fade: boolean,
): AudioBuffer => {
	const sr = buf.sampleRate;
	const len = Math.min(buf.length, Math.round(most * sr));
	if (buf.numberOfChannels === 1 && len === buf.length) {
		return buf;
	}
	const y = new Float32Array(len);
	const chans = buf.numberOfChannels;
	for (let c = 0; c < chans; c++) {
		const x = buf.getChannelData(c);
		for (let i = 0; i < len; i++) {
			y[i] = y[i]! + x[i]! / chans;
		}
	}
	if (fade && len < buf.length) {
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
	let data: ArrayBuffer;
	if (typeof src === "string") {
		const res = await fetch(src);
		if (!res.ok) {
			throw new Error(`${src}: ${res.status}`);
		}
		data = await res.arrayBuffer();
	} else {
		data = src;
	}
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

const heard = (bufs: (AudioBuffer | undefined)[]): AudioBuffer[] =>
	bufs.filter((b): b is AudioBuffer => !!b);

// A SOUND PACK, as this device keeps it (see pack.ts): the recordings it
// has for each sound, takes in order. `id` tells one pack from the next.
export type PackTakes = { id: number; takes: Map<Slot, ArrayBuffer[]> };

// Everything, for a device that has turned sound on, for the night's era
// (one that won't come is left out: not heard). A sound pack's recordings
// for a sound in place of the site's - for one like another (see SOUNDS),
// its own or else the other's - and the site's for all it hasn't. In an
// old barn the organ is its music: its loop through a break, and its riff
// into a long dead ball (see engine.ts).
export const loadBank = async (
	ctx: BaseAudioContext,
	era: SoundEra = "system",
	pack?: PackTakes,
): Promise<Bank> => {
	const bank: Bank = new Map();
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
			if (bufs.length === 0 && sound && !("like" in sound)) {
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
	if (era === "organ") {
		const organ = bank.get("organ");
		if (organ) {
			bank.set("musicBreak", organ);
		}
	}
	// (Counted while it is held: see held.ts.)
	holdSize("sound", bank, (b) => bankBytes(b as Bank));
	return bank;
};
