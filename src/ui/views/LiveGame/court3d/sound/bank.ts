import type { CueKind } from "./cues.ts";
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
// plain loop of one would tick).
export type Sound = { files: string[]; loop?: number };
const DIR = "/audio/game/";
// (Bumped when a file of the same name is cut again.)
const V = 1;
const takes = (name: string, n: number): string[] =>
	Array.from({ length: n }, (_, k) => `${DIR}${name}-${k}.mp3?v=${V}`);
const one = (name: string): string[] => [`${DIR}${name}.mp3?v=${V}`];
export const SOUNDS: Partial<Record<Slot, Sound>> = {
	// A man's dribble, in a big gym; the loose ball's hops the same.
	dribble: { files: takes("dribble", 6) },
	floor: { files: takes("dribble", 6) },
	// Sneakers on an indoor court.
	squeak: { files: takes("squeak", 6) },
	catch: { files: takes("catch", 5) },
	block: { files: takes("block", 3) },
	swish: { files: takes("swish", 5) },
	rim: { files: takes("rim", 5) },
	glass: { files: takes("glass", 5) },
	// An official's whistle in a gym; a long blast for a foul.
	whistle: { files: takes("whistle", 1) },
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

const SLOTS: Slot[] = [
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
const rateOf = (slot: Slot): number =>
	slot.startsWith("bed") ||
	slot.startsWith("music") ||
	slot === "organ" ||
	CROWD_SLOTS.has(slot)
		? CROWD_RATE
		: FLOOR_RATE;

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

const decode = async (
	ctx: BaseAudioContext,
	url: string,
	slot: Slot,
	loop: number | undefined,
): Promise<AudioBuffer> => {
	const res = await fetch(url);
	if (!res.ok) {
		throw new Error(`${url}: ${res.status}`);
	}
	const data = await res.arrayBuffer();
	const rate = rateOf(slot);
	let buf: AudioBuffer | undefined;
	const low = rate < ctx.sampleRate ? decoderAt(rate) : undefined;
	if (low) {
		try {
			// (It takes the bytes for itself: a copy, in case it can't.)
			buf = await low.decodeAudioData(data.slice(0));
		} catch {
			buf = undefined;
		}
	}
	buf ??= await ctx.decodeAudioData(data);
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
	url: string,
	slot: Slot,
	loop: number | undefined,
): Promise<AudioBuffer | undefined> => {
	let p = decoded.get(url);
	if (!p) {
		p = decode(ctx, url, slot, loop).catch(() => {
			// (Asked for again next game.)
			decoded.delete(url);
			return undefined;
		});
		decoded.set(url, p);
	}
	return p;
};

// Everything, for a device that has turned sound on, for the night's era
// (one that won't come is left out: not heard). In an old barn the organ is
// its music: its loop through a break, and its riff into a long dead ball
// (see engine.ts).
export const loadBank = async (
	ctx: BaseAudioContext,
	era: SoundEra = "system",
): Promise<Bank> => {
	const bank: Bank = new Map();
	const slots = SLOTS.filter((slot) => (ERA_ONLY[slot] ?? era) === era);
	await Promise.all(
		slots.map(async (slot) => {
			const sound = SOUNDS[slot];
			if (!sound || sound.files.length === 0) {
				return;
			}
			const bufs = (
				await Promise.all(
					sound.files.map((u) => decodeKept(ctx, u, slot, sound.loop)),
				)
			).filter((b): b is AudioBuffer => !!b);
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
	return bank;
};
