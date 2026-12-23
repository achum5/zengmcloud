import type { Slot } from "./bank.ts";
import type { MusicLevels } from "./music.ts";

// THE GAME'S SOUND AS IT CROSSES THE WALL (see ../wall.ts): what the court
// works out off the timeline each frame (score.ts) and what the page plays
// with it on the device's sound (engine.ts) - plain numbers, so the court can
// be on a thread of its own and the sound still on the page's, the only one
// a device's sound can be played from. With the mix and the building's echo
// both sides go by.

// How loud each sort of sound is, against the others (the recordings are
// cut to the same peak - the floor's - or the same loudness - the crowd's
// and the music's: see public/audio/game/SOURCES.md).
export const MIX: Partial<Record<Slot, number>> = {
	dribble: 0.25,
	floor: 0.25,
	squeak: 0.095,
	catch: 0.18,
	step: 0.2,
	land: 0.3,
	body: 0.34,
	fall: 0.65,
	slap: 0.36,
	chair: 0.34,
	spring: 0.4,
	swish: 0.6,
	rim: 0.6,
	glass: 0.5,
	dunk: 0.8,
	block: 0.55,
	whistle: 0.36,
	whistleLong: 0.4,
	horn: 0.11,
	hornShort: 0.12,
	buzzer: 0.14,
	court: 0.35,
	shout: 0.2,
	call: 0.18,
	yell: 0.26,
	bench: 0.24,
	cheer: 0.7,
	roar: 0.85,
	groan: 0.6,
	ooh: 0.6,
	boo: 0.6,
	applause: 0.6,
	fans: 0.22,
	musicBreak: 0.52,
	musicDead: 0.45,
	musicOffense: 0.74,
	musicDefense: 0.72,
	musicSting: 0.38,
	chantMvp: 0.4,
	chantAir: 0.42,
	chantDefense: 0.4,
	organ: 0.4,
	organSting: 0.37,
};

// How much of each sound goes on to the building's echo: off the floor,
// up close and far off (a voice's so much more: it is thrown); the crowd's
// own (already in its recordings: a little); the horn's and the music's, out
// of speakers up in the rafters.
export const ECHO_NEAR = 0.16;
export const ECHO_FAR = 0.5;
export const ECHO_VOICE = 0.4;
export const ECHO_CROWD = 0.25;
export const ECHO_PA = 0.8;

// The same take, pitch and level for the same moment every time it plays.
export const hash01 = (t: number, k: number) => {
	let h = Math.imul(Math.round(t * 7) ^ (k * 0x9e3779b1), 0x85ebca6b);
	h ^= h >>> 13;
	h = Math.imul(h, 0xc2b2ae35);
	h ^= h >>> 16;
	return (h >>> 0) / 4294967296;
};

// What each sound goes out through: the floor's microphones, the crowd's, the
// building's music, and the horns up in its rafters.
export const FLOOR_BUS = 0;
export const CROWD_BUS = 1;
export const MUSIC_BUS = 2;
export const HORN_BUS = 3;
export type Bus =
	| typeof FLOOR_BUS
	| typeof CROWD_BUS
	| typeof MUSIC_BUS
	| typeof HORN_BUS;

// One sound to start: which, how long after the frame's moment on the
// sound clock (s), how loud for what it is (`gain`) and where it is heard
// from (`near`, how loud for how far off; `pan`; `echo`), the moment it
// is (its take, pitch and level picked off it - see hash01), whether it
// is one of the little ones let go of first in a scramble, and how fast the
// game went by when it was put down (`pace`, 1 real time, at most the
// viewer's fastest): a sound that lasts - a cheer, a boo, the iron ringing -
// lasts as long as its stretch of the game at that speed (its own length
// over the pace), never sped up into a higher pitch. `rate`: its pitch
// against its recording's (a man's own sneakers, his own voice: see score.ts
// soleOf and voiceOf; 1 the
// recording's own); `lasts`: no longer than this on the sound clock (s - a
// squeak as long as the sole slid), 0 as long as its recording. `hard`: how
// hard it was hit (0 to 1: which of its takes - see engine.ts HARD_SLOTS),
// below 0 any of them; `tone`: where its top end is lost from (Hz - heard
// from far down the floor: see score.ts placeOf), 0 none of it.
export type Heard = {
	slot: Slot;
	after: number;
	gain: number;
	near: number;
	pan: number;
	echo: number;
	key: number;
	bus: Bus;
	fine: boolean;
	pace: number;
	rate: number;
	lasts: number;
	hard: number;
	tone: number;
};

// ONE FRAME'S SOUND: the crowd's level, how far up the floor's microphones
// are (`mics`, and those under a shooter's basket at the line, `line`: see
// mics.ts), how loud the ten of them are to them (`life`) and the music's,
// whether the game is heard going on (`held`: paused, a replay showing, standing still - faded
// to `on`'s level, nothing new put down), and the first `n` of `heard`, the
// sounds put down this frame. `at`: when it was worked out (the court's
// clock, ms - performance.now()): on another thread, how late it came.
export type SoundScore = {
	at: number;
	level: number;
	mics: number;
	line: number;
	life: number;
	tune: MusicLevels;
	held: boolean;
	on: boolean;
	n: number;
	heard: Heard[];
};

// A FILM'S SOUND (see film tooling): the crowd's level, the floor's and the
// music's at each tenth of a second of the game (`when`, s from the film's start), and
// every sound of it, `after` the film's start - at the film's speed.
export type SoundFilm = {
	levels: {
		when: number;
		level: number;
		mics: number;
		line: number;
		life: number;
		tune: MusicLevels;
	}[];
	heard: Heard[];
};
