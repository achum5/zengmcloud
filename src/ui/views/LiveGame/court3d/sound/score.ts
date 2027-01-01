import type { BenchFrame } from "../benchStand.ts";
import type { Camera } from "../camera.ts";
import type { CourtTimeline } from "../director.ts";
import { onFeetAt } from "../evaluate.ts";
import { stunnedAt, timeoutRoarAt } from "../scene.ts";
import { COURT3D_SPEEDS } from "../setting.ts";
import { type ArenaSound, arenaSoundOf } from "./arena.ts";
import type { Slot, SoundEra } from "./bank.ts";
import { benchIn } from "./bench.ts";
import {
	ballIn,
	cuesOf,
	firstCueAt,
	squeaksIn,
	stepsIn,
	type Cue,
} from "./cues.ts";
import { clipTill } from "../withinShot.ts";
import { crowdOf, levelAt, type CrowdNight, type Reaction } from "./crowd.ts";
import {
	CROWD_BUS,
	ECHO_CROWD,
	ECHO_FAR,
	ECHO_NEAR,
	ECHO_PA,
	ECHO_VOICE,
	FLOOR_BUS,
	HORN_BUS,
	hash01,
	type Bus,
	type Heard,
	MIX,
	MUSIC_BUS,
	type SoundFilm,
	type SoundScore,
} from "./mix.ts";
import { lifeAt, lineMicsAt, micGain, micsAt } from "./mics.ts";
import { musicAt, riffsOf } from "./music.ts";
import { noMusic } from "./tunes.ts";

// THE GAME'S SOUND, WORKED OUT: each frame, as the picture is drawn, the
// court reads off the timeline the next tenth of a second of sounds on the
// floor and roars of the crowd (see cues.ts and crowd.ts for what and
// when), each heard from where it is as the camera has it - and the crowd's
// level and the building's music (music.ts) at the moment shown. Said to
// the page as one frame's score (see mix.ts), which plays it (engine.ts):
// nothing here touches the device's sound, so it goes wherever the court
// does.

// How far ahead of the picture each sound is put down (ms of real time) - and
// further by as long as the device takes to get it out (see `late`).
const LOOK_MS = 120;
// A jump ahead further than this (ms of timeline) is a cut - a skip, the
// next of the key plays, joining late: what it jumped past goes unheard.
const JUMP_MS = 1500;
// AT ANY SPEED A VIEWER PICKS (1x to 2x: see setting.ts), every sound of
// the game in time with its picture: the dribbles and the sneakers too. Only
// faster than that - a stretch of dead time run through fast - just the big
// sounds: no dribbles, no hops of the ball.
const FASTEST = Math.max(...COURT3D_SPEEDS);
const FINE_MOST = FASTEST * 1.1;
// Faster than this (a stretch run through fast), only the horn and the
// crowd's level.
const ANY_MOST = 3.2;
// WHERE IT IS HEARD FROM (see placeOf): a sound this many times further off
// than the spot the camera looks at is this much fainter (the power of the
// distance, a little under the open air's 1 - a building's echo makes up
// some), and has more of the echo; no fainter or nearer than these.
const FAR_POWER = 0.8;
const GAIN_LEAST = 0.3;
const GAIN_MOST = 1.6;
// FROM FAR DOWN THE FLOOR, DULLER: a sound that far off has its top end
// soaked up on the way (by the air, by the people between) and is heard
// more off the building than straight from it - the broadcast's
// microphones on the far basket, not the near: from so much further off
// than the spot looked at, its top end lost from TONE_TOP (Hz) down as the
// distance goes up by TONE_POWER, never under TONE_LEAST. (Nearer than
// that, none.)
const TONE_FROM = 1.1;
const TONE_TOP = 14000;
const TONE_POWER = 1.6;
const TONE_LEAST = 2500;
// Across the picture: as far to the side as the edge of it, this far over.
const PAN_EDGE = 0.75;
// In close on the play (a narrower shot than this, feet across) the floor
// is a little louder - and from a wider one quieter: no more than these.
const SHOT_WIDTH = 60;
const CLOSE_MOST = 1.35;
const WIDE_LEAST = 0.8;
// EACH MAN'S SNEAKERS SQUEAK AT THEIR OWN PITCH: a squeak's pitch is how
// often the slip pulses run across the sole, set by its rubber - how stiff,
// how thick, the tread (Djellouli et al., Nature 2026) - so his, every
// time; the ten on the floor up to this much of an octave apart, about the
// recordings' own.
const SOLE_OCTAVES = 0.5;
export const soleOf = (pid: number): number =>
	2 ** ((hash01(pid, 9) - 0.5) * SOLE_OCTAVES);

// EACH MAN HAS HIS OWN VOICE: the same recordings, up to this much of an
// octave apart.
const VOICE_OCTAVES = 0.3;
export const voiceOf = (pid: number): number =>
	2 ** ((hash01(pid, 19) - 0.5) * VOICE_OCTAVES);
const VOICES = new Set<Cue["kind"]>(["shout", "call", "yell"]);
const HORNS = new Set<Cue["kind"]>(["horn", "buzzer"]);

// WHAT IS DOWN ON THE FLOOR is heard by the microphones round it (see
// mics.ts), as well as from where the picture is taken.
const ON_FLOOR = new Set<Cue["kind"]>([
	"dribble",
	"floor",
	"squeak",
	"step",
	"land",
	"catch",
	"body",
	"fall",
	"slap",
	"chair",
]);

// A FEW FANS TOGETHER, near one microphone or another, never the middle of
// the building: the road team's (always the same corner of a game's), and
// the home crowd's.
const FANS_PAN = 0.6;
// (The front row's heads, feet off the floor.)
const SAT_Z = 4;

// THE BUILDING AS THE PICTURE HAS IT TOO (see scene.ts): roaring into a
// timeout called against a run, up on its feet for the last possessions of
// a close one - and stood there silent after a road basket then, for a few
// seconds, before it comes back (sat down) or doesn't.
const TIMEOUT_ROAR = 0.75;
const ON_FEET = 0.03;
const STUNNED_LEVEL = 0.13;
const STUNNED_IN = 400;
const STUNNED_MS = 3500;
const STUNNED_BACK = 3000;
export const crowdLevelAt = (
	tl: CourtTimeline,
	t: number,
	night: CrowdNight,
): number => {
	if (tl.warmup) {
		return 0.18;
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

const slotOf = (c: Cue): Slot =>
	c.kind === "whistle" && c.long
		? "whistleLong"
		: c.kind === "horn" && c.short
			? "hornShort"
			: c.kind;

// Where a sound is heard from, as the camera has it.
type Place = { gain: number; pan: number; echo: number; tone?: number };
const nowhere: Place = { gain: 1, pan: 0, echo: ECHO_PA, tone: 0 };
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
		out.tone = 0;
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
	out.tone =
		far > TONE_FROM
			? Math.max(TONE_LEAST, TONE_TOP * Math.pow(far / TONE_FROM, -TONE_POWER))
			: 0;
	return out;
};

export class SoundScorer {
	private readonly night: CrowdNight;
	private readonly era: SoundEra;
	private readonly arena: ArenaSound;
	// The building's sounds have its organist's riffs (see riffsOf).
	private readonly organ: boolean;
	private tl: CourtTimeline | undefined;
	// Timeline ms put down up to, and where the picture was last.
	private next = 0;
	private last = 0;
	private cue = 0;
	private reaction = 0;
	private riff = 0;
	// (Kept, not made each frame: the score said, the sounds in it, where
	// each is heard from.)
	private readonly score: SoundScore;
	private readonly place: Place = { gain: 1, pan: 0, echo: ECHO_NEAR, tone: 0 };
	private readonly fine: Cue[] = [];
	// (Everybody on the two teams: who is on the benches.)
	private roster: BenchFrame["roster"] | undefined;
	private cam: Camera | undefined;
	private cueT = 0;
	private cueRate = 1;
	// (Each sound put down goes into these.)
	private into: Heard[] = [];
	private n = 0;
	// How long the device it is heard on takes to get a sound out (ms of real
	// time: see engine.ts onLate).
	late = 0;

	constructor(night: CrowdNight, era: SoundEra = "system", organ = true) {
		this.night = night;
		this.era = era;
		this.arena = arenaSoundOf(night.arena);
		this.organ = organ;
		this.score = {
			at: 0,
			level: 0,
			mics: 0,
			line: 0,
			life: 1,
			tune: noMusic(),
			held: true,
			on: false,
			n: 0,
			heard: [],
		};
	}

	private put(
		slot: Slot,
		x: number,
		gain: number,
		place: Place,
		key: number,
		bus: Bus,
		fine: boolean,
		rate = 1,
		lasts = 0,
		hard = -1,
	) {
		// (On the sound clock, this long after the frame's moment - see
		// whenOf in engine.ts.)
		const after = Math.max(0, x - this.cueT) / this.cueRate / 1000;
		// (And no longer than its stretch of the game, at the viewer's speed:
		// see Heard.)
		const pace = Math.min(FASTEST, Math.max(1, this.cueRate));
		const h = this.into[this.n];
		if (h) {
			h.slot = slot;
			h.after = after;
			h.gain = gain;
			h.near = place.gain;
			h.pan = place.pan;
			h.echo = place.echo;
			h.key = key;
			h.bus = bus;
			h.fine = fine;
			h.pace = pace;
			h.rate = rate;
			h.lasts = lasts / pace;
			h.hard = hard;
			h.tone = place.tone ?? 0;
		} else {
			this.into[this.n] = {
				slot,
				after,
				gain,
				near: place.gain,
				pan: place.pan,
				echo: place.echo,
				key,
				bus,
				fine,
				pace,
				rate,
				lasts: lasts / pace,
				hard,
				tone: place.tone ?? 0,
			};
		}
		this.n++;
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
		const place = placeOf(this.cam, c.x, c.y, c.z, this.place);
		if (ON_FLOOR.has(c.kind) && c.x !== undefined && c.y !== undefined) {
			place.gain *= micGain(c.x, c.y);
		}
		if (c.dull !== undefined) {
			place.tone = place.tone ? Math.min(place.tone, c.dull) : c.dull;
		}
		const voice = VOICES.has(c.kind);
		if (voice || c.kind === "bench") {
			place.echo += ECHO_VOICE;
		}
		this.put(
			slot,
			c.t,
			(MIX[slot] ?? 0.5) * (0.4 + 0.6 * c.hard),
			place,
			c.t,
			HORNS.has(c.kind) ? HORN_BUS : FLOOR_BUS,
			!!c.fine,
			c.pid === undefined
				? c.kind === "horn"
					? this.arena.horn
					: 1
				: voice
					? voiceOf(c.pid)
					: c.kind === "squeak"
						? soleOf(c.pid)
						: 1,
			c.lasts ?? 0,
			c.hard,
		);
	}

	// Each cue and roar from `from` up to `to` (timeline ms), the picture at
	// t, going `rate` times real time.
	private putDown(
		tl: CourtTimeline,
		from: number,
		to: number,
		t: number,
		rate: number,
	) {
		this.cueT = t;
		this.cueRate = rate;
		const cues = cuesOf(tl);
		for (; this.cue < cues.length && cues[this.cue]!.t < to; this.cue++) {
			const c = cues[this.cue]!;
			if (c.t >= from) {
				this.cueOut(c);
			}
		}
		// (The ball and the sneakers, only at a pace they are heard at -
		// worked out only then.)
		if (rate <= FINE_MOST) {
			for (const heard of [ballIn, squeaksIn, stepsIn]) {
				for (const c of heard(tl, from, to, this.fine)) {
					this.cueOut(c);
				}
			}
			if (this.roster) {
				for (const c of benchIn(tl, this.roster, from, to, this.fine)) {
					this.cueOut(c);
				}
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
			const till = clipTill(tl.clips, r.t);
			if (r.t < from || rate > ANY_MOST) {
				continue;
			}
			if (r.at) {
				// (Those sat there: from where they are.)
				placeOf(this.cam, r.at.x, r.at.y, SAT_Z, place);
			} else {
				place.gain = 1;
				place.pan =
					r.kind !== "fans"
						? 0
						: r.home
							? (hash01(r.t, 4) - 0.5) * 2 * FANS_PAN
							: hash01(reactions[0]!.t, 4) < 0.5
								? -FANS_PAN
								: FANS_PAN;
			}
			place.echo = ECHO_CROWD;
			place.tone = 0;
			this.put(
				r.kind,
				r.t,
				(MIX[r.kind] ?? 0.5) * r.size,
				place,
				r.t + 0.5,
				CROWD_BUS,
				false,
				1,
				// (No longer than the clip of a reel it is in: s.)
				Number.isFinite(till) ? (till - r.t) / 1000 : 0,
			);
		}
		// The organist: a riff into a long dead ball.
		if (this.organ) {
			const riffs = riffsOf(tl, this.era, this.arena);
			for (; this.riff < riffs.length && riffs[this.riff]! < to; this.riff++) {
				const r = riffs[this.riff]!;
				if (r < from || rate > ANY_MOST) {
					continue;
				}
				this.put(
					"organSting",
					r,
					MIX.organSting ?? 0.45,
					nowhere,
					r + 0.25,
					MUSIC_BUS,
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
		const riffs = riffsOf(tl, this.era, this.arena);
		this.riff = riffs.findIndex((r) => r >= t);
		if (this.riff < 0) {
			this.riff = riffs.length;
		}
		this.next = t;
		this.last = t;
	}

	// ONE FRAME, as the picture is drawn: the picture at `t` (timeline ms)
	// going `rate` times real time through it (0 standing still), playing
	// (`on`: not paused, nothing shown again in place of the game), seen
	// from `cam`, with these on the two teams. (The score is kept and filled in again each frame: said
	// to the page before the next.)
	frame(
		tl: CourtTimeline,
		t: number,
		rate: number,
		on: boolean,
		cam: Camera | undefined,
		roster?: BenchFrame["roster"],
	): SoundScore {
		this.roster = roster;
		const sc = this.score;
		sc.at = performance.now();
		this.n = 0;
		this.into = sc.heard;
		this.cam = cam;
		if (tl !== this.tl) {
			this.tl = tl;
			this.jumpTo(tl, t);
		}
		// The crowd and the music as the moment has them, whatever else.
		sc.level = crowdLevelAt(tl, t, this.night);
		sc.mics = micsAt(tl, t);
		sc.line = lineMicsAt(crowdOf(tl).lines, t);
		sc.life = lifeAt(tl, t);
		sc.tune = musicAt(tl, t, this.era, this.arena);
		sc.on = on;
		sc.held = !on || rate <= 0;
		if (sc.held) {
			this.jumpTo(tl, t);
		} else {
			if (t < this.last - 30 || t > this.next + JUMP_MS) {
				this.jumpTo(tl, t);
			}
			this.last = t;
			const to = t + (LOOK_MS + this.late) * rate;
			if (to > this.next) {
				this.putDown(tl, this.next, to, t, rate);
				this.next = to;
			}
		}
		sc.n = this.n;
		return sc;
	}

	// A FILM'S SOUND (see film tooling): all of [t0, t1] at `rate` times real
	// speed (a viewer's: see setting.ts), heard from `cam` - the crowd's level
	// and the music's every tenth of a second of the game.
	film(
		tl: CourtTimeline,
		t0: number,
		t1: number,
		cam: Camera | undefined,
		rate = 1,
		roster?: BenchFrame["roster"],
	): SoundFilm {
		this.roster = roster;
		this.tl = tl;
		this.cam = cam;
		this.jumpTo(tl, t0);
		const levels: SoundFilm["levels"] = [];
		for (let t = t0; t <= t1; t += 100) {
			levels.push({
				when: (t - t0) / 1000 / rate,
				level: crowdLevelAt(tl, t, this.night),
				mics: micsAt(tl, t),
				line: lineMicsAt(crowdOf(tl).lines, t),
				life: lifeAt(tl, t),
				tune: musicAt(tl, t, this.era, this.arena),
			});
		}
		this.n = 0;
		this.into = [];
		// (As a frame would, a little at a time: what is worked out as the game
		// gets there is asked for then - see bench.ts.)
		for (let t = t0; t < t1; t += LOOK_MS) {
			this.putDown(tl, t, Math.min(t1, t + LOOK_MS), t0, rate);
		}
		return { levels, heard: this.into.slice(0, this.n) };
	}
}
