import { useSyncExternalStore } from "react";
import { logLine } from "../runLog.ts";
import { soundHere } from "./setting.ts";

// THE DEVICE'S SOUND: one for the page, made (or woken) from a tap - the
// only time a browser lets a page start making sound - and put to sleep
// while the page is out of sight, and once no court is up to be heard.
//
// A PHONE TAKES IT AWAY AND GIVES IT BACK: a call, an alarm, Siri, another
// app's sound, the screen locked, earbuds pulled out. iOS stops the page's
// sound for it and mostly starts it again itself after. Mostly: a page back
// in sight can be left with a sound clock that says it is running and stands
// still, for good (bugs.webkit.org 263627, 276687, 283419) - or one that
// never starts again however it is asked (273511, 291892). So what counts
// here is never what it says it is doing but whether its clock moves
// (soundMoves): one stood still is stopped and started again, which is what
// brings it back (watch) - and one that a tap couldn't start either is
// thrown away for a new one at the next (tapped).

let ctx: AudioContext | undefined;
// How many courts are up with their sound on.
let up = 0;
let resting: ReturnType<typeof setTimeout> | undefined;

type AudioSessionLike = { type: string };
const sessionOf = (): AudioSessionLike | undefined =>
	typeof navigator === "undefined"
		? undefined
		: (navigator as unknown as { audioSession?: AudioSessionLike })
				.audioSession;

// (Heard like a video on a phone - with the ringer switched off too - only
// while it is on; back to the page's usual way after.)
const setSession = (type: "playback" | "auto") => {
	const session = sessionOf();
	if (session && session.type !== type) {
		try {
			session.type = type;
		} catch {
			// (An older phone: it keeps its own way.)
		}
	}
};

export const soundContext = (): AudioContext | undefined => ctx;

// (Told when it is another one: whatever played through the last starts over
// on it.)
let which = 0;
const told = new Set<() => void>();
const listen = (tell: () => void) => {
	told.add(tell);
	return () => {
		told.delete(tell);
	};
};
export const useSoundContext = (): number =>
	useSyncExternalStore(listen, () => which);

// From a tap: up and running.
export const wakeSound = (): AudioContext | undefined => {
	if (typeof AudioContext === "undefined") {
		return undefined;
	}
	if (!ctx) {
		try {
			ctx = new AudioContext({ latencyHint: "interactive" });
		} catch {
			return undefined;
		}
	}
	setSession("playback");
	if (ctx.state !== "running") {
		ctx.resume().catch(() => {});
	}
	return ctx;
};

const suspend = () => {
	// (Whatever it says it is doing: one a phone has interrupted, not told to
	// stop, comes back by itself its own way - the way that leaves it stood
	// still. Told to, it starts from nothing when it is next asked.)
	if (ctx && ctx.state !== "closed") {
		ctx.suspend().catch(() => {});
	}
};

// Turned off: quiet at once, and the phone's own music let be.
export const sleepSound = () => {
	suspend();
	setSession("auto");
};

// WHETHER THE SOUND CLOCK IS MOVING, asked now and again: running, by its own
// account and by its time. (It moves on a buffer at a time - up to some
// 50 ms of one, to a pair of earbuds - so only stood still for longer than
// that is stood still.)
const STILL_MS = 250;
export class ClockWatch {
	private of: BaseAudioContext | undefined;
	private at = -1;
	private since = 0;

	moves(of: BaseAudioContext, now = performance.now()): boolean {
		if (of.state !== "running") {
			this.of = undefined;
			return false;
		}
		const at = of.currentTime;
		if (of !== this.of || at !== this.at) {
			this.of = of;
			this.at = at;
			this.since = now;
			return true;
		}
		return now - this.since < STILL_MS;
	}
}

// Looked at this often while a court is up (ms), and stopped and started
// again no more often than this: a phone takes a moment over it.
const WATCH_MS = 500;
const MEND_MS = 3000;
// A tap that asked for it, and this long after (ms) its clock hasn't moved: it
// isn't coming. (Longer while the phone says it is somebody else's turn - a
// call - as it can be.)
const WAKE_MOST = 1000;
const TAKEN_MOST = 10_000;
// How long after the last court is gone (ms) it goes to sleep: not between
// one game and the next, one clip and the next.
const REST_MS = 1500;

const TAPS = ["pointerdown", "pointerup", "touchend", "keydown"] as const;

const inSight = () => document.visibilityState === "visible";

// While the court is up with sound on: woken by the first tap anywhere on
// the page (the setting may have been on since before it loaded), asleep
// while the page is hidden, and kept going (see above). Returns how to stop.
export const keepSoundAwake = (): (() => void) => {
	if (typeof document === "undefined") {
		return () => {};
	}
	up += 1;
	clearTimeout(resting);
	const clock = new ClockWatch();
	let mended = -Infinity;
	// When a tap first asked for it, and what its clock said then.
	let asked: { of: AudioContext; at: number; time: number } | undefined;

	const tap = () => {
		if (!soundHere() || !inSight()) {
			return;
		}
		const now = performance.now();
		if (
			ctx &&
			asked?.of === ctx &&
			asked.time === ctx.currentTime &&
			now - asked.at >
				((ctx.state as string) === "interrupted" ? TAKEN_MOST : WAKE_MOST)
		) {
			const gone = ctx;
			logLine(`game sound: ${gone.state}, never came back: a new one`);
			ctx = undefined;
			asked = undefined;
			gone.close().catch(() => {});
		}
		const was = ctx;
		const got = wakeSound();
		if (got && got !== was) {
			which += 1;
			for (const tell of told) {
				tell();
			}
		}
		if (got && (asked?.of !== got || asked.time !== got.currentTime)) {
			asked = { of: got, at: now, time: got.currentTime };
		}
	};
	const seen = () => {
		asked = undefined;
		if (!inSight()) {
			suspend();
		} else if (soundHere() && ctx) {
			ctx.resume().catch(() => {});
		}
	};
	// (Says it is running and isn't: stopped and started again.)
	const watch = setInterval(() => {
		const now = performance.now();
		if (
			ctx?.state === "running" &&
			inSight() &&
			soundHere() &&
			!clock.moves(ctx, now) &&
			now - mended > MEND_MS
		) {
			mended = now;
			logLine("game sound: says it is running, stood still: started again");
			const of = ctx;
			of.suspend().catch(() => {});
			of.resume().catch(() => {});
		}
	}, WATCH_MS);
	const opts = { capture: true, passive: true } as const;
	// (A touch counts as a tap once the finger lifts.)
	for (const kind of TAPS) {
		document.addEventListener(kind, tap, opts);
	}
	document.addEventListener("visibilitychange", seen);
	return () => {
		clearInterval(watch);
		for (const kind of TAPS) {
			document.removeEventListener(kind, tap, opts);
		}
		document.removeEventListener("visibilitychange", seen);
		up -= 1;
		if (up === 0) {
			clearTimeout(resting);
			resting = setTimeout(sleepSound, REST_MS);
		}
	};
};
