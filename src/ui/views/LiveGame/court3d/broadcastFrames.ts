import { frameDrawn, screenFrame } from "./betweenFrames.ts";
import { drawn, due, rateOf, slotOf, type Pace } from "./pace.ts";
import { beatFrame, restNow, type ScreenBeat } from "./screenBeat.ts";
import type { Wipe } from "./show.ts";

// EVERY SPORT'S 3D PICTURE'S FRAMES, and the dips to black, the flashes and
// the holds over them (see broadcast.ts): no part of the page's, so that a
// court drawn on a thread of its own (see courtThread.ts) has them there.
// THE FRAMES: `tick` once an animation frame - drawing it (`draw`) when it is
// due at the pace the device can keep up (see pace.ts; `still`: nothing on
// the move, so slower will do - and said to `tick`, nothing to judge the
// device by), just keeping the game going when the picture is off the screen
// (scrolled away to the box score) - and, in a background tab, which gets no
// animation frames, kept going a few times a second anyway, or a hidden tab
// would hold up everyone watching. (`held`: nothing at all for now, the
// page round it busy - see TeamDay.tsx.) The way to stop them.
//
// Whether the picture is on the screen, and the page out of sight: watched
// here (the picture's `canvas` on the page) - or, a court that never looks
// at the page (see courtEnd.ts, Seen), as the page says (`seen`).
export type Seen = { onScreen: boolean; hidden: boolean };
export const runFrames = ({
	canvas,
	seen: told,
	pacing,
	still,
	tick,
	held,
	resumed,
	beat,
	beatIs,
}: {
	canvas?: HTMLCanvasElement | null;
	seen?: Seen;
	pacing: Pace;
	still: () => boolean;
	tick: (now: number, draw: boolean, still: boolean) => void;
	held?: () => boolean;
	// On again after it was held (the time held not a slow frame - see
	// meter.ts meterHeld).
	resumed?: (now: number) => void;
	// How often the screen asks for a frame, kept (see screenBeat.ts), and
	// told when it changed.
	beat?: ScreenBeat;
	beatIs?: (ms: number, now: number) => void;
}): (() => void) => {
	const watched: Seen = told ?? { onScreen: true, hidden: false };
	let wasHeld = false;
	const seen =
		told || typeof IntersectionObserver === "undefined"
			? undefined
			: new IntersectionObserver((entries) => {
					watched.onScreen = entries.some((entry) => entry.isIntersecting);
				});
	if (canvas) {
		seen?.observe(canvas);
	}
	const hidden = () => (told ? told.hidden : document.hidden);
	let raf = requestAnimationFrame(function frame(now) {
		raf = requestAnimationFrame(frame);
		// (How often the screen refreshes: when the game's next frame is due
		// - see betweenFrames.ts.)
		screenFrame(now);
		const beatNow = beat && beatFrame(beat, now);
		if (beatNow !== undefined) {
			beatIs?.(beatNow, now);
		}
		if (held?.()) {
			wasHeld = true;
			return;
		}
		if (wasHeld) {
			wasHeld = false;
			resumed?.(now);
		}
		if (!watched.onScreen) {
			tick(now, false, true);
			return;
		}
		const paused = still();
		if (!due(pacing, now, paused)) {
			return;
		}
		// (Rested, to hear how soon the screen asks for the next.)
		if (beat && !paused && restNow(beat)) {
			return;
		}
		const began = performance.now();
		// (Its frame: work between frames waits till after it, and fits in
		// before its next - its next turn, see pace.ts slotOf - see
		// betweenFrames.ts.)
		const gap = 1000 / rateOf(pacing, paused);
		frameDrawn(now, gap, slotOf(pacing.slot, now, gap));
		tick(now, true, paused);
		drawn(pacing, now, performance.now() - began, paused);
	});
	const interval = setInterval(() => {
		if (hidden() && !held?.()) {
			tick(performance.now(), false, true);
		}
	}, 250);
	return () => {
		cancelAnimationFrame(raf);
		seen?.disconnect();
		clearInterval(interval);
	};
};

// THE PICTURE DIPPED, FLASHED, WIPED (see Overlays).
// How long the picture dips to black either side of a cut (timeline ms).
export const DIP_MS = 130;
// Up out of black onto the next of the key plays (ms).
export const KEY_DIP_MS = 320;
// A replay cut from one of its cameras to the next: a flash of white, this
// long (ms).
export const FLASH_MS = 260;
// The wipe into a replay and out of it (see show.ts wipeAt): a band in the
// colors of the team whose play it is, this wide (a share of the picture's
// width, %) and slanted this much (degrees).
export const STING_W = 140;
export const STING_SLANT = 18;

// How dark the picture is (0 to 1): dipped to black either side of a cut
// (`near`, timeline ms off the nearest), coming up out of it onto the next
// of the key plays (`keyDip`, when it went on to it - or held black there
// till then: see show.ts keyHold), going down into it at the end of one
// (`keyOut` - see keyPlays.ts keyOutAt) - and anything else a sport dips to
// black for (`also`). A replay only comes up out of black.
export const dipOf = ({
	replay,
	near,
	keyDip,
	now,
	keyOut = 0,
	also = 0,
	keyIn = KEY_DIP_MS,
}: {
	replay: boolean;
	near: number;
	keyDip: number;
	now: number;
	keyOut?: number;
	also?: number;
	// (Up out of black quicker: the condensed game's - see condensed.ts.)
	keyIn?: number;
}): number => {
	const keyDark = 1 - (now - keyDip) / keyIn;
	return replay
		? Math.max(0, keyDark)
		: Math.max(0, 1 - near / DIP_MS, also, keyDark, keyOut);
};

// HELD THERE TILL EVERYBODY IS READY, any sport's. A frame that comes out
// of a cut with men left out of it for want of their new pictures (see
// SpriteCache.dark) is held where it is - the wipe over all of the picture,
// a replay's flash between its angles white, a dip black - for up to
// KEY_HOLD_MS while they are made ready: a moment more of it, not a freeze
// halfway out of it. When the picture last went dark (and made new pictures
// as fast as it could - see sprite.ts), when it was last held black or
// white, and the moment last drawn.
export const KEY_HOLD_MS = 900;
export type Held = {
	darkFrom: number;
	keyHold: number;
	flashHold: number;
	drawnAt: number | undefined;
};
export const makeHeld = (): Held => ({
	darkFrom: -Infinity,
	keyHold: -Infinity,
	flashHold: -Infinity,
	drawnAt: undefined,
});
// Held where it is, if need be - and how white the flash is now (a replay's
// cut from one of its cameras to the next at `flashAt`).
export const holdReady = (
	h: Held,
	sprites: { skipped: number; dark?: boolean },
	wipe: Wipe,
	replay: boolean,
	flashAt: number,
	now: number,
): number => {
	const flashing =
		1 - (now - Math.max(flashAt, h.flashHold)) / FLASH_MS >= 0.75;
	if (sprites.skipped > 0 && sprites.dark && now - h.darkFrom < KEY_HOLD_MS) {
		if (wipe.covered) {
			wipe.hold = now;
		} else if (flashing && replay) {
			h.flashHold = now;
		} else {
			h.keyHold = now;
		}
	}
	return replay
		? Math.max(0, 1 - (now - Math.max(flashAt, h.flashHold)) / FLASH_MS)
		: 0;
};
// The sprites told whether the picture is dark now (dipped `o`, flashed,
// wiped over), and how fast the moment drawn (`drawnAt`, `dt` ms of the
// wall clock on) moves on: in slow motion a man may be drawn as he was for
// that many more frames - stood still, or jumped back to a replay, as at
// real speed.
export const darkAndPace = (
	h: Held,
	sprites: { dark?: boolean; pace?: number },
	o: number,
	flash: number,
	wipe: Wipe,
	drawnAt: number,
	dt: number,
	now: number,
) => {
	const dark = o >= 0.75 || flash >= 0.75 || wipe.covered;
	if (dark && !sprites.dark) {
		h.darkFrom = now;
	}
	sprites.dark = dark;
	const pace =
		h.drawnAt === undefined || dt <= 0 ? 1 : (drawnAt - h.drawnAt) / dt;
	sprites.pace = pace > 0 ? pace : 1;
	h.drawnAt = drawnAt;
};
