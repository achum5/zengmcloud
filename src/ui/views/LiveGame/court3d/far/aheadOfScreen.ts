import { frameDrawn, turnGiven, turnsGiven } from "../betweenFrames.ts";
import type { Seen } from "../broadcastFrames.ts";
import { drawn, type Pace, rateOf } from "../pace.ts";
import {
	makeScreenBeat,
	type ScreenBeat,
	USUAL_BEAT_MS,
} from "../screenBeat.ts";
import type { ScreenSays } from "./cardWire.ts";

// FRAMES WORKED OUT AHEAD OF THE SCREEN. On the page's own thread a frame is
// worked out in the time before it is shown, and whatever holds the thread up
// longer than that - everybody to work out afresh at a cut, a full clear-up of
// the page's memory (a tenth of a second, every few seconds, on Alex's iPhone)
// - is frames never shown. Here the court has a thread to itself and never
// waits for the screen: it works out the next frame, and the next, till it has
// IN_HAND_MS of them the screen has yet to get to, each for the moment it will
// be seen at - and stays that far ahead. A stop shorter than what is in hand is
// never seen; what was used up of it is made good after, frame by frame, in
// the time each leaves over. The page shows each as its turn comes (see
// onScreen.ts).
//
// What it costs: whatever is asked of the picture (paused, another camera) is
// seen that much later - a fifth of a second.
const IN_HAND_MS = 200;
// (Nothing on the move: no more than it takes.)
const IN_HAND_STILL_MS = 40;
// (So many sent that the screen never got to: the page stuck, or its frames
// stopped. No more drawn till it is back.)
const SENT_MOST = 24;
const HIDDEN_EVERY_MS = 250;
const HELD_EVERY_MS = 20;
// (How much of the way to the screen's own turns each frame's moment is
// moved: they are told here as the page gets to them, some of them late.)
const TO_SCREEN = 0.05;
// STOPPED FOR LONGER THAN WHAT WAS IN HAND, the picture holds - and then goes
// on from where it held, not from where it would have been: jumped on, each
// frame till it had caught up had several frames' worth of everybody to work
// out, and took the longer for it - half a second of 30 frames a second after
// a stop of a tenth. So the moment shown stays behind (`slip`, up to this
// much, ms - further behind, on to it at once) and makes it good a little at a
// time, too little to see: this share of a frame's time each.
const SLIP_MOST_MS = 400;
const SLIP_GOOD = 0.08;
// OUT OF THE BLACK (dipped at a cut, held there for the next part of the
// game), nothing is seen till as many frames are in hand as ever: with fewer,
// the frame is for that much later than it was worked out for, the black up
// till then - or the light came up on frames only just in time, right where
// the most is to be worked out. What it puts the moment behind is caught up on
// this much a frame (ms) while it is still black, and at no jump after - a
// second of it at the most.
const DARK_STEP_MS = 50;
const DARK_MOST_MS = 1000;

// What the court makes of a frame once it was seen (this thread's clock): how
// evenly they come, how fine a picture there is time for.
export type Came = (at: number, how: Pick<ScreenSays, "work" | "late">) => void;

// THE SCREEN, AS FAR AS IT IS KNOWN HERE: its last turn (this thread's clock)
// and how often it comes, as the page says after each frame seen - and the
// frames sent it that it has yet to get to.
export type Screen = {
	at: number;
	beat: ScreenBeat;
	// (When each is to be seen, and what is to be made of it once it was -
	// `came`, of the one being worked out.)
	sent: { at: number; came?: Came }[];
	came: Came | undefined;
	// (The last one worked out as good as black.)
	dark: boolean;
	hear: (m: ScreenSays, fromPage: number) => void;
	beatIs: ((ms: number, now: number) => void) | undefined;
};
export const makeScreen = (): Screen => {
	const screen: Screen = {
		at: Number.NaN,
		beat: makeScreenBeat(),
		sent: [],
		came: undefined,
		dark: false,
		beatIs: undefined,
		hear: (m, fromPage) => {
			const { beat, sent } = screen;
			screen.at = m.at + fromPage;
			if (beat.ms !== m.beat) {
				beat.ms = m.beat;
				screen.beatIs?.(m.beat, screen.at);
			}
			if (beat.asking && m.asked !== undefined && m.asked > -Infinity) {
				beat.asking = undefined;
				beat.askedAt = m.asked + fromPage;
			}
			// (Those before it: their turns gone by, never seen.)
			const seen = m.seen + fromPage;
			while (sent.length > 0 && sent[0]!.at < seen + 1) {
				const f = sent.shift()!;
				if (f.at > seen - 1) {
					f.came?.(screen.at, m);
				}
			}
		},
	};
	return screen;
};

// When the next frame is to be seen, after one seen at `last`: a frame's time
// on, moved a little to the screen's own turns - or, that gone by already,
// the screen's next.
export const nextSeen = (
	last: number,
	gap: number,
	{ at, beat }: { at: number; beat: number },
	now: number,
): number => {
	const on = (t: number) => {
		if (Number.isNaN(at)) {
			return 0;
		}
		const off = (((at - t) % beat) + beat) % beat;
		return off > beat / 2 ? off - beat : off;
	};
	let t = last + gap;
	if (!(t >= now)) {
		t = now;
		const to = on(t);
		return t + (to < 0 ? to + beat : to);
	}
	t += on(t) * TO_SCREEN;
	return t;
};

// How far behind its moment the picture is, a frame `on` ms after the last.
export const slipAfter = (
	slip: number,
	on: number,
	gap: number,
	paused: boolean,
	dark: boolean,
): number => {
	const missed = on - gap;
	if (paused || !(missed < SLIP_MOST_MS)) {
		return 0;
	}
	return dark
		? Math.max(0, slip + on - DARK_STEP_MS)
		: missed > gap / 2
			? Math.max(slip, Math.min(SLIP_MOST_MS, slip + missed))
			: Math.max(0, slip - gap * SLIP_GOOD);
};

export const runAhead = ({
	seen,
	screen,
	pacing,
	still,
	held,
	resumed,
	tick,
	send,
}: {
	seen: Seen;
	screen: Screen;
	pacing: Pace;
	still: () => boolean;
	held: () => boolean;
	resumed: (now: number) => void;
	// The frame to be seen at `at` worked out (`draw`), or the game only
	// kept going - the moment in it `slip` behind.
	tick: (at: number, slip: number, draw: boolean, still: boolean) => void;
	// (Handed over, to be seen at `at`, up for `gap` - or, nothing drawn,
	// only what was said.)
	send: (at?: number, gap?: number) => void;
}): (() => void) => {
	let last = -Infinity;
	let slip = 0;
	let wasHeld = false;
	let timer: ReturnType<typeof setTimeout> | undefined;
	let stopped = false;
	// (As soon as whatever has been said here meanwhile is heard: a timer
	// comes no sooner than 4 ms.)
	const line = new MessageChannel();
	const again = (ms: number) => {
		if (ms < 1) {
			line.port2.postMessage(0);
		} else {
			timer = setTimeout(go, ms);
		}
	};
	const go = () => {
		if (stopped) {
			return;
		}
		const now = performance.now();
		if (held()) {
			wasHeld = true;
			send();
			turnGiven(now + HELD_EVERY_MS / 2);
			again(HELD_EVERY_MS);
			return;
		}
		if (wasHeld) {
			wasHeld = false;
			resumed(now);
		}
		if (seen.hidden || !seen.onScreen || screen.sent.length >= SENT_MOST) {
			tick(now, slip, false, true);
			send();
			turnGiven(now + USUAL_BEAT_MS / 2);
			again(seen.hidden ? HIDDEN_EVERY_MS : USUAL_BEAT_MS);
			return;
		}
		const paused = still();
		const beat = screen.beat.ms;
		const gap = Math.max(beat, 1000 / rateOf(pacing, paused));
		// (The one before it: nothing seen since.)
		const { dark } = screen;
		const hand = paused && !dark ? IN_HAND_STILL_MS : IN_HAND_MS;
		const turns = { at: screen.at, beat };
		let t = nextSeen(last, gap, turns, now);
		if (t - hand > now) {
			again(t - hand - now);
			return;
		}
		slip = slipAfter(slip, t - last, gap, paused, dark);
		frameDrawn(t, gap, t);
		screen.came = undefined;
		screen.dark = false;
		tick(t, slip, true, paused);
		const took = performance.now() - now;
		if (dark && t - now - took < hand - gap) {
			const till = nextSeen(-Infinity, gap, turns, now + took + hand);
			slip = Math.min(DARK_MOST_MS, slip + till - t);
			t = till;
		}
		last = t;
		screen.sent.push({ at: t, came: screen.came });
		send(t, gap);
		drawn(pacing, t, took, paused);
		// (Then what is done a little at a time between frames: as much of it
		// as there is time for before the next is wanted, to have as many in
		// hand as ever - and the share of it that can't wait, whatever there
		// is.)
		turnGiven(Math.max(performance.now(), t + gap - hand));
		again(0);
	};
	line.port1.onmessage = go;
	turnsGiven(true);
	again(0);
	return () => {
		stopped = true;
		clearTimeout(timer);
		line.port1.close();
		turnsGiven(false);
	};
};
