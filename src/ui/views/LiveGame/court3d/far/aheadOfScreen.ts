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
// a fifth of a second of them the screen has yet to get to, or more (see
// makeHand), each for the moment it will be seen at - and stays that far ahead. A stop shorter than what is in hand is
// never seen; what was used up of it is made good after, frame by frame, in
// the time each leaves over. The page shows each as its turn comes (see
// onScreen.ts).
//
// What it costs: whatever is asked of the picture (paused, another camera) is
// seen that much later.
const IN_HAND_MS = 200;
// AS MANY AS THE STOPS HERE ASK FOR. Most are gone in those. But this thread has
// a memory of its own to clear up too, now and then all of it: everything
// stopped once for a tenth of a second on a phone, and the frames either side of
// that slow - a third of a second and more in all, most of them in a game's
// first minute, as it fills up (Alex's iPhone, 12-24: three or four frames of
// over a tenth of a second each, five times in that minute, and hardly any
// after). So it starts out with enough for one of those, and from then on has
// what the longest stop of the last minute used up, and a little over: soon as
// quick to answer as ever where there are none.
const IN_HAND_MOST_MS = 450;
const HAND_FOR_MS = 60_000;
const HAND_OVER_MS = 60;
// (Nothing on the move: no more than it takes.)
const IN_HAND_STILL_MS = 40;
// (So many sent that the screen never got to: the page stuck, or its frames
// stopped. No more drawn till it is back.)
const SENT_MOST = 40;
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
// UNSEEN: a court's first frames, under black, only there to make all it draws
// ready (see courtFrames.ts warming). No more of them in hand than it takes:
// what comes next goes by what the card has said of the last - each of them
// heard of half a second after it was asked for, with as many in hand as ever,
// and as much more black to play out once there was nothing left to make. The
// light comes up on as many as ever (OUT OF THE BLACK). And none after the last
// few are heard of: they carry all the picture is made of, megabytes each, and
// the card may do nothing else for seconds while it makes a program.
const IN_HAND_UNSEEN_MS = 40;
const SENT_UNSEEN_MOST = 3;

// ONLY THE FRAMES THE SCREEN GETS TO. Where what shows them takes several of its
// turns to each - a slow card, one short of memory -, the ones between went by
// unseen: worked out all the same, sent, kept till their turn was over and
// cleared up after, fifteen for each one seen at worst, and the device the
// slower for it. So once most of the last few seen had others gone by before
// them, the next are only as often as they are seen - and a little oftener each
// time none was missed, till they are as often as ever again. (One stop now and
// then: nothing to go by.) Each time in a row by twice as much: by so much a
// frame and no more, what had held the screen up long over, a recap's first play
// came at three to six pictures a second for eight seconds - the further apart
// they are, the longer a frame's worth of it takes.
const TAKEN_LAST = 4;
const TAKEN_MISSED = 3;
const TAKEN_MOST_MS = 1000;
const TAKEN_SOONER = 0.95;
export const makeTaken = () => {
	const missed: boolean[] = [];
	let was = Number.NaN;
	let sooner = TAKEN_SOONER;
	const taken = {
		// How far apart they are to be (ms), so the screen gets to each: 0, as
		// often as ever.
		every: 0,
		// (The one to be seen at `at` was, `unseen` before it gone by since the
		// last.)
		seen: (at: number, unseen: number) => {
			const on = Math.min(TAKEN_MOST_MS, at - was);
			was = at;
			if (!(on > 0)) {
				return;
			}
			missed.push(unseen > 0);
			if (missed.length > TAKEN_LAST) {
				missed.shift();
			}
			if (unseen === 0) {
				taken.every *= sooner;
				sooner *= sooner;
				if (taken.every < USUAL_BEAT_MS) {
					taken.every = 0;
				}
				return;
			}
			sooner = TAKEN_SOONER;
			if (taken.every > 0) {
				taken.every += (on - taken.every) / 2;
			} else if (missed.filter(Boolean).length >= TAKEN_MISSED) {
				taken.every = on;
			}
		},
		// (Nothing drawn for a while: what held it up before tells of nothing.)
		afresh: () => {
			missed.length = 0;
			was = Number.NaN;
			sooner = TAKEN_SOONER;
			taken.every = 0;
		},
	};
	return taken;
};

// WHETHER THERE ARE FEWER IN HAND THAN THE NEXT STOP USES UP, a while now and
// not only just after one: this thread hardly keeps up, and whatever else the
// device is at can wait if it is to be waited for (see the game being built
// beside the picture, stager.ts GIVES WAY). By how many there have been,
// evened out over LOW_OVER_MS: under LOW_MS of them, till there are LOW_NO_MS.
const LOW_OVER_MS = 1000;
const LOW_MS = 150;
const LOW_NO_MS = 280;
export const makeLow = () => {
	let even = LOW_NO_MS;
	let was: number | undefined;
	const low = {
		on: false,
		// (`left`: how many there are as the next is begun, ms.)
		left: (now: number, left: number) => {
			const over = Math.min(LOW_OVER_MS, was === undefined ? 0 : now - was);
			was = now;
			even += (Math.max(0, left) - even) * (over / LOW_OVER_MS);
			low.on = even < (low.on ? LOW_NO_MS : LOW_MS);
		},
		// (Stood still, or out of sight: nothing to go by.)
		afresh: () => {
			even = LOW_NO_MS;
			was = undefined;
			low.on = false;
		},
	};
	return low;
};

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
	taken: { readonly every: number; afresh: () => void };
	// (The last one worked out as good as black.)
	dark: boolean;
	// (The same, one of the first: see UNSEEN.)
	unseen: boolean;
	// (Shown by a thread of its own: nothing the page has on it is held up by
	// what the card is at.)
	apart: boolean;
	// (Frames enough in hand for more than the next one to be seen to.)
	ready: boolean;
	// (Hardly keeping up: see makeLow.)
	low: ReturnType<typeof makeLow>;
	hear: (m: ScreenSays, fromPage: number) => void;
	beatIs: ((ms: number, now: number) => void) | undefined;
};
export const makeScreen = (): Screen => {
	const taken = makeTaken();
	const screen: Screen = {
		at: Number.NaN,
		beat: makeScreenBeat(),
		sent: [],
		came: undefined,
		taken,
		dark: false,
		unseen: false,
		apart: false,
		ready: false,
		low: makeLow(),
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
			let unseen = 0;
			while (sent.length > 0 && sent[0]!.at < seen + 1) {
				const f = sent.shift()!;
				if (f.at <= seen - 1) {
					unseen += 1;
				} else {
					taken.seen(f.at, unseen);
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
const toTurn = (at: number, beat: number, t: number): number => {
	if (Number.isNaN(at)) {
		return 0;
	}
	const off = (((at - t) % beat) + beat) % beat;
	return off > beat / 2 ? off - beat : off;
};
export const nextSeen = (
	last: number,
	gap: number,
	{ at, beat }: { at: number; beat: number },
	now: number,
): number => {
	let t = last + gap;
	if (!(t >= now)) {
		t = now;
		const to = toTurn(at, beat, t);
		return t + (to < 0 ? to + beat : to);
	}
	t += toTurn(at, beat, t) * TO_SCREEN;
	return t;
};

// How many frames to have in hand (ms of them), from what the stops used up.
export const makeHand = () => {
	// (The most there were since the last stop was made good; the longest stops,
	// each longer than any since.)
	let most = 0;
	let from: number | undefined;
	const stops: { at: number; ms: number }[] = [];
	const wanted = (now: number): number => {
		from ??= now;
		if (now - from < HAND_FOR_MS) {
			return IN_HAND_MOST_MS;
		}
		while (stops.length > 0 && now - stops[0]!.at > HAND_FOR_MS) {
			stops.shift();
		}
		const ms = stops.length > 0 ? stops[0]!.ms + HAND_OVER_MS : 0;
		return Math.max(IN_HAND_MS, Math.min(IN_HAND_MOST_MS, ms));
	};
	return {
		wanted,
		// (`left`: how many there are, as the next is begun.)
		left: (now: number, left: number) => {
			const were = most;
			most = Math.min(Math.max(most, left), wanted(now));
			const ms = most - left;
			if (were === 0 || ms <= 0) {
				return;
			}
			while (stops.length > 0 && stops.at(-1)!.ms <= ms) {
				stops.pop();
			}
			stops.push({ at: now, ms });
		},
		// (Used up by no stop: not on the move, or cut to somewhere else.)
		afresh: () => {
			most = 0;
		},
	};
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
	const inHand = makeHand();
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
			inHand.afresh();
			screen.low.afresh();
			screen.taken.afresh();
			send();
			turnGiven(now + HELD_EVERY_MS / 2);
			again(HELD_EVERY_MS);
			return;
		}
		if (wasHeld) {
			wasHeld = false;
			resumed(now);
		}
		if (
			seen.hidden ||
			!seen.onScreen ||
			screen.sent.length >= (screen.unseen ? SENT_UNSEEN_MOST : SENT_MOST)
		) {
			inHand.afresh();
			screen.low.afresh();
			tick(now, slip, false, true);
			send();
			turnGiven(now + USUAL_BEAT_MS / 2);
			again(seen.hidden ? HIDDEN_EVERY_MS : USUAL_BEAT_MS);
			return;
		}
		const paused = still();
		const beat = screen.beat.ms;
		const usual = Math.max(beat, 1000 / rateOf(pacing, paused));
		const gap = Math.max(usual, screen.taken.every);
		// (The one before it: nothing seen since.)
		const { dark, unseen } = screen;
		const hand = unseen
			? IN_HAND_UNSEEN_MS
			: paused && !dark
				? IN_HAND_STILL_MS
				: inHand.wanted(now);
		const turns = { at: screen.at, beat };
		let t = nextSeen(last, gap, turns, now);
		if (t - hand > now) {
			again(t - hand - now);
			return;
		}
		if (paused || dark) {
			inHand.afresh();
			screen.low.afresh();
		} else {
			inHand.left(now, last - now);
			screen.low.left(now, last - now);
		}
		screen.ready = last - now > IN_HAND_MS / 2;
		slip = slipAfter(slip, t - last, gap, paused, dark);
		frameDrawn(t, gap, t);
		screen.came = undefined;
		screen.dark = false;
		screen.unseen = false;
		tick(t, slip, true, paused);
		const took = performance.now() - now;
		if (dark && !screen.unseen && t - now - took < IN_HAND_MS - gap) {
			const till = nextSeen(-Infinity, gap, turns, now + took + IN_HAND_MS);
			slip = Math.min(DARK_MOST_MS, slip + till - t);
			t = till;
		}
		last = t;
		screen.sent.push({ at: t, came: screen.came });
		send(t, usual);
		drawn(pacing, t, took, paused);
		// (Then what is done a little at a time between frames: as much of it
		// as there is time for before the next is wanted, to have as many in
		// hand as ever - or, enough of them there already for most stops, half
		// of what is over - and the share of it that can't wait, whatever there
		// is.)
		const done = performance.now();
		const over = t + gap - done > IN_HAND_MS ? (gap - took) / 2 : 0;
		turnGiven(Math.max(done, t + gap - hand, done + over));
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
