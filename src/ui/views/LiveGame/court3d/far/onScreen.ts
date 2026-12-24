import { logLine } from "../runLog.ts";
import {
	askBeat,
	beatFrame,
	makeScreenBeat,
	restNow,
	USUAL_BEAT_MS,
} from "../screenBeat.ts";
import type { CourtSays } from "../wall.ts";
import type { CardFrame, CardHere, CardSays, ScreenSays } from "./cardWire.ts";
import { makeNearCard, type Words, wordsOn } from "./nearCard.ts";

// THE FRAMES WORKED OUT AHEAD, PUT ON THE SCREEN: each kept here as it comes
// from the court's thread (see aheadOfScreen.ts) till the screen gets to its
// moment - then the card told what was written down for it (see nearCard.ts),
// what the court said with it heard, and the court told it was seen, and when.
// All the page does of the game's picture: 2 or 3 ms at the start of a frame.

// Behind by more than this much of a frame's time: on to the one after (and
// the one between never seen).
const BEHIND = 0.75;
// (Nothing drawn this long - out of sight, or the page stuck: what the court
// says heard as it comes.)
const NOT_DRAWN_MS = 300;
const ROOM_BYTES = 64 * 1024;
// (A frame of more than this - a game's start, its pictures sent - kept as it
// came: no list of this page's own that long, held for good after it.)
const ROOM_MOST_BYTES = 1024 * 1024;
const LOG_EVERY_MS = 10_000;

type Kept = {
	at: number;
	gap: number;
	words: Words;
	n: number;
	big: unknown[];
	says: CourtSays[];
	asks: boolean;
	late: boolean;
};

export type OnScreen = {
	here: CardHere;
	frame: (f: CardFrame, says: CourtSays[]) => void;
	// Said between frames: heard after what those in hand say.
	says: (m: CourtSays[]) => void;
	stop: () => void;
};

export const makeOnScreen = (
	canvas: HTMLCanvasElement,
	forced: boolean,
	{
		hear,
		card: cardSays,
		screen,
		broke,
	}: {
		hear: (m: CourtSays) => void;
		card: (m: CardSays) => void;
		screen: (m: ScreenSays) => void;
		broke: (why: string) => void;
	},
): OnScreen | undefined => {
	const near = makeNearCard(canvas, forced, cardSays);
	if (!near) {
		return undefined;
	}
	const beat = makeScreenBeat();
	// (In the order they are to be seen - and those done with, their lists
	// used again.)
	const queue: Kept[] = [];
	const spare: Kept[] = [];
	let raf = 0;
	let stopped = false;
	let turnAt = -Infinity;
	let shownAt = -Infinity;
	const hearAll = (m: CourtSays[]) => {
		for (const said of m) {
			hear(said);
		}
	};

	// How it goes, into the log every so often.
	const tally = {
		from: -Infinity,
		seen: 0,
		skipped: 0,
		lost: 0,
		lostLate: 0,
		inHand: 0,
		least: Infinity,
		work: 0,
		most: 0,
		bytes: 0,
		big: 0,
	};
	const told = (now: number) => {
		if (now - tally.from < LOG_EVERY_MS) {
			return;
		}
		if (tally.seen > 0) {
			const t = tally;
			logLine(
				`on the screen: ${t.seen} frames, ${t.lost} lost (${t.lostLate} not worked out in time, ${t.lost - t.lostLate} the page or the card), ${t.skipped} skipped; in hand ${(t.inHand / t.seen).toFixed(1)}, at the least ${t.least}; the page ${(t.work / t.seen).toFixed(1)} ms a frame, at the most ${Math.round(t.most)}; ${Math.round(t.bytes / t.seen / 1024)} KB a frame, pictures and lists ${(t.big / 1e6).toFixed(1)} MB`,
			);
		}
		Object.assign(tally, {
			from: now,
			seen: 0,
			skipped: 0,
			lost: 0,
			lostLate: 0,
			inHand: 0,
			least: Infinity,
			work: 0,
			most: 0,
			bytes: 0,
			big: 0,
		});
	};

	const letGo = (k: Kept) => {
		k.big = [];
		k.says = [];
		if (k.words.i.length * 4 > ROOM_MOST_BYTES * 1.5) {
			k.words = wordsOn(new ArrayBuffer(ROOM_BYTES));
		}
		spare.push(k);
	};
	const turn = (now: number) => {
		if (stopped) {
			return;
		}
		raf = requestAnimationFrame(turn);
		turnAt = now;
		beatFrame(beat, now);
		const [first] = queue;
		if (!first || first.at > now + beat.ms / 2) {
			return;
		}
		if (first.asks) {
			askBeat(beat, now);
			if (restNow(beat)) {
				return;
			}
		}
		const began = performance.now();
		try {
			while (queue.length > 1 && queue[1]!.at <= now - beat.ms * BEHIND) {
				const k = queue.shift()!;
				near.tell(k, true);
				hearAll(k.says);
				letGo(k);
				tally.skipped += 1;
			}
			const k = queue.shift()!;
			near.tell(k, false);
			hearAll(k.says);
			near.ask();
			const work = performance.now() - began;
			// (Longer since the one before it than a frame is up: some lost.)
			const gap = now - shownAt;
			const due = k.gap;
			if (gap > due * 1.25 && gap < NOT_DRAWN_MS * 4) {
				const n = Math.round(gap / due) - 1;
				tally.lost += n;
				tally.lostLate += k.late ? n : 0;
			}
			shownAt = now;
			tally.seen += 1;
			tally.inHand += queue.length;
			tally.least = Math.min(tally.least, queue.length);
			tally.work += work;
			tally.most = Math.max(tally.most, work);
			screen({
				at: now,
				beat: beat.ms,
				seen: k.at,
				work,
				late: k.late,
				asked: beat.asking ? undefined : beat.askedAt,
			});
			letGo(k);
			told(now);
		} catch (error) {
			stopped = true;
			broke(`its picture on the page: ${String(error)}`);
		}
	};
	raf = requestAnimationFrame(turn);

	return {
		here: near.here,
		frame: (f, says) => {
			if (stopped) {
				return;
			}
			const k = spare.pop() ?? {
				at: 0,
				gap: 0,
				words: wordsOn(new ArrayBuffer(ROOM_BYTES)),
				n: 0,
				big: [],
				says: [],
				asks: false,
				late: false,
			};
			const long = f.n * 4 > ROOM_MOST_BYTES;
			if (long) {
				k.words = wordsOn(f.words);
			} else if (k.words.i.length < f.n) {
				k.words = wordsOn(
					new ArrayBuffer(Math.ceil((f.n * 5) / ROOM_BYTES) * ROOM_BYTES),
				);
			}
			// (Over into a list of this page's own at once: what came with the
			// message let go of now, while it is new - kept till its frame is
			// due, six of them at any time, it was cleared up after with all
			// the rest of the page's memory.)
			if (!long) {
				k.words.i.set(new Int32Array(f.words, 0, f.n));
			}
			tally.bytes += f.n * 4;
			for (const x of f.big) {
				tally.big += ArrayBuffer.isView(x) ? x.byteLength : 0;
			}
			k.at = f.at;
			k.gap = f.gap;
			k.n = f.n;
			k.big = f.big;
			k.says = says;
			k.asks = f.asks;
			k.late = queue.length === 0 && turnAt >= f.at - USUAL_BEAT_MS / 2;
			queue.push(k);
		},
		says: (m) => {
			if (m.length === 0) {
				return;
			}
			const last = queue.at(-1);
			if (last && performance.now() - turnAt < NOT_DRAWN_MS) {
				last.says.push(...m);
				return;
			}
			for (const k of queue) {
				hearAll(k.says);
				k.says = [];
			}
			hearAll(m);
		},
		stop: () => {
			stopped = true;
			cancelAnimationFrame(raf);
			queue.length = 0;
			near.drop();
		},
	};
};
