import type { PicCanvas } from "../canvases.ts";
import { logLine } from "../runLog.ts";
import { USUAL_BEAT_MS } from "../screenBeat.ts";
import type { CourtSays } from "../wall.ts";
import {
	AS_BLACK,
	type CardFrame,
	type CardHere,
	type CardSays,
	type CardTold,
	type ScreenSays,
} from "./cardWire.ts";
import { makeNearCard, type Words, wordsOn } from "./nearCard.ts";
import type { Turns } from "./screenTurns.ts";
import type { FromScreen, ToScreen } from "./screenWire.ts";
import { makeWaits } from "./waits.ts";
import type { WhyLate } from "./whyLate.ts";

// THE FRAMES WORKED OUT AHEAD, PUT ON THE SCREEN: each kept here as it comes
// from the court's thread (see aheadOfScreen.ts) till the screen gets to its
// moment - then the card told what was written down for it (see nearCard.ts),
// what the court said with it heard, and the court told it was seen, and when.
// On a thread with nothing else to do (see screenThread.ts) - or, where a
// browser has no card for one, on the page.
//
// The card told a frame while the one before is up (`ready`), and drawing it
// then; its turn come, there is only that to put on the canvas. Neither the
// work of telling it nor the card's has to fit in what is left of its own turn
// (see nearCard.ts).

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
// (A turn begun this much of a frame's time late, or more: a late one.)
const LATE = 0.4;
// (One frame in so many: whether the card is done with it as its turn comes.)
const LOOKED_EVERY = 6;
// (So many of those lost told of one by one, when.)
const WHEN_MOST = 12;

type Kept = {
	at: number;
	gap: number;
	words: Words;
	n: number;
	big: unknown[];
	says: CourtSays[];
	asks: boolean;
	late: boolean;
	// (Told the card already, its picture ready to be put on the canvas.)
	ready: boolean;
	work: number;
};

const PICTURE_BYTES = 60_000;

// THE LISTS DONE WITH, used again: for a frame of so many words, the shortest
// there is with room for them (the last done with, of those) - none with: the longest, to be made longer.
// Never one more than twice as long as it needs (and longer than a list is made
// at the least): that is one of the few for a frame sent whole (three times the
// rest: see follow.ts) - taken for any, all of them were soon that long.
//
// No more of them than the frames ever in hand at once: over that, the one
// longest without a frame let go of. (Frames of next to nothing - a break, a
// court under black - took none of the lists there were, each a new one: 60 a
// second, 64 KB each, all of them kept.) Nor one no frame has wanted in the last
// so many: those of a moment with many in hand, or of longer ones than now.
const SPARE_MOST = 40;
const SPARE_FOR = 60;
type Listed = { words: { i: { length: number } } };
export const makeSpare = <K extends Listed>() => {
	// (The one done with last at the end.)
	const spare: K[] = [];
	// (How many had been given back as each was.)
	const since: number[] = [];
	let given = 0;
	return {
		all: spare as readonly K[],
		take: (n: number): K | undefined => {
			const most = Math.max(2 * n, ROOM_BYTES / 4);
			let best = -1;
			let was = -1;
			for (const [j, { words }] of spare.entries()) {
				const has = words.i.length;
				if (has <= most && (was < n ? has >= was : has >= n && has <= was)) {
					best = j;
					was = has;
				}
			}
			if (best < 0) {
				return undefined;
			}
			since.splice(best, 1);
			return spare.splice(best, 1)[0];
		},
		give: (k: K) => {
			spare.push(k);
			given += 1;
			since.push(given);
			while (spare.length > SPARE_MOST || since[0]! < given - SPARE_FOR) {
				spare.shift();
				since.shift();
			}
		},
	};
};

// LET GO OF NOW, not at the page's next clean-up: what came with a frame, once
// it is read. New memory each frame, half a MB and more of it on a slow screen,
// and a clean-up only every half a minute or so: some 100 MB of them had built
// up by then on the page (2026-12-27). (A browser without the means keeps them
// till its clean-up, as before.)
export const doneWith = (what: unknown) => {
	const buffer = ArrayBuffer.isView(what) ? what.buffer : what;
	if (buffer instanceof ArrayBuffer && buffer.byteLength > 0) {
		(buffer as { transfer?: (bytes: number) => ArrayBuffer }).transfer?.(0);
	}
};

// (What was made on the card before there was a picture asked after this often,
// till all of it is.)
const EARLY_ASKED_MS = 30;

export type OnScreen = {
	here: CardHere;
	// The canvas it is seen on, come after the card (see nearCard.ts `onto`).
	onto: (canvas: OffscreenCanvas) => boolean;
	// The card told something before it has a picture to show.
	early: (f: CardTold) => void;
	frame: (f: CardFrame, says: CourtSays[]) => void;
	// Said between frames: heard after what those in hand say.
	says: (m: CourtSays[]) => void;
	stop: () => void;
};

export type Shows = {
	forced: boolean;
	// (Each picture swapped in whole: see nearCard.ts.)
	swaps?: boolean;
	// (The log wanted, and what is only to be had by stopping for it.)
	looked: boolean;
	turns: Turns;
	// (The page's clock, as frames are told by.)
	clock: () => number;
	// Why turns come late, where that is looked at.
	looks?: WhyLate;
	// (Whose thread it is, for the log.)
	where: string;
	hear: (m: CourtSays) => void;
	broke: (why: string) => void;
};

// Those that come on this line from the court's thread (and what is to be said
// back of them, on it).
export const showFrames = (
	canvas: PicCanvas | undefined,
	frames: MessagePort,
	how: Shows,
): OnScreen | undefined => {
	const say = (m: FromScreen) => {
		frames.postMessage(m);
	};
	const onScreen = makeOnScreen(canvas, {
		...how,
		card: (m) => {
			say({ t: "card", m });
		},
		screen: (m) => {
			say({ t: "screen", m });
		},
	});
	if (onScreen) {
		frames.onmessage = (e: MessageEvent<ToScreen>) => {
			const m = e.data;
			if (m.t === "frame") {
				onScreen.frame(m.f, m.says);
			} else if (m.t === "says") {
				onScreen.says(m.says);
			} else {
				onScreen.early(m.f);
			}
		};
		if (!canvas) {
			say({ t: "here", card: onScreen.here });
		}
	}
	return onScreen;
};

export const makeOnScreen = (
	// (None yet: see `onto`.)
	canvas: PicCanvas | undefined,
	{
		forced,
		swaps,
		looked,
		turns,
		clock,
		looks,
		where,
		hear,
		card: cardSays,
		screen,
		broke,
	}: Shows & {
		card: (m: CardSays) => void;
		screen: (m: ScreenSays) => void;
	},
): OnScreen | undefined => {
	const near = makeNearCard(canvas, forced, cardSays, swaps);
	if (!near) {
		return undefined;
	}
	// (In the order they are to be seen - and those done with, their lists
	// used again.)
	const queue: Kept[] = [];
	const spare = makeSpare<Kept>();
	let stopped = false;
	let seenOn = !!canvas;
	let turnAt = -Infinity;
	let shownAt = -Infinity;
	// (How many of the screen's turns since the frame shown last.)
	let ons = 0;
	// (How dark the picture is, as last heard: see broadcastFrames.ts dipOf.)
	let dark = 0;
	const hearAll = (m: CourtSays[]) => {
		for (const said of m) {
			if (said.k === "over") {
				dark = said.dip;
			}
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
		black: 0,
		late: 0,
		lateMost: 0,
		unready: 0,
		longest: 0,
		inHand: 0,
		least: Infinity,
		work: 0,
		most: 0,
		bytes: 0,
		big: 0,
		looked: 0,
		undone: 0,
		// (When the screen went without, and of how many turns: ms, `now`'s.)
		gaps: [] as { at: number; n: number; late: boolean }[],
	};
	// HOW LONG FROM A TURN TILL ITS PICTURE HAD LEFT FOR THE SCREEN: put on the
	// canvas, and the canvas taken. What the eye sees is how evenly THAT comes
	// round: a few ms more on one in five and those are up too long, however
	// punctual the turns.
	const left = makeWaits();
	let putAt = 0;
	const told = (now: number) => {
		if (now - tally.from < LOG_EVERY_MS) {
			return;
		}
		if (tally.seen > 0) {
			const t = tally;
			const late = looks
				? looks.told().why
				: t.late > 0
					? ` (at the most ${Math.round(t.lateMost)} ms)`
					: "";
			const came = turns.told?.();
			logLine(
				`on the screen: ${t.seen} frames, ${t.lost} lost (${t.lostLate} not worked out in time, ${t.lost - t.lostLate} ${where} or the card), the longest ${Math.round(t.longest)} ms; ${t.black} more under black, ${t.late} turns begun late${late}, ${t.skipped} skipped, ${t.unready} not drawn before their turn; in hand ${(t.inHand / t.seen).toFixed(1)}, at the least ${t.least}; ${where} ${(t.work / t.seen).toFixed(1)} ms a frame, at the most ${Math.round(t.most)}; ${Math.round(t.bytes / t.seen / 1024)} KB a frame, pictures and lists ${(t.big / 1e6).toFixed(1)} MB${came ? `; its turns ${came}` : ""}; a picture gone to the screen ${left.told()} after its turn${t.looked > 0 ? `; the card not done with ${t.undone} of ${t.looked} looked at as their turn came` : ""}${t.gaps.length > 0 ? `; lost, s before this: ${t.gaps.map((g) => `${((now - g.at) / 1000).toFixed(1)}${g.n > 1 ? ` (${g.n})` : ""}${g.late ? "" : "*"}`).join(", ")}` : ""}`,
			);
		}
		Object.assign(tally, {
			from: now,
			seen: 0,
			skipped: 0,
			lost: 0,
			lostLate: 0,
			black: 0,
			late: 0,
			lateMost: 0,
			unready: 0,
			longest: 0,
			inHand: 0,
			least: Infinity,
			work: 0,
			most: 0,
			bytes: 0,
			big: 0,
			looked: 0,
			undone: 0,
			gaps: [],
		});
	};

	const letGo = (k: Kept) => {
		k.ready = false;
		k.work = 0;
		for (const x of k.big) {
			doneWith(x);
		}
		k.big = [];
		k.says = [];
		if (k.words.i.length * 4 > ROOM_MOST_BYTES * 1.5) {
			doneWith(k.words.i);
			k.words = wordsOn(new ArrayBuffer(ROOM_BYTES));
		}
		spare.give(k);
	};
	const failed = (error: unknown) => {
		stopped = true;
		broke(`its picture on ${where}: ${String(error)}`);
	};
	// (Once what this turn put on the canvas is on its way to the screen: a
	// turn of the thread's own, after this one.)
	let asked = false;
	const soon = () => {
		if (!asked && queue[0] && !queue[0].ready) {
			asked = true;
			turns.soon(tellNext);
		}
	};
	let count = 0;
	const tellNext = () => {
		asked = false;
		if (putAt > 0) {
			left.add(clock() - putAt);
			putAt = 0;
		}
		const [k] = queue;
		if (stopped || !k || k.ready) {
			return;
		}
		const began = performance.now();
		count += 1;
		try {
			near.tell(k, false, looked && count % LOOKED_EVERY === 0);
		} catch (error) {
			failed(error);
			return;
		}
		k.ready = true;
		k.work = performance.now() - began;
		looks?.own(k.work);
	};
	// (Asked after between turns, there being none yet.)
	let askedEarly: ReturnType<typeof setTimeout> | undefined;
	const askEarly = () => {
		clearTimeout(askedEarly);
		askedEarly =
			!stopped && shownAt === -Infinity && near.ask()
				? setTimeout(askEarly, EARLY_ASKED_MS)
				: undefined;
	};
	turns.run((now, on, lateBy) => {
		if (stopped || !seenOn) {
			return;
		}
		turnAt = now;
		const beat = turns.beat();
		const late = on > 1 || lateBy > beat * LATE;
		const by = lateBy + Math.max(0, on - 1) * beat;
		looks?.turn(
			late,
			by,
			near.sent.mips > 0 || near.sent.bytes > PICTURE_BYTES,
		);
		const [first] = queue;
		if (!first || first.at > now + beat / 2) {
			ons += on;
			if (first || now - shownAt < NOT_DRAWN_MS) {
				soon();
			} else {
				turns.wanted(false);
			}
			return;
		}
		if (late && now - shownAt < NOT_DRAWN_MS) {
			tally.late += 1;
			tally.lateMost = Math.max(tally.lateMost, by);
		}
		if (first.asks && turns.rest(now)) {
			ons += on;
			return;
		}
		const began = performance.now();
		try {
			while (queue.length > 1 && queue[1]!.at <= now - beat * BEHIND) {
				const k = queue.shift()!;
				if (!k.ready) {
					near.tell(k, true);
				}
				hearAll(k.says);
				letGo(k);
				tally.skipped += 1;
			}
			const k = queue.shift()!;
			const wasDark = dark;
			if (!k.ready) {
				near.tell(k, false);
				tally.unready += 1;
			}
			const done = near.drawn();
			if (done !== undefined) {
				tally.looked += 1;
				tally.undone += done ? 0 : 1;
			}
			near.show();
			putAt = now;
			hearAll(k.says);
			near.ask();
			const took = performance.now() - began;
			looks?.own(took);
			const work = took + k.work;
			// (More of the screen's turns since the one before it than a frame is
			// up for: those lost.)
			const gap = now - shownAt;
			ons += on;
			const n = ons - Math.max(1, Math.round(k.gap / beat));
			ons = 0;
			if (gap < NOT_DRAWN_MS * 4) {
				// (The one before it was up all that while.)
				if (wasDark >= AS_BLACK) {
					tally.black += n;
				} else {
					tally.lost += n;
					tally.lostLate += k.late && n > 0 ? n : 0;
					tally.longest = Math.max(tally.longest, gap);
					if (n > 0 && tally.gaps.length < WHEN_MOST) {
						tally.gaps.push({ at: now, n, late: k.late });
					}
				}
			}
			shownAt = now;
			tally.seen += 1;
			tally.inHand += queue.length;
			tally.least = Math.min(tally.least, queue.length);
			tally.work += work;
			tally.most = Math.max(tally.most, work);
			screen({
				at: now,
				beat,
				seen: k.at,
				work,
				late: k.late,
				asked: turns.asked(),
			});
			letGo(k);
			told(now);
			soon();
		} catch (error) {
			failed(error);
		}
	});

	return {
		here: near.here,
		onto: (on) => {
			seenOn = near.onto(on);
			return seenOn;
		},
		early: ({ words, n, big }) => {
			if (stopped) {
				return;
			}
			try {
				near.tell({ words: wordsOn(words), n, big }, true);
				askEarly();
			} catch (error) {
				failed(error);
			}
		},
		frame: (f, says) => {
			if (stopped) {
				return;
			}
			const k = spare.take(f.n) ?? {
				at: 0,
				gap: 0,
				words: wordsOn(new ArrayBuffer(ROOM_BYTES)),
				n: 0,
				big: [],
				says: [],
				asks: false,
				late: false,
				ready: false,
				work: 0,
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
				doneWith(f.words);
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
			turns.wanted(true);
			soon();
		},
		says: (m) => {
			if (m.length === 0) {
				return;
			}
			const last = queue.at(-1);
			if (last && clock() - turnAt < NOT_DRAWN_MS) {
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
			clearTimeout(askedEarly);
			turns.stop();
			looks?.stop();
			queue.length = 0;
			near.drop();
		},
	};
};
