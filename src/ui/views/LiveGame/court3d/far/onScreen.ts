import { meterHere } from "../gpu/setting.ts";
import { renderTaken } from "../renderTime.ts";
import { logLine } from "../runLog.ts";
import {
	askBeat,
	beatFrame,
	makeScreenBeat,
	makeScreenTurns,
	restNow,
	turnsOn,
	USUAL_BEAT_MS,
} from "../screenBeat.ts";
import type { CourtSays } from "../wall.ts";
import {
	AS_BLACK,
	type CardFrame,
	type CardHere,
	type CardSays,
	type ScreenSays,
} from "./cardWire.ts";
import { makeNearCard, type Words, wordsOn } from "./nearCard.ts";

// THE FRAMES WORKED OUT AHEAD, PUT ON THE SCREEN: each kept here as it comes
// from the court's thread (see aheadOfScreen.ts) till the screen gets to its
// moment - then the card told what was written down for it (see nearCard.ts),
// what the court said with it heard, and the court told it was seen, and when.
//
// The card told a frame while the one before is up (`ready`), and drawing it
// then; its turn come, there is only that to put on the canvas. Neither the
// page's work on it nor the card's has to fit in what is left of its own turn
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

// WHY A TURN CAME LATE, as near as the page can tell: its thread busy with
// something else just before - drawn again (React's), its memory cleared, or
// what else -, a picture sent the card with the frame told last, or none of
// these: the browser's own, or the phone's. (How often a picture is sent
// before one on time told with it: that much of it is chance.)
const LOOK_MS = 4;
const LOOK_LATE_MS = 2;
const BUSY_MS = 4;
const PICTURE_BYTES = 60_000;
type Why = "drawn again" | "memory cleared" | "busy" | "pictures" | "none";
const WHYS: Record<Why, string> = {
	"drawn again": "the page drawn again",
	"memory cleared": "its memory cleared",
	busy: "the page busy",
	pictures: "pictures sent the card",
	none: "none of these",
};

// THE LISTS DONE WITH, used again: for a frame of so many words, the shortest
// there is with room for them - none with: the longest, to be made longer.
// Never one more than twice as long as it needs (and longer than a list is made
// at the least): that is one of the few for a frame sent whole (three times the
// rest: see follow.ts) - taken for any, all of them were soon that long.
//
// No more of them than the frames ever in hand at once: over that, the one
// longest without a frame let go of. (Frames of next to nothing - a break, a
// court under black - took none of the lists there were, each a new one: 60 a
// second, 64 KB each, all of them kept.)
const SPARE_MOST = 40;
type Listed = { words: { i: { length: number } } };
export const makeSpare = <K extends Listed>() => {
	// (The one done with last at the end.)
	const spare: K[] = [];
	return {
		all: spare as readonly K[],
		take: (n: number): K | undefined => {
			const most = Math.max(2 * n, ROOM_BYTES / 4);
			let best = -1;
			let was = -1;
			for (const [j, { words }] of spare.entries()) {
				const has = words.i.length;
				if (has <= most && (was < n ? has > was : has >= n && has < was)) {
					best = j;
					was = has;
				}
			}
			return best < 0 ? undefined : spare.splice(best, 1)[0];
		},
		give: (k: K) => {
			spare.push(k);
			if (spare.length > SPARE_MOST) {
				spare.shift();
			}
		},
	};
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
	const spare = makeSpare<Kept>();
	let raf = 0;
	let stopped = false;
	let turnAt = -Infinity;
	let shownAt = -Infinity;
	// (The screen's turns, and how many since the frame shown last.)
	const turns = makeScreenTurns();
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

	// What the page's thread was at since the last turn (looked in on every few
	// ms, where the frame rate is looked at: see gpu/setting.ts).
	const looking = meterHere();
	let lookAt = -Infinity;
	let busy = 0;
	let busyTo = -Infinity;
	let lookNext: ReturnType<typeof setTimeout> | undefined;
	let clearRef: WeakRef<object> | undefined;
	const look = () => {
		const now = performance.now();
		const late = now - lookAt - LOOK_MS;
		if (late > LOOK_LATE_MS) {
			busy += late;
			busyTo = now;
		}
		lookAt = now;
	};
	const lookIn = () => {
		look();
		lookNext = setTimeout(lookIn, LOOK_MS);
	};
	const whys = new Map<Why, number>();
	const lates: number[] = [];
	let onTime = 0;
	let onTimeSent = 0;
	const looked = (late: boolean, by: number) => {
		if (!looking) {
			return;
		}
		clearTimeout(lookNext);
		look();
		const drawn = renderTaken();
		const cleared = clearRef !== undefined && clearRef.deref() === undefined;
		const pictures = near.sent.mips > 0 || near.sent.bytes > PICTURE_BYTES;
		if (late) {
			const why: Why =
				busy >= BUSY_MS && lookAt - busyTo < LOOK_MS
					? drawn >= busy / 2
						? "drawn again"
						: cleared
							? "memory cleared"
							: "busy"
					: pictures
						? "pictures"
						: "none";
			whys.set(why, (whys.get(why) ?? 0) + 1);
			lates.push(by);
		} else {
			onTime += 1;
			onTimeSent += pictures ? 1 : 0;
		}
		clearRef = typeof WeakRef === "function" ? new WeakRef({}) : undefined;
		busy = 0;
		lookNext = setTimeout(lookIn, LOOK_MS);
	};
	const whysText = () => {
		if (lates.length === 0) {
			return "";
		}
		const by = lates.sort((a, b) => a - b);
		return ` (${[...whys]
			.sort((a, b) => b[1] - a[1])
			.map(([why, n]) => `${WHYS[why]} ${n}`)
			.join(
				", ",
			)}; ${Math.round(by[by.length >> 1]!)} ms, at the most ${Math.round(by.at(-1)!)}; pictures sent before ${Math.round((100 * onTimeSent) / Math.max(1, onTime))}% of those on time)`;
	};

	// How it goes, into the log every so often.
	const tally = {
		from: -Infinity,
		seen: 0,
		skipped: 0,
		lost: 0,
		lostLate: 0,
		black: 0,
		unready: 0,
		longest: 0,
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
				`on the screen: ${t.seen} frames, ${t.lost} lost (${t.lostLate} not worked out in time, ${t.lost - t.lostLate} the page or the card), the longest ${Math.round(t.longest)} ms; ${t.black} more under black, ${lates.length} turns begun late${whysText()}, ${t.skipped} skipped, ${t.unready} not drawn before their turn; in hand ${(t.inHand / t.seen).toFixed(1)}, at the least ${t.least}; the page ${(t.work / t.seen).toFixed(1)} ms a frame, at the most ${Math.round(t.most)}; ${Math.round(t.bytes / t.seen / 1024)} KB a frame, pictures and lists ${(t.big / 1e6).toFixed(1)} MB`,
			);
		}
		Object.assign(tally, {
			from: now,
			seen: 0,
			skipped: 0,
			lost: 0,
			lostLate: 0,
			black: 0,
			unready: 0,
			longest: 0,
			inHand: 0,
			least: Infinity,
			work: 0,
			most: 0,
			bytes: 0,
			big: 0,
		});
		whys.clear();
		lates.length = 0;
		onTime = 0;
		onTimeSent = 0;
	};

	const letGo = (k: Kept) => {
		k.ready = false;
		k.work = 0;
		k.big = [];
		k.says = [];
		if (k.words.i.length * 4 > ROOM_MOST_BYTES * 1.5) {
			k.words = wordsOn(new ArrayBuffer(ROOM_BYTES));
		}
		spare.give(k);
	};
	const failed = (error: unknown) => {
		stopped = true;
		broke(`its picture on the page: ${String(error)}`);
	};
	// (Once what this turn put on the canvas is on its way to the screen: a
	// message of its own, heard after.)
	const line = new MessageChannel();
	let asked = false;
	const soon = () => {
		if (!asked && queue[0] && !queue[0].ready) {
			asked = true;
			line.port2.postMessage(0);
		}
	};
	line.port1.onmessage = () => {
		asked = false;
		const [k] = queue;
		if (stopped || !k || k.ready) {
			return;
		}
		const began = performance.now();
		try {
			near.tell(k, false);
		} catch (error) {
			failed(error);
			return;
		}
		k.ready = true;
		k.work = performance.now() - began;
		// (The page's own doing for the picture, not something else's.)
		lookAt += k.work;
	};
	const turn = (now: number) => {
		if (stopped) {
			return;
		}
		raf = requestAnimationFrame(turn);
		turnAt = now;
		beatFrame(beat, now);
		const on = turnsOn(turns, now, beat.ms);
		looked(
			on > 1 || turns.late > beat.ms * LATE,
			turns.late + Math.max(0, on - 1) * beat.ms,
		);
		const [first] = queue;
		if (!first || first.at > now + beat.ms / 2) {
			ons += on;
			soon();
			return;
		}
		if (first.asks) {
			askBeat(beat, now);
			if (restNow(beat)) {
				ons += on;
				return;
			}
		}
		const began = performance.now();
		try {
			while (queue.length > 1 && queue[1]!.at <= now - beat.ms * BEHIND) {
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
			near.show();
			hearAll(k.says);
			near.ask();
			const took = performance.now() - began;
			lookAt += took;
			const work = took + k.work;
			// (More of the screen's turns since the one before it than a frame is
			// up for: those lost.)
			const gap = now - shownAt;
			ons += on;
			const n = ons - Math.max(1, Math.round(k.gap / beat.ms));
			ons = 0;
			if (gap < NOT_DRAWN_MS * 4) {
				// (The one before it was up all that while.)
				if (wasDark >= AS_BLACK) {
					tally.black += n;
				} else {
					tally.lost += n;
					tally.lostLate += k.late && n > 0 ? n : 0;
					tally.longest = Math.max(tally.longest, gap);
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
				beat: beat.ms,
				seen: k.at,
				work,
				late: k.late,
				asked: beat.asking ? undefined : beat.askedAt,
			});
			letGo(k);
			told(now);
			soon();
		} catch (error) {
			failed(error);
		}
	};
	raf = requestAnimationFrame(turn);

	return {
		here: near.here,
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
			soon();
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
			clearTimeout(lookNext);
			line.port1.close();
			queue.length = 0;
			near.drop();
		},
	};
};
