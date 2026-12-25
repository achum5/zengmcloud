import {
	askBeat,
	beatFrame,
	makeScreenBeat,
	makeScreenTurns,
	restNow,
	turnsOn,
	USUAL_BEAT_MS,
} from "../screenBeat.ts";

// THE SCREEN'S TURNS, for whoever shows it the court's frames (see
// onScreen.ts): one after another, each told as near to when it came round as
// can be.
//
// ON THE PAGE they are the browser's own (requestAnimationFrame), and only as
// punctual as the page: whatever it is at when the screen comes round - its
// play-by-play drawn again, its memory cleared - the turn waits for, and what
// is shown in one begun 10 ms late misses the screen: the picture before it up
// twice as long, once a second or so through a whole game on Alex's iPhone
// (12-25), with a quarter of a second of finished frames in hand.
//
// ON A THREAD OF ITS OWN (see screenThread.ts) nothing holds them up - but what
// a browser there takes for the screen's turns need not be them (Safari's: a
// timer, 15 ms). The page still sees them come round, now and then late: so it
// watches them, with nothing to draw in them, and gives its word as each comes
// (watchTurns). A turn is begun there at that word - and one the page is late
// with, by the clock, from when the ones before it were (heardTurns). Neither
// does alone: by the clock only, Alex's iPhone woke that thread late 25 to 40
// times in ten seconds (12-25), in which the page itself was late 5 times.

export type Turns = {
	// How often they come (ms), as far as the court is to know, and when that
	// was last looked at (undefined: being looked at now).
	beat: () => number;
	asked: () => number | undefined;
	// The court wants to know: whether to leave this one, nothing drawn in it
	// (see screenBeat.ts).
	rest: (now: number) => boolean;
	// `turn`, each time one comes: when it was, how many since the last (of so
	// many ms: see `beat`), how late it is begun.
	run: (turn: (now: number, on: number, late: number) => void) => void;
	// `then`, once what the turn now put on the canvas is on its way to the
	// screen: on its own, soon after.
	soon: (then: () => void) => void;
	// (There is something to show again - or has been nothing a while.)
	wanted: (on: boolean) => void;
	// How they came, since last asked: for the log.
	told?: () => string;
	stop: () => void;
};

export const pageTurns = (): Turns => {
	const beat = makeScreenBeat();
	const turns = makeScreenTurns();
	// (A message of its own, heard after.)
	const line = new MessageChannel();
	let raf = 0;
	return {
		beat: () => beat.ms,
		asked: () => (beat.asking ? undefined : beat.askedAt),
		rest: (now) => {
			askBeat(beat, now);
			return restNow(beat);
		},
		run: (turn) => {
			const go = (now: number) => {
				raf = requestAnimationFrame(go);
				beatFrame(beat, now);
				const on = turnsOn(turns, now, beat.ms);
				turn(now, on, turns.late);
			};
			raf = requestAnimationFrame(go);
		},
		soon: (then) => {
			line.port1.onmessage = () => {
				then();
			};
			line.port2.postMessage(0);
		},
		wanted: () => {},
		stop: () => {
			line.port1.close();
			cancelAnimationFrame(raf);
		},
	};
};

// WHEN THEY ARE, from how they came to the page: one of them (`at`, the page's
// clock), and how long from each to the next.
export type TurnsAre = { at: number; every: number };

// Told by the last so many. (How far apart: the middle one of them, if nearly
// all are about as far - on a page too busy to tell, as before. When: not the
// earliest come - after one missed Safari has one that is no turn of the
// screen's -, but earlier than most, as they come late and never early.)
const LAST = 32;
const FEWEST = 6;
// (Looked at again after so many more.)
const AGAIN_AFTER = 8;
const ABOUT = 0.16;
const EARLIER = 0.25;
// (Of a turn, this much of it before the last known to come: taken for early,
// not for one late.)
const EARLY = 0.3;
// (Further apart than this: out of sight, or the page stuck.)
const BREAK_MS = 250;
// (The rates a screen has, taken for exactly them this near.)
const RATES_MS = [1000 / 30, USUAL_BEAT_MS, 1000 / 120];
const EXACTLY = 0.05;
const of = (sorted: readonly number[], share: number) =>
	sorted[Math.min(sorted.length - 1, Math.floor(sorted.length * share))]!;

export const makeTurnsAre = () => {
	const times: number[] = [];
	let at = Number.NaN;
	let every = USUAL_BEAT_MS;
	let since = 0;
	return (now: number): TurnsAre => {
		if (now - (times.at(-1) ?? now) > BREAK_MS) {
			times.length = 0;
		}
		times.push(now);
		if (Number.isNaN(at)) {
			at = now;
		}
		if (times.length > LAST) {
			times.shift();
			since += 1;
			if (since < AGAIN_AFTER) {
				return { at, every };
			}
		}
		since = 0;
		if (times.length > FEWEST) {
			const gaps = times
				.slice(1)
				.map((t, i) => t - times[i]!)
				.sort((a, b) => a - b);
			const mid = of(gaps, 0.5);
			if (
				of(gaps, 0.9) < mid * (1 + ABOUT) &&
				of(gaps, 0.1) > mid * (1 - ABOUT)
			) {
				every =
					RATES_MS.find((ms) => Math.abs(mid - ms) < ms * EXACTLY) ??
					(times.at(-1)! - times[0]!) /
						Math.round((times.at(-1)! - times[0]!) / mid);
			}
		}
		const off = times
			.map((t) => {
				const x = (((t - at) % every) + every) % every;
				return x > every * (1 - EARLY) ? x - every : x;
			})
			.sort((a, b) => a - b);
		at += of(off, EARLIER);
		// (The one nearest now.)
		at += Math.round((now - at) / every) * every;
		return { at, every };
	};
};

// THE PAGE'S SIDE: watches them, and gives its word as each comes: when it was,
// and when that is said. (`came`: each of them, how late it is begun.)
export type TurnCame = TurnsAre & { said: number };
export const watchTurns = (
	say: (m: TurnCame) => void,
	came?: (now: number, on: number, late: number, every: number) => void,
): (() => void) => {
	const are = makeTurnsAre();
	const turns = makeScreenTurns();
	let raf = 0;
	const go = (now: number) => {
		raf = requestAnimationFrame(go);
		const { at, every } = are(now);
		say({ at, every, said: performance.now() });
		const on = turnsOn(turns, now, every);
		came?.(now, on, turns.late, every);
	};
	raf = requestAnimationFrame(go);
	return () => {
		cancelAnimationFrame(raf);
	};
};

// AND ON A THREAD OF ITS OWN: each begun at the page's word of it - or, that
// not come this long after the turn did (ms), without: the page is at something
// else, and there is all the rest of the turn left for the picture to get to
// the screen before the next.
const WAIT_MS = 4;
// (A timer rounds down to a whole ms, and so may the clock.)
const NEARLY_MS = 1.5;
// (What is to be done between this turn and the next: this long after it.)
const BETWEEN_MS = 1;
// (Further apart than this, frames that far apart are the most it asks for:
// see screenBeat.ts.)
const HELD_BEAT_MS = 25;
// (A timer, or a word on its way, longer than this: told of in the log.)
const LONG_MS = 5;
const makeWaits = () => {
	let n = 0;
	let most = 0;
	return {
		add: (ms: number) => {
			most = Math.max(most, ms);
			n += ms > LONG_MS ? 1 : 0;
		},
		told: () => {
			const text = `${n} over ${LONG_MS} ms, at the most ${Math.round(most)}`;
			n = 0;
			most = 0;
			return text;
		},
	};
};

export const heardTurns = (
	// (The page's clock, here.)
	clock: () => number,
): Turns & { hear: (m: TurnCame) => void } => {
	const turns = makeScreenTurns();
	let are: TurnsAre = { at: clock(), every: USUAL_BEAT_MS };
	let heardAt = -Infinity;
	let last = -Infinity;
	let turn: ((now: number, on: number, late: number) => void) | undefined;
	let timer: ReturnType<typeof setTimeout> | undefined;
	let dueAt = 0;
	let wanted = false;
	// (For the log: begun at the page's word and without; how long the words
	// were on their way; how late the timers here come - and the one after a
	// turn, that waits for the canvas to be taken as well.)
	let atWord = 0;
	let without = 0;
	const words = makeWaits();
	const timers = makeWaits();
	const after = makeWaits();
	// WHAT IS TO BE DONE BETWEEN THIS TURN AND THE NEXT, by a timer set in the
	// turn: Safari takes the canvas to the screen before that comes. (Never by a
	// message to itself, what the page goes by there: Safari takes that by way
	// of the page's own thread, whatever it is at.)
	let inTurn = false;
	let then: (() => void) | undefined;
	let betweenAt = 0;
	const between = () => {
		if (betweenAt > 0) {
			after.add(clock() - betweenAt);
			betweenAt = 0;
		}
		const f = then;
		then = undefined;
		f?.();
	};
	const beat = () => (are.every > HELD_BEAT_MS ? are.every : USUAL_BEAT_MS);
	// (The latest of them to have come by `t`.)
	const by = (t: number) =>
		are.at + Math.floor((t - are.at) / are.every) * are.every;
	// The turn that has come, if it is one not had yet.
	const take = (now: number, at: number): boolean => {
		if (!turn || at < last + are.every / 2) {
			return false;
		}
		last = at;
		const on = turnsOn(turns, at, beat());
		inTurn = true;
		turn(at, on, Math.max(0, now - at));
		inTurn = false;
		if (then) {
			betweenAt = clock() + BETWEEN_MS;
			setTimeout(between, BETWEEN_MS);
		}
		return true;
	};
	// The next one, should there be no word of it.
	const next = () => {
		clearTimeout(timer);
		timer = undefined;
		if (!wanted || !turn) {
			return;
		}
		const now = clock();
		const at = Math.max(
			by(now + NEARLY_MS - WAIT_MS),
			by(last + are.every * 1.5),
		);
		dueAt = at + WAIT_MS;
		timer = setTimeout(go, Math.max(0, Math.ceil(dueAt - now)));
	};
	const go = () => {
		const now = clock();
		timers.add(now - dueAt);
		if (take(now, by(now + NEARLY_MS - WAIT_MS))) {
			without += 1;
		}
		next();
	};
	return {
		hear: ({ at, every, said }) => {
			are = { at, every };
			heardAt = clock();
			words.add(heardAt - said);
			// (One of a while ago, this thread held up and many of them waiting:
			// not what tells of the turn there is now.)
			if (
				wanted &&
				heardAt - said < every / 2 &&
				take(heardAt, by(heardAt + NEARLY_MS))
			) {
				atWord += 1;
				next();
			}
		},
		beat,
		// (The page has nothing of ours to draw in them: how far apart they come
		// to it is how often the screen asks.)
		asked: () => heardAt,
		rest: () => false,
		run: (f) => {
			turn = f;
			next();
		},
		soon: (f) => {
			then = f;
			if (!inTurn) {
				setTimeout(between, 0);
			}
		},
		wanted: (on) => {
			if (on !== wanted) {
				wanted = on;
				next();
			}
		},
		told: () => {
			const text = `begun at the page's word ${atWord}, without it ${without} (a word on its way: ${words.told()}; its clock late: ${timers.told()}; the canvas taken after a turn: ${after.told()})`;
			atWord = 0;
			without = 0;
			return text;
		},
		stop: () => {
			turn = undefined;
			then = undefined;
			clearTimeout(timer);
			timer = undefined;
		},
	};
};
