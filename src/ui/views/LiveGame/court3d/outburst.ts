import type { Gesture, RawEvent } from "./director.ts";
import type { Pt, Side } from "./geometry.ts";
import type { AnimName } from "./poses.ts";
import { hash01 } from "./stepper.ts";

// WHAT JUST HAPPENED TO HIM, AND WHAT HE SHOWS OF IT, with the game going on
// (see mood.ts for how a man feels at all: this is where the moods of a game
// being played come from; over a break and after the horn, acting.ts).
//
// From film (2025: ninety scorers and whistles seen close, two uncut
// quarters): nearly all of it is in his face and how he carries his head.
// After a basket with play on, four in five do nothing at all with their
// arms - they turn and get back. A finger at the man who found him, one time
// in six; three fingers up, and only for a moment, when he has a few of them
// going. A foul called on him, most walk away from it; one in four says
// something with his hands, low, a second or two, at the official who called
// it - an offensive foul, most of them. It is what has built up in a man
// that comes out: the third three in a row, the second call against him, the
// last minutes of a close one.
//
// So: what each thing that happens leaves in him adds up and wears off as
// the game goes on (see makeHearts); each thing that happens has the odds a
// man has of showing it with his arms, on film, and what is in him - and what
// he is like - moves them (see showing). The rest of the time it is only on
// his face. All of it worked out from the lines of the game so far, and who
// he is: the same on every device, wherever it is staged from.

// ---- what is in him --------------------------------------------------------

type Heart = {
	// Going well (makes in a row, a block); a grievance (misses, calls, the
	// ball lost): each fading.
	hot: number;
	sour: number;
	// (As of so many seconds of the game played.)
	at: number;
	fouls: number;
	// Threes in a row; and baskets of any kind, not one missed between them.
	threes: number;
	row: number;
};
// (How long it takes half of it to wear off: seconds of the game.)
const HOT_HALF = 150;
const SOUR_HALF = 120;
const MOST = 4;
// (What each basket in a row after his first has him going, till he misses.)
const ROW = 0.8;
// (What the game has swung by, over so long.)
const SWING_SECS = 150;

export type Hearts = {
	// On up to line `i` (not it): how things are as it comes.
	to: (i: number) => void;
	hot: (pid: number) => number;
	sour: (pid: number) => number;
	fouls: (pid: number) => number;
	threes: (pid: number) => number;
	// How far the game has gone a side's way of late (points).
	swing: (side: Side) => number;
	// How late and how close it is (0 to 1).
	crunch: () => number;
	// Seconds of the game played.
	played: () => number;
};
const MADE = /^(fg(AtRim|LowPost|MidRange|PutBack|TipIn)|tp)(AndOne)?$/;
const MISSED = /^miss(AtRim|LowPost|MidRange|PutBack|TipIn|Tp)$/;
export const makeHearts = (
	events: readonly (RawEvent | undefined)[],
	sideOf: (pid: number) => Side | undefined,
): Hearts => {
	const men = new Map<number, Heart>();
	let n = 0;
	let played = 0;
	let clock: number | undefined;
	let period = 1;
	const score: [number, number] = [0, 0];
	const swings: [number, number][] = [[0, 0]];
	const his = (pid: number): Heart => {
		let h = men.get(pid);
		if (!h) {
			h = { hot: 0, sour: 0, at: played, fouls: 0, threes: 0, row: 0 };
			men.set(pid, h);
		}
		const dt = played - h.at;
		if (dt > 0) {
			h.hot *= Math.exp((-Math.LN2 * dt) / HOT_HALF);
			h.sour *= Math.exp((-Math.LN2 * dt) / SOUR_HALF);
			h.at = played;
		}
		return h;
	};
	const add = (pid: unknown, hot: number, sour: number) => {
		if (typeof pid === "number") {
			const h = his(pid);
			h.hot = Math.max(0, Math.min(MOST, h.hot + hot));
			h.sour = Math.max(0, Math.min(MOST, h.sour + sour));
		}
	};
	const scored = (pid: unknown, points: number) => {
		const side = typeof pid === "number" ? sideOf(pid) : undefined;
		if (side !== undefined) {
			score[side] += points;
			swings.push([played, score[1] - score[0]]);
		}
	};
	const took = (e: RawEvent) => {
		if (e.type === "period" || e.type === "overtime") {
			period = typeof e.period === "number" ? e.period : period + 1;
			clock = undefined;
		}
		if (typeof e.clock === "number") {
			if (clock !== undefined && e.clock < clock) {
				played += clock - e.clock;
			}
			clock = e.clock;
		}
		const { type, pid } = e;
		if (MADE.test(type)) {
			const three = type.startsWith("tp");
			scored(pid, three ? 3 : 2);
			add(pid, three ? 1.2 : 1, 0);
			if (typeof pid === "number") {
				const h = his(pid);
				h.sour *= 0.5;
				h.threes = three ? h.threes + 1 : h.threes;
				h.row++;
			}
			if (type.endsWith("AndOne")) {
				add(e.pidFoul, 0, 0.6);
				if (typeof e.pidFoul === "number") {
					his(e.pidFoul).fouls++;
				}
			}
		} else if (MISSED.test(type)) {
			add(pid, -0.6, type === "missAtRim" ? 0.7 : 0.4);
			if (typeof pid === "number") {
				const h = his(pid);
				h.row = 0;
				if (type === "missTp") {
					h.threes = 0;
				}
			}
		} else if (type === "ft") {
			scored(pid, 1);
		} else if (type === "missFt") {
			add(pid, -0.2, 0.4);
		} else if (type === "tov") {
			add(pid, -0.5, 0.7);
		} else if (type === "stl") {
			add(pid, 0.6, -0.3);
			add(e.pidTov, -0.5, 0.7);
		} else if (type.startsWith("blk")) {
			add(pid, 0.7, -0.3);
		} else if (type.startsWith("pf")) {
			add(pid, 0, 0.6);
			if (typeof pid === "number") {
				his(pid).fouls++;
			}
		}
	};
	return {
		to: (i) => {
			for (; n < i && n < events.length; n++) {
				const e = events[n];
				if (e) {
					took(e);
				}
			}
		},
		// (However long since the last of them, he hasn't missed.)
		hot: (pid) => {
			const { hot, row } = his(pid);
			return Math.min(MOST, hot + ROW * Math.max(0, row - 1));
		},
		sour: (pid) => his(pid).sour,
		fouls: (pid) => his(pid).fouls,
		threes: (pid) => his(pid).threes,
		swing: (side) => {
			let k = swings.length - 1;
			while (k > 0 && swings[k]![0] > played - SWING_SECS) {
				k--;
			}
			const by = score[1] - score[0] - swings[k]![1];
			return side === 1 ? by : -by;
		},
		crunch: () => {
			const margin = Math.abs(score[0] - score[1]);
			const left = clock ?? 720;
			return period < 4
				? 0
				: Math.max(0, 1 - left / 420) *
						Math.max(0, Math.min(1, 1.5 - margin / 8));
		},
		played: () => played,
	};
};

// ---- the ways of showing it ------------------------------------------------

// How he is for it, from t0 to t1 (come on and gone again at its ends - see
// feltNow): how good it is, how worked up he is (see mood.ts); what his eyes
// and his head go to, and till when - a man, a spot, the nearest official;
// and what his head and his mouth do.
export type Felt = {
	t0: number;
	t1: number;
	joy: number;
	fire: number;
	at?: number | Pt | "ref";
	eyes?: number;
	// A shake of his head; nodding; words; a shout.
	does?: "shake" | "nod" | "talk" | "yell";
};
// What he feels at t, if anything (of his own, in order) - or felt, up to so
// long ago (ms).
export const feltAt = (
	felt: readonly Felt[],
	t: number,
	ago = 0,
): Felt | undefined => {
	let lo = 0;
	let hi = felt.length - 1;
	let at = -1;
	while (lo <= hi) {
		const mid = (lo + hi) >> 1;
		if (felt[mid]!.t0 <= t) {
			at = mid;
			lo = mid + 1;
		} else {
			hi = mid - 1;
		}
	}
	const f = felt[at];
	return f && t < f.t1 + ago ? f : undefined;
};
export type Way = {
	// With his arms (see director.ts Gesture): one of its own kinds, or as an
	// act has them, on the move.
	arm?: { kind: Gesture["kind"]; anim?: AnimName; both?: true; easy?: true };
	ms: readonly [number, number];
	does?: Felt["does"];
	// What he does it at.
	to?: "ref" | "mate" | "bench" | "house";
	// (More a sour man's way - see mood.ts ownMood - or a quiet one's: -1 to
	// 1.)
	sour?: number;
};
const upper = (anim: AnimName, one = false): Way["arm"] => ({
	kind: "as",
	anim,
	...(one ? {} : { both: true as const }),
});
export const WAYS = {
	// At the official: palms up at his sides; arms spread; straight up, he
	// never touched him; waved away.
	shrug: {
		arm: upper("protestShrug"),
		ms: [1100, 1700],
		does: "talk",
		to: "ref",
	},
	spread: {
		arm: upper("armsSpread"),
		ms: [1100, 1700],
		does: "talk",
		to: "ref",
		sour: 0.4,
	},
	upright: {
		arm: upper("protestUp"),
		ms: [900, 1300],
		does: "talk",
		to: "ref",
	},
	palms: {
		arm: upper("protest"),
		ms: [1000, 1500],
		does: "talk",
		to: "ref",
		sour: 0.3,
	},
	dismiss: {
		arm: upper("dismiss", true),
		ms: [800, 1000],
		to: "ref",
		sour: 0.8,
	},
	word: { ms: [1500, 2600], does: "talk", to: "ref", sour: 0.4 },
	stareRef: { ms: [1200, 2000], to: "ref", sour: 0.2 },
	// To himself.
	head: { arm: upper("headHands"), ms: [1200, 1900], sour: -0.2 },
	wipe: { arm: upper("faceWipe", true), ms: [1300, 2000], sour: -0.6 },
	clapHard: { arm: upper("clapHard"), ms: [800, 1000], sour: 0.6 },
	mine: { arm: upper("myBad", true), ms: [1000, 1400], to: "mate", sour: -0.7 },
	shake: { ms: [1100, 1600], does: "shake" },
	// Good.
	thanks: { arm: { kind: "point", easy: true }, ms: [800, 1200], to: "mate" },
	bench: { arm: { kind: "point" }, ms: [700, 1000], to: "bench" },
	three: { arm: { kind: "three" }, ms: [700, 1000] },
	low: { arm: upper("fistLow", true), ms: [700, 950], does: "yell" },
	fist: { arm: { kind: "fist" }, ms: [800, 1100], does: "yell" },
	flex: { arm: { kind: "flex" }, ms: [800, 1100], does: "yell", sour: 0.3 },
	flexBoth: { arm: upper("flex"), ms: [1000, 1500], does: "yell", sour: 0.3 },
	pound: { arm: { kind: "pound" }, ms: [900, 1200], does: "yell" },
	wag: { arm: upper("fingerWag", true), ms: [1000, 1400], sour: 0.5 },
	claps: { arm: upper("clapHard"), ms: [900, 1300], does: "yell" },
	yell: { ms: [900, 1300], does: "yell" },
	nod: { ms: [1000, 1500], does: "nod" },
	// The house: come on, up.
	raise: { arm: upper("crowdUp"), ms: [1900, 2700], does: "yell", to: "house" },
	raiseOne: { arm: upper("crowdUp", true), ms: [1600, 2200], to: "house" },
} as const satisfies Record<string, Way>;
export type WayName = keyof typeof WAYS;

// WHAT CAN HAPPEN TO HIM: how often his arms are in it, on film (`arms`:
// what is in him and what he is like aside); how often, when they are not,
// his head or his mouth is (`head`); which ways, how likely each; how good it
// is, how worked up; and what moves the odds - each of so much in him, going
// well (`hot`) or a grievance (`sour`), and the last minutes of a close one
// (`late`).
type Happening = {
	arms: number;
	head: number;
	ways: Partial<Record<WayName, number>>;
	small: Partial<Record<WayName, number>>;
	joy: number;
	fire: number;
	hot?: number;
	sour?: number;
	late?: number;
	// How soon it comes over him (ms).
	in: readonly [number, number];
};
const HAPPENINGS = {
	// A basket.
	made: {
		arms: 0.05,
		head: 0.12,
		ways: { low: 3, bench: 1.5, fist: 1, claps: 0.6, pound: 0.5 },
		small: { nod: 2, yell: 1 },
		joy: 0.3,
		fire: 0.3,
		hot: 0.95,
		late: 1.6,
		in: [350, 800],
	},
	three: {
		arms: 0.26,
		head: 0.15,
		ways: { three: 4, low: 1.5, bench: 1.5, fist: 0.8, pound: 0.4 },
		small: { nod: 2, yell: 1 },
		joy: 0.4,
		fire: 0.4,
		hot: 0.8,
		late: 1.6,
		in: [300, 700],
	},
	dunk: {
		arms: 0.24,
		head: 0.4,
		ways: { flex: 2, low: 2, fist: 1, pound: 1, claps: 0.6 },
		small: { yell: 3, nod: 1 },
		joy: 0.5,
		fire: 0.7,
		hot: 0.35,
		late: 1.2,
		in: [150, 450],
	},
	andOne: {
		arms: 0.36,
		head: 0.45,
		ways: { flexBoth: 2.5, low: 2, claps: 1.5, fist: 1, pound: 1 },
		small: { yell: 2, nod: 1 },
		joy: 0.55,
		fire: 0.7,
		hot: 0.35,
		late: 1.2,
		in: [250, 600],
	},
	// Found by a teammate, he says so.
	found: {
		arms: 0.17,
		head: 0,
		ways: { thanks: 1 },
		small: {},
		joy: 0.35,
		fire: 0.25,
		hot: 0.1,
		in: [400, 1000],
	},
	assist: {
		arms: 0.04,
		head: 0.05,
		ways: { thanks: 2, low: 1 },
		small: { nod: 1 },
		joy: 0.25,
		fire: 0.25,
		hot: 0.2,
		late: 1,
		in: [500, 1000],
	},
	// A shot missed - and one he never misses.
	missed: {
		arms: 0.025,
		head: 0.1,
		ways: { clapHard: 2, head: 1, wipe: 1 },
		small: { shake: 1 },
		joy: -0.25,
		fire: 0.25,
		sour: 0.5,
		late: 1.3,
		in: [300, 900],
	},
	blown: {
		arms: 0.09,
		head: 0.28,
		ways: { head: 3, clapHard: 2, wipe: 1 },
		small: { shake: 1 },
		joy: -0.5,
		fire: 0.45,
		sour: 0.4,
		late: 1.2,
		in: [250, 700],
	},
	// Missed with a man all over him, and no whistle.
	noCall: {
		arms: 0.14,
		head: 0.28,
		ways: { shrug: 3, spread: 2, palms: 2, clapHard: 0.6 },
		small: { word: 2, stareRef: 1.5, shake: 0.6 },
		joy: -0.45,
		fire: 0.6,
		sour: 0.5,
		late: 1,
		in: [250, 600],
	},
	missedFt: {
		arms: 0.02,
		head: 0.18,
		ways: { wipe: 1, clapHard: 1 },
		small: { shake: 1 },
		joy: -0.35,
		fire: 0.2,
		sour: 0.5,
		late: 1.2,
		in: [200, 500],
	},
	// A foul called on him; one with the ball his.
	called: {
		arms: 0.2,
		head: 0.35,
		ways: {
			shrug: 3,
			upright: 2,
			spread: 1.5,
			palms: 1.5,
			dismiss: 1,
			head: 0.7,
			wipe: 0.7,
		},
		small: { word: 2, stareRef: 1.5, shake: 1 },
		joy: -0.4,
		fire: 0.5,
		sour: 0.55,
		late: 0.9,
		in: [300, 700],
	},
	offensive: {
		arms: 0.62,
		head: 0.8,
		ways: { shrug: 4, spread: 2, palms: 2, head: 1, dismiss: 0.6 },
		small: { word: 2, stareRef: 1 },
		joy: -0.6,
		fire: 0.65,
		sour: 0.4,
		late: 0.6,
		in: [300, 650],
	},
	travel: {
		arms: 0.28,
		head: 0.4,
		ways: { shrug: 2, palms: 1.5, wipe: 1, clapHard: 0.8, mine: 0.8 },
		small: { word: 1, shake: 1.5 },
		joy: -0.45,
		fire: 0.4,
		sour: 0.5,
		late: 0.8,
		in: [350, 800],
	},
	// Fouled, and given it.
	fouled: {
		arms: 0.09,
		head: 0.2,
		ways: { claps: 3, flex: 1, low: 1 },
		small: { word: 2, nod: 1 },
		joy: 0.15,
		fire: 0.45,
		hot: 0.35,
		late: 1.2,
		in: [500, 1100],
	},
	// The ball off him; thrown away.
	stripped: {
		arms: 0.13,
		head: 0.3,
		ways: { shrug: 2, spread: 1.5, palms: 1, head: 0.8, clapHard: 0.7 },
		small: { word: 1.5, stareRef: 1, shake: 1 },
		joy: -0.5,
		fire: 0.5,
		sour: 0.5,
		late: 0.9,
		in: [300, 700],
	},
	threwAway: {
		arms: 0.16,
		head: 0.35,
		ways: { mine: 3, head: 1.5, clapHard: 1.5, wipe: 1 },
		small: { shake: 1 },
		joy: -0.5,
		fire: 0.35,
		sour: 0.4,
		late: 0.8,
		in: [350, 800],
	},
	stole: {
		arms: 0.03,
		head: 0.05,
		ways: { low: 1 },
		small: { yell: 1 },
		joy: 0.35,
		fire: 0.5,
		hot: 0.3,
		late: 1.2,
		in: [700, 1200],
	},
	blocked: {
		arms: 0.1,
		head: 0.35,
		ways: { wag: 1, flex: 1.5, low: 2, pound: 1 },
		small: { yell: 1 },
		joy: 0.45,
		fire: 0.7,
		hot: 0.35,
		late: 1.2,
		in: [350, 700],
	},
	// A three in his face; dunked on.
	beaten: {
		arms: 0.02,
		head: 0.1,
		ways: { clapHard: 1, head: 1 },
		small: { shake: 1 },
		joy: -0.25,
		fire: 0.3,
		sour: 0.4,
		late: 1.3,
		in: [400, 900],
	},
	// The house in it, his side on a run.
	house: {
		arms: 0.3,
		head: 0,
		ways: { raise: 3, raiseOne: 1 },
		small: {},
		joy: 0.7,
		fire: 0.9,
		late: 0.8,
		in: [600, 1200],
	},
} as const satisfies Record<string, Happening>;
export type What = keyof typeof HAPPENINGS;

// ---- what he does about it -------------------------------------------------

// (What he is like, the same all his life: how much of it he lets show - as
// his mood has it, see mood.ts ownMood - and sour or quiet with it.)
const showsIt = (pid: number) => hash01(pid, 601) * 2 - 1;
const sourOne = (pid: number) => hash01(pid, 602) * 2 - 1;
const EXPRESSIVE = 1.15;
const odds = (p: number, by: number) => {
	const x = p * Math.exp(by);
	return x / (1 - p + x);
};
// HIS OWN WAY OF IT: of those there are, one or two are his - far likelier
// than the rest, whichever they are to begin with.
const HIS_OWN = 5;
const wayFor = (
	pid: number,
	ways: Partial<Record<WayName, number>>,
	u: number,
): WayName | undefined => {
	const names = Object.keys(ways) as WayName[];
	const sour = sourOne(pid);
	const his = names.map((w) => {
		const way: Way = WAYS[w];
		const k = hash01(
			pid * 31 + 7,
			w.length * 97 + w.charCodeAt(0) * 7 + w.charCodeAt(w.length - 1),
		);
		return ways[w]! * Math.exp(HIS_OWN * (k - 0.5) + (way.sour ?? 0) * sour);
	});
	let x = u * his.reduce((a, b) => a + b, 0);
	for (const [k, w] of names.entries()) {
		x -= his[k]!;
		if (x <= 0) {
			return w;
		}
	}
	return names.at(-1);
};

export type Shown = {
	joy: number;
	fire: number;
	// How soon, and with what (none: his face alone).
	wait: number;
	way?: WayName;
	small?: WayName;
};
// `line`: which line of the game it is (what he does about it is his, and
// that moment's: no luck of the game's own).
export const showing = (
	what: What,
	pid: number,
	line: number,
	hearts: Pick<Hearts, "hot" | "sour" | "crunch" | "fouls">,
	// (More or less of a thing than most: his fifth foul, his third three.)
	more = 0,
): Shown => {
	const h: Happening = HAPPENINGS[what];
	const late = hearts.crunch();
	const stirred =
		(h.hot ?? 0) * (hearts.hot(pid) - 0.6) +
		(h.sour ?? 0) * (hearts.sour(pid) - 0.6) +
		(h.late ?? 0) * late +
		more;
	const by = EXPRESSIVE * showsIt(pid) + stirred;
	const roll = (k: number) => hash01(pid * 17 + k, line * 13 + what.length);
	const up = Math.max(-0.3, Math.min(1.2, 0.3 * stirred));
	const shown: Shown = {
		joy: Math.max(-1, Math.min(1, h.joy * (1 + up))),
		fire: Math.max(0, Math.min(1, h.fire * (1 + 0.6 * up) + 0.2 * late)),
		wait: h.in[0] + (h.in[1] - h.in[0]) * roll(3),
	};
	if (roll(1) < odds(h.arms, by)) {
		shown.way = wayFor(pid, h.ways, roll(2));
	}
	if (roll(4) < (h.head === 0 ? 0 : odds(h.head, by))) {
		shown.small = wayFor(pid, h.small, roll(5));
	}
	return shown;
};
// (How long he is at a way of it.)
export const lasts = (way: Way, pid: number, line: number): number =>
	way.ms[0] + (way.ms[1] - way.ms[0]) * hash01(pid * 11 + 5, line);
// (And how long it stays on his face: longer the more of it there is.)
export const lingers = (shown: Pick<Shown, "joy" | "fire">): number =>
	1300 + 3200 * Math.max(0, Math.abs(shown.joy) - 0.15) + 900 * shown.fire;
