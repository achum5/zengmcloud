// THE BENCH AS REAL BENCHES ARE (Alex 2026-12-01: "make them look like real
// humans on the bench like irl nba players do"), from his 1080p game
// videos, bench by bench, possession by possession:
//
// - Watching the play, every man sat, each his own way and holding it for
//   a good while - most bent forward, forearms on their thighs, hands
//   together between their knees; others with their arms folded on their
//   knees, sat back with them folded, a hand at the chin, hands on the
//   knees, slumped back - their heads on the ball. Now and then two next to
//   each other talk, one turned to the other.
// - His team's basket: a man or two clap, or pump a fist, sat where they
//   are. A three, a dunk, an and-one, a block: some of the bench up out of
//   their chairs - arms up, pointing out at the man who did it, a fist, a
//   clap, hands on heads, a towel swung round over his head - and the
//   rest clapping or thrown back in their chairs, each a beat apart; then
//   all sat again.
// - The other team's: nothing from most of them; a man with his hands on
//   his head, or his head dropped.
// - Now and then a man down beside his chair for his bottle and a drink,
//   or back for his towel off his chair and his face wiped with it (see
//   benchHeld.ts) - more of it with the ball dead (the walk to the line, a
//   substitution, the walk to a timeout), and a stretch then, a face wiped
//   with his hands, more of them talking.
//
// All of it a pure function of the game's time (and the man): the same
// at the same moment however it is got to (a replay, a seek, the frame
// made ahead - see momentAt).

import { clipFrom } from "./withinShot.ts";
import type { CourtTimeline, Fx } from "./director.ts";
import type { Blend } from "./evaluate.ts";
import { switchedAt } from "./geometry.ts";
import { loopPhase as loopTime } from "./loopTime.ts";
import { ANIMS, type AnimName } from "./poses.ts";

// HOW EACH SITS WATCHING, and how often (out of the weights' sum).
const WAYS: [AnimName, number][] = [
	["benchLean", 30],
	["benchFold", 12],
	["benchBack", 11],
	["benchChin", 11],
	["benchKnees", 12],
	["benchSlump", 9],
	["sit", 15],
];
const WAYS_SUM = WAYS.reduce((s, [, w]) => s + w, 0);
// Every way of sitting a bench man watches in, and the talking and the
// nodding along: held still a long while (made ready again only every so
// many frames on the card - see gpu/scene.ts SLOW_ANIMS).
export const BENCH_WATCHING: ReadonlySet<AnimName> = new Set([
	...WAYS.map(([a]) => a),
	"benchTalk",
	"benchNod",
]);
// And all the bench's that are sat in the chair (not seen in the floor's
// shine: see gpu/scene.ts SAT_ANIMS).
export const BENCH_SAT: ReadonlySet<AnimName> = new Set([
	...BENCH_WATCHING,
	"benchClap",
	"benchFist",
	"benchJolt",
	"benchHead",
	"benchDrop",
	"benchStretch",
	"benchWipe",
	"benchDrink",
	"benchTowel",
	"benchThree",
	"benchPoint",
	"benchSwat",
	"benchProtest",
	"benchTravel",
]);

// How long he keeps one way of sitting before he shifts (game ms): his own
// length, somewhere between these.
const WAY_MIN = 16_000;
const WAY_MAX = 42_000;
// Shifting from one way to the next, and into and out of anything he does
// sat or up (ms).
const WAY_EASE = 900;
const ACT_EASE = 380;
// (Up out of his chair and back down into it; round to the man next to him
// and back - from as far round the other way as the ball can have him.)
const UP_EASE = 450;
const TALK_EASE = 750;
const easeOf = (d: { up?: boolean; look?: number }): number =>
	d.up ? UP_EASE : d.look !== undefined ? TALK_EASE : ACT_EASE;

// A number 0 to 1 for these, the same every time.
const hash = (a: number, b: number, c = 0): number => {
	let h = Math.imul(a | 0, 0x27d4eb2d) ^ Math.imul(b | 0, 0x165667b1);
	h = Math.imul(h ^ (c | 0), 0x9e3779b1);
	h ^= h >>> 15;
	h = Math.imul(h, 0x85ebca77);
	h ^= h >>> 13;
	return (h >>> 0) / 4294967296;
};

const wayPick = (r: number): AnimName => {
	let x = r * WAYS_SUM;
	for (const [a, w] of WAYS) {
		x -= w;
		if (x < 0) {
			return a;
		}
	}
	return WAYS[0]![0];
};

// His way of sitting at t: which, from when; and the one before it.
const wayAt = (pid: number, t: number) => {
	const len = WAY_MIN + hash(pid, 11) * (WAY_MAX - WAY_MIN);
	const off = hash(pid, 12) * len;
	const k = Math.floor((t + off) / len);
	return {
		anim: wayPick(hash(pid, 13, k)),
		from: k * len - off,
		was: wayPick(hash(pid, 13, k - 1)),
	};
};

// Where he is in a loop: on the picture's own time (see scene.ts benchPhase, and
// loopTime.ts for how), each man in his own time.
export const loopPhase = (anim: AnimName, now: number, pid: number): number => {
	const seed = (Math.abs(pid) * 0.37) % 1;
	return ANIMS[anim].kind === "loop"
		? loopTime(anim, now, seed)
		: (now / 1000) * 0.25 + seed;
};

// HOW HE IS WATCHING at t, nothing else on: his way of sitting, shifted
// into over a moment from the last.
export const benchWatching = (
	pid: number,
	t: number,
	now: number,
): { anim: AnimName; phase: number; from?: Blend } => {
	const w = wayAt(pid, t);
	const u = (t - w.from) / WAY_EASE;
	const st = { anim: w.anim, phase: loopPhase(w.anim, now, pid) };
	if (u >= 1 || w.was === w.anim) {
		return st;
	}
	const e = 1 - Math.max(0, u);
	return {
		...st,
		from: {
			anim: w.was,
			phase: loopPhase(w.was, now, pid),
			w: e * e * (3 - 2 * e),
		},
	};
};

// SAT IN THE HUDDLE at a break (see director.ts toHuddles), on the bench's
// own chairs, listening to the coach: each his own way of it - bent forward
// on their knees, one nodding along, a hand at the chin. And the first two
// of them there, with the time for it: one has a drink, the other wipes his
// face with his towel - done with it as they get up.
const HUDDLE_LISTENING: AnimName[] = [
	"benchLean",
	"benchNod",
	"benchKnees",
	"benchLean",
	"benchChin",
];
const HUDDLE_DOING: [AnimName, number][] = [
	["benchDrink", 2600],
	["benchTowel", 2800],
];
export type HuddleSeat = { pid: number; t0: number; t1: number };
export type HuddleWay = { anim: AnimName; long?: number };
// What each of the five does (`key`: which break it is, sat from t0 to t1).
export const huddleWays = (
	seats: readonly HuddleSeat[],
	key: number,
): Map<number, HuddleWay> => {
	const n = HUDDLE_LISTENING.length;
	const by = Math.floor(hash(key, 31) * n);
	const out = new Map<number, HuddleWay>(
		seats.map(({ pid }, i) => [pid, { anim: HUDDLE_LISTENING[(by + i) % n]! }]),
	);
	const first = [...seats].sort((a, b) => a.t0 - b.t0);
	const swap = hash(key, 32) < 0.5 ? 0 : 1;
	for (const [i, s] of first.slice(0, HUDDLE_DOING.length).entries()) {
		const [anim, long] = HUDDLE_DOING[(i + swap) % HUDDLE_DOING.length]!;
		if (s.t1 - s.t0 >= long) {
			out.set(s.pid, { anim, long });
		}
	}
	return out;
};
export const huddleSitting = (
	{ anim, long }: HuddleWay,
	{ pid, t1 }: HuddleSeat,
	t: number,
): { anim: AnimName; phase: number } => {
	// (Listening till it is time for it.)
	const now = long !== undefined && t < t1 - long ? "benchKnees" : anim;
	return {
		anim: now,
		phase:
			long !== undefined && now === anim
				? Math.min(1, (t - t1 + long) / long)
				: loopPhase(now, t, pid),
	};
};

// ---- what the game gives them to react to -------------------------------------

// WHAT HAPPENED, for one bench: its team's basket (an ordinary one, a
// three, a dunk, an and-one), its block, a charge it drew, a travel called
// on the other team; or the other team's basket, a foul called on its own
// team, one of its own shots missed.
type Kind =
	| "make"
	| "three"
	| "dunk"
	| "andOne"
	| "block"
	| "charge"
	| "stop"
	| "travel"
	| "theirs"
	| "foul"
	| "miss";
// Each play the bench reacts to, in order, and how much it means to that
// bench (0, nothing, to 1 and over, everything): the play itself, and the
// moment of the game it comes in - the score, the period, the clock, a run,
// the lead changing hands, the man who did it (see heatOf).
type Play = { t: number; kind: Kind; heat: number };
// How much each means on its own: an ordinary basket next to nothing;
// a three, a dunk, an and-one, a block, a charge drawn, a stop (the shot
// clock run out on them), more - a dunk on somebody most; the other team's
// next to nothing, but for the moment (see heatOf).
const KIND_HEAT: Record<Kind, number> = {
	make: 0.08,
	three: 0.28,
	dunk: 0.34,
	andOne: 0.42,
	block: 0.32,
	charge: 0.36,
	stop: 0.3,
	travel: 0.16,
	theirs: 0.04,
	foul: 0.14,
	miss: 0,
};
const POSTER = 0.22;
// (Through a man who went up with him, on top of it: all of them up.)
const THROUGH = 0.12;
// THE MOMENT: from the footage, a bench sits through most of a game -
// claps for a three, up for a dunk on somebody - and is on its feet and
// going for everything in a close finish; a run, the lead taken, a shot at
// the buzzer bring it up; well ahead it is easy about its starters'
// baskets and goes wild for its deep bench's, the last of a blowout; well
// behind it hardly moves.
const CLUTCH = { clock: 120, margin: 6, heat: 0.45 };
const LATE = { clock: 300, margin: 8, heat: 0.22 };
const RUN = [
	[12, 0.25],
	[8, 0.15],
] as const;
const AHEAD = 18;
const BEHIND = -15;
const PARTY = { lead: 15, heat: 0.45 };
// The scoreboard at t (see director's `board`) for one team: its lead, the
// period, the seconds left in it; and its run - its points since the other
// team last scored.
type Stand = { lead: number; period: number; clock: number; run: number };
const standAt = (
	tl: CourtTimeline,
	team: 0 | 1,
	t: number,
): Stand | undefined => {
	const b = tl.board;
	if (!b?.length) {
		return undefined;
	}
	let lo = 0;
	let hi = b.length - 1;
	let k = 0;
	while (lo <= hi) {
		const mid = (lo + hi) >> 1;
		if (b[mid]![0] <= t) {
			k = mid;
			lo = mid + 1;
		} else {
			hi = mid - 1;
		}
	}
	const row = b[k]!;
	const own = team === 0 ? 1 : 2;
	const opp = team === 0 ? 2 : 1;
	let j = k;
	while (j > 0 && b[j - 1]![opp] === row[opp]) {
		j--;
	}
	return {
		lead: row[own] - row[opp],
		period: row[3],
		clock: row[4],
		run: row[own] - b[j]![own],
	};
};
// The men who started (on the floor at the opening tip), and when each was
// first on it.
const startOf = new WeakMap<CourtTimeline, number>();
const firstOn = (tl: CourtTimeline, pid: number): number =>
	tl.tracks.get(pid)?.shown.find(([, on]) => on)?.[0] ?? Infinity;
const starter = (tl: CourtTimeline, pid: number): boolean => {
	let t0 = startOf.get(tl);
	if (t0 === undefined) {
		t0 = Infinity;
		for (const tr of tl.tracks.values()) {
			const on = tr.shown.find(([, x]) => x)?.[0];
			if (on !== undefined && on > -Infinity && on < t0) {
				t0 = on;
			}
		}
		startOf.set(tl, t0);
	}
	return firstOn(tl, pid) <= t0 + 2000;
};
// HOW MUCH A PLAY MEANS to a bench, the moment it comes in.
const heatOf = (
	tl: CourtTimeline,
	team: 0 | 1,
	kind: Kind,
	t: number,
	o: {
		pts?: number;
		poster?: boolean;
		through?: boolean;
		pid?: number;
		first?: boolean;
	},
): number => {
	let h =
		KIND_HEAT[kind] +
		(o.poster ? (kind === "theirs" ? 0.08 : POSTER) : 0) +
		(o.through && kind === "dunk" ? THROUGH : 0);
	const s = standAt(tl, team, t);
	if (!s) {
		// (An older saved game: the building's own read of the finish.)
		const tension = tl.tension.findLast(([at]) => at <= t)?.[1] ?? 0;
		return h + (tension >= 1 ? CLUTCH.heat : tension > 0 ? LATE.heat : 0);
	}
	const mine = kind !== "theirs" && kind !== "foul" && kind !== "miss";
	const late = s.period >= 4;
	const was = s.lead;
	const pts = o.pts ?? 0;
	const now = was + (kind === "theirs" ? -pts : mine ? pts : 0);
	// (A call matters less than a basket, close and late - a man or two up
	// about it, not the bench.)
	const share = kind === "foul" || kind === "travel" ? 0.5 : 1;
	if (late && s.clock <= CLUTCH.clock && Math.abs(was) <= CLUTCH.margin) {
		h += CLUTCH.heat * share;
	} else if (late && s.clock <= LATE.clock && Math.abs(was) <= LATE.margin) {
		h += LATE.heat * share;
	} else if (s.period >= 3 && Math.abs(was) <= 4) {
		h += 0.05 * share;
	}
	// The lead taken, or the game tied - or lost.
	if (pts > 0 && Math.sign(was) !== Math.sign(now)) {
		h += late ? 0.25 : 0.1;
	}
	// On a run (its own baskets).
	if (mine && pts > 0) {
		const run = s.run + pts;
		for (const [n, add] of RUN) {
			if (run >= n) {
				h += add;
				break;
			}
		}
	}
	// A basket at the buzzer.
	if (pts > 0 && s.clock <= 1.5) {
		h += 0.35;
	}
	// Early on, it is early.
	if (mine && s.period === 1 && s.clock > 480) {
		h -= 0.08;
	}
	// A blowout: easy about it ahead, all but dead behind - but for the deep
	// bench's baskets at the end of one, the starters up for every one.
	if (was >= AHEAD) {
		h -= 0.12;
	}
	if (was <= BEHIND) {
		h -= 0.25;
	}
	if (
		mine &&
		pts > 0 &&
		late &&
		was >= PARTY.lead &&
		o.pid !== undefined &&
		!starter(tl, o.pid)
	) {
		h += PARTY.heat;
	}
	// A man off the bench's first basket of the night.
	if (mine && o.first && o.pid !== undefined && !starter(tl, o.pid)) {
		h += 0.1;
	}
	return Math.max(0, h);
};
const playsOf = new WeakMap<CourtTimeline, [Play[], Play[]]>();
const plays = (tl: CourtTimeline, team: 0 | 1): Play[] => {
	let p = playsOf.get(tl);
	if (!p) {
		p = [[], []];
		const fx: Fx[] = tl.fx;
		const scored = new Set<number>();
		let missed = -Infinity;
		for (let k = 0; k < fx.length; k++) {
			const f = fx[k]!;
			const add = (
				side: 0 | 1,
				kind: Kind,
				o: Parameters<typeof heatOf>[4] = {},
			) =>
				p![side].push({ t: f.t, kind, heat: heatOf(tl, side, kind, f.t, o) });
			if (f.kind === "cheer" && f.team !== undefined) {
				// (Its roar says what it was, on its heels.)
				const roar = fx.find(
					(g) =>
						g.kind === "roar" && g.team === f.team && Math.abs(g.t - f.t) < 400,
				);
				const kind: Kind = roar?.what ?? "make";
				const dunk =
					kind === "dunk"
						? fx.find(
								(g) => g.kind === "dunk" && g.big && Math.abs(g.t - f.t) < 800,
							)
						: undefined;
				const poster = dunk !== undefined;
				const through = dunk?.on !== undefined;
				const first = f.pid !== undefined && !scored.has(f.pid);
				if (f.pid !== undefined) {
					scored.add(f.pid);
				}
				const o = {
					pts: kind === "three" ? 3 : 2,
					poster,
					through,
					pid: f.pid,
					first,
				};
				add(f.team, kind, o);
				// (Theirs: a three, a dunk, an and-one a little more.)
				add(f.team === 0 ? 1 : 0, "theirs", {
					...o,
					poster: roar !== undefined,
				});
			} else if (f.kind === "block" && f.team !== undefined) {
				add(f.team, "block", {
					// (Run down from behind for it, as good as on somebody.)
					poster: f.big || f.on !== undefined,
				});
			} else if (f.kind === "whistle" && f.team !== undefined) {
				// (`team` gets the ball.)
				const them = f.team === 0 ? 1 : 0;
				if (f.call === "offensive") {
					add(f.team, "charge");
				} else if (f.call === "travel") {
					add(f.team, "travel");
				} else if (f.call === "clock") {
					// (A stop: the clock run out on them, or no inbound in
					// five seconds.)
					add(f.team, "stop");
				} else if (
					f.call === "foul" ||
					f.call === "shootingFoul" ||
					f.call === "andOne"
				) {
					add(them, "foul");
				}
			} else if (
				f.kind === "clank" &&
				f.rim !== undefined &&
				f.t - missed > 1500
			) {
				// (Its first off the rim - the rim of the end the team that
				// missed attacks, the baskets switched after halftime: see
				// geometry.ts.)
				missed = f.t;
				add(switchedAt(tl, f.t) ? (f.rim === 0 ? 1 : 0) : f.rim, "miss");
			}
		}
		for (const list of p) {
			list.sort((a, b) => a.t - b.t);
		}
		playsOf.set(tl, p);
	}
	return p[team];
};
// The last at or before t, as an index.
const lastAt = <T extends { t: number }>(list: T[], t: number): number => {
	let lo = 0;
	let hi = list.length - 1;
	let at = -1;
	while (lo <= hi) {
		const mid = (lo + hi) >> 1;
		if (list[mid]!.t <= t) {
			at = mid;
			lo = mid + 1;
		} else {
			hi = mid - 1;
		}
	}
	return at;
};
const calmOf = new WeakMap<CourtTimeline, { t: number; t1: number }[]>();
const deadSpan = (tl: CourtTimeline, t: number): boolean => {
	let c = calmOf.get(tl);
	if (!c) {
		c = (tl.calm ?? []).map(([t0, t1]) => ({ t: t0, t1 }));
		calmOf.set(tl, c);
	}
	const k = lastAt(c, t);
	return k >= 0 && t < c[k]!.t1;
};

// ---- what he does ---------------------------------------------------------------

// Something he does over a span: its anim, from when to when (game ms) -
// a loop's phase on the picture's own time - and his head turned (degrees: see
// PlayerState.look) or the whole of it the other way round.
export type BenchDoing = {
	anim: AnimName;
	t0: number;
	t1: number;
	look?: number;
	mirror?: boolean;
	// Up out of his chair for it.
	up?: boolean;
};

// HIS REACTION TO A PLAY (or none).
// (How long each takes, ms.)
const LONG: Partial<Record<AnimName, number>> = {
	benchClap: 1700,
	benchFist: 1500,
	benchJolt: 1900,
	benchHead: 2300,
	benchDrop: 2200,
	benchThree: 1900,
	benchPoint: 1700,
	benchSwat: 1700,
	benchProtest: 2200,
	benchTravel: 1800,
	benchUpArms: 2300,
	benchUpPoint: 2100,
	benchUpFist: 2100,
	benchUpClap: 2200,
	benchUpHead: 2200,
	benchUpTowel: 2600,
	benchUpThree: 2300,
	benchUpSwat: 2000,
	benchUpProtest: 2400,
	benchUpFive: 2400,
};
// What each does, by how much it means to him (see reaction): a little,
// sat; more, sat; enough to bring him up out of his chair.
const SMALL = 0.26;
const BIG = 0.42;
const UP = 0.64;
const DOES: Record<Kind, [AnimName[], AnimName[], AnimName[]]> = {
	make: [
		["benchClap"],
		["benchClap", "benchClap", "benchFist", "benchPoint"],
		["benchUpClap", "benchUpFist", "benchUpArms", "benchUpPoint"],
	],
	three: [
		["benchClap", "benchThree"],
		["benchThree", "benchClap", "benchJolt"],
		[
			"benchUpThree",
			"benchUpArms",
			"benchUpThree",
			"benchUpPoint",
			"benchUpTowel",
		],
	],
	dunk: [
		["benchClap", "benchJolt"],
		["benchJolt", "benchJolt", "benchClap"],
		[
			"benchUpArms",
			"benchUpHead",
			"benchUpTowel",
			"benchUpArms",
			"benchUpPoint",
		],
	],
	andOne: [
		["benchClap"],
		["benchFist", "benchClap", "benchPoint"],
		["benchUpFist", "benchUpArms", "benchUpPoint", "benchUpClap"],
	],
	block: [
		["benchSwat", "benchClap"],
		["benchSwat", "benchJolt"],
		["benchUpSwat", "benchUpArms", "benchUpPoint"],
	],
	charge: [
		["benchClap", "benchPoint"],
		["benchPoint", "benchClap", "benchFist"],
		["benchUpPoint", "benchUpClap", "benchUpFist"],
	],
	stop: [
		["benchClap"],
		["benchClap", "benchClap", "benchFist"],
		["benchUpClap", "benchUpArms", "benchUpFist"],
	],
	travel: [["benchTravel"], ["benchTravel"], ["benchTravel"]],
	theirs: [["benchDrop"], ["benchHead", "benchDrop"], ["benchUpHead"]],
	foul: [["benchProtest"], ["benchProtest"], ["benchUpProtest"]],
	miss: [[], ["benchHead"], ["benchUpHead"]],
};
// On his feet already (a close finish - see scene.ts), what he does up.
const STOOD: Partial<Record<AnimName, AnimName>> = {
	benchClap: "benchUpClap",
	benchFist: "benchUpFist",
	benchJolt: "benchUpArms",
	benchThree: "benchUpThree",
	benchPoint: "benchUpPoint",
	benchSwat: "benchUpSwat",
	benchProtest: "benchUpProtest",
	benchHead: "benchUpHead",
	benchDrop: "benchUpHead",
};
// HOW INTO IT EACH MAN IS, his own way (some always up, some never), as a
// share of what the play means.
const hype = (pid: number) => 0.75 + 0.55 * hash(pid, 51);
// Just off the floor (ms), getting his breath back: less in it, and not up
// for anything short of everything.
const BLOWING = 60_000;
const offAt = (tl: CourtTimeline, pid: number, t: number): number => {
	const sh = tl.tracks.get(pid)?.shown;
	if (!sh) {
		return -Infinity;
	}
	let off = -Infinity;
	for (let k = 1; k < sh.length && sh[k]![0] <= t; k++) {
		if (sh[k - 1]![1] && !sh[k]![1]) {
			off = sh[k]![0];
		}
	}
	return off;
};
// A TOWEL ROUND HIS NECK, just off the floor: some men, some times, from a
// little after they come off (sat down, the towel handed him) for a few
// minutes, or until they go back on. (How likely each time he comes off;
// from so long after, for so long - ms.)
const WORN_ODDS = 0.45;
const WORN_FROM = 9000;
const WORN_FOR = [90_000, 260_000] as const;
export const benchWorn = (
	tl: CourtTimeline,
	pid: number,
	t: number,
): boolean => {
	const off = offAt(tl, pid, t);
	if (off === -Infinity || t < off + WORN_FROM) {
		return false;
	}
	const k = Math.round(off / 1000);
	if (hash(pid, k, 71) >= WORN_ODDS) {
		return false;
	}
	const [a, b] = WORN_FOR;
	return t < off + a + (b - a) * hash(pid, k, 72);
};
// What a play means to him: to his bench (its heat), as into it as he is;
// more, a man not yet on the floor, for his team's - the deep bench, the
// loudest of it; less, a man just off it; and something of the moment of
// his own.
export const heatFor = (tl: CourtTimeline, pid: number, p: Play): number => {
	let h = p.heat * hype(pid);
	const good = p.kind !== "theirs" && p.kind !== "foul" && p.kind !== "miss";
	if (good && firstOn(tl, pid) > p.t) {
		h += 0.06;
	}
	if (p.t - offAt(tl, pid, p.t) < BLOWING) {
		h -= 0.15;
	}
	return h + (hash(pid, Math.round(p.t), 24) - 0.5) * 0.24;
};
// (What he does about it on his own, and how much it means to him.)
const reactAlone = (
	tl: CourtTimeline,
	pid: number,
	p: Play,
	standing = false,
): (BenchDoing & { h: number }) | undefined => {
	const h = heatFor(tl, pid, p);
	if (h < SMALL) {
		return undefined;
	}
	// Taking a drink, wiping his face, he finishes it - unless it is big.
	const own = ownPlan(tl, pid, p.t);
	if (own && h < BIG + 0.15 && own.t0 - ACT_EASE < p.t && p.t < own.t1) {
		return undefined;
	}
	const blowing = p.t - offAt(tl, pid, p.t) < BLOWING;
	const level = h >= UP && !(blowing && h < 0.85) ? 2 : h >= BIG ? 1 : 0;
	const list = DOES[p.kind][level]!;
	if (list.length === 0) {
		return undefined;
	}
	const pick = hash(pid, Math.round(p.t), 22);
	let anim = list[Math.floor(pick * list.length)]!;
	// (Only the men with a towel to hand wave one.)
	if (anim === "benchUpTowel" && hash(pid, 52) < 0.5) {
		anim = "benchUpArms";
	}
	if (standing) {
		anim = STOOD[anim] ?? anim;
	}
	const up = level === 2 || standing;
	// (Each a beat apart from the next man - quicker, the more it means.)
	const delay =
		60 + hash(pid, Math.round(p.t), 23) * 380 * (1.2 - Math.min(1, h * 0.8));
	return {
		anim,
		t0: p.t + delay,
		t1: p.t + delay + (LONG[anim] ?? 2000) * (0.9 + 0.25 * pick),
		...(pick < 0.5 ? { mirror: true } : {}),
		...(up ? { up } : {}),
		h,
	};
};

// HANDS SLAPPED WITH THE MAN NEXT TO HIM (see poses.ts benchUpFive): on a
// big play of his team's, the men sat side by side paired off (one way or
// the other along the bench, play by play), now and then a pair both up
// for it turn to each other and slap hands up high between them - at the
// same moment, each with his hand on the other's side. Only with nothing
// before it still going (the last play's long enough gone - so far, ms),
// so the two of them are free for it alike. (How likely; how far round
// each turns his head.)
const FIVE_ODDS = 0.5;
const FIVE_CLEAR = 4300;
const FIVE_LOOK = 60;
const FIVE_KINDS: ReadonlySet<Kind> = new Set<Kind>([
	"make",
	"three",
	"dunk",
	"andOne",
	"block",
	"charge",
	"stop",
]);
// (Up for it: out of his chair for it - or, on his feet already, more than
// a little into it.)
const fiveUp = (
	d: { h: number; up?: boolean } | undefined,
	standing: boolean,
) => d !== undefined && d.up === true && d.h >= (standing ? BIG : UP);
const fiveWith = (
	tl: CourtTimeline,
	pid: number,
	team: 0 | 1,
	seat: number,
	sat: BenchSeat,
	p: Play,
	before: Play | undefined,
	mine: (BenchDoing & { h: number }) | undefined,
	standing: boolean,
): BenchDoing | undefined => {
	if (
		!FIVE_KINDS.has(p.kind) ||
		!fiveUp(mine, standing) ||
		(before && p.t - before.t < FIVE_CLEAR)
	) {
		return undefined;
	}
	const at = Math.round(p.t);
	const flip = hash(team * 7 + 3, at, 61) < 0.5 ? 0 : 1;
	const low = (seat - flip) % 2 === 0 ? seat : seat - 1;
	const key = team * 97 + low;
	if (low < 0 || hash(key, at, 62) >= FIVE_ODDS) {
		return undefined;
	}
	const other = low === seat ? seat + 1 : low;
	const t0 = p.t + 150 + hash(key, at, 63) * 250;
	const t1 = t0 + LONG.benchUpFive!;
	// (Both of them sat there all through it, and him up for it too.)
	const a = t0 - UP_EASE;
	const b = t1 + UP_EASE;
	const them = sat(other, a, b);
	if (
		sat(seat, a, b) !== pid ||
		them === undefined ||
		!fiveUp(reactAlone(tl, them, p, standing), standing)
	) {
		return undefined;
	}
	// (His left hand to the man further along the bench, his head turned
	// that way - see talkAct.)
	return {
		anim: "benchUpFive",
		t0,
		t1,
		look: other > seat ? -FIVE_LOOK : FIVE_LOOK,
		...(other > seat ? { mirror: true } : {}),
		up: true,
	};
};

// What he does about a play: on his own - or, sat where he is (`at`: his
// chair, who is sat in each, and the play before this one), slapping hands
// with the man next to him.
const reaction = (
	tl: CourtTimeline,
	pid: number,
	team: 0 | 1,
	p: Play,
	standing = false,
	at?: { seat: number; sat: BenchSeat; before: Play | undefined },
): BenchDoing | undefined => {
	const mine = reactAlone(tl, pid, p, standing);
	const five =
		at &&
		fiveWith(tl, pid, team, at.seat, at.sat, p, at.before, mine, standing);
	if (five) {
		return five;
	}
	if (!mine) {
		return undefined;
	}
	const { h: _, ...d } = mine;
	return d;
};

// The man sat in a seat on the bench all through a span (game ms), if
// one is: not on the floor, not on his way to the table or up for
// anything else then. (Anything two of them do together needs both.)
export type BenchSeat = (
	seat: number,
	t0: number,
	t1: number,
) => number | undefined;

// HIS REACTIONS, ONE AT A TIME: to each play in turn, unless he is still
// at the last one then (the latest few, far enough back to see a run of
// them whole - each over within a few seconds of its play).
const RUN_BACK = 15_000;
const reactionAt = (
	tl: CourtTimeline,
	pid: number,
	team: 0 | 1,
	t: number,
	seat: number,
	sat: BenchSeat,
	standing = false,
): BenchDoing | undefined => {
	const list = plays(tl, team);
	const k1 = lastAt(list, t);
	let k0 = k1;
	while (k0 > 0 && t - list[k0 - 1]!.t < RUN_BACK) {
		k0--;
	}
	// (Of this clip's plays: see withinShot.ts clipFrom.)
	const from = clipFrom(tl.clips, t);
	while (k0 >= 0 && k0 <= k1 && list[k0]!.t < from) {
		k0++;
	}
	let on: BenchDoing | undefined;
	let busy = -Infinity;
	for (let k = Math.max(0, k0); k <= k1; k++) {
		const d = reaction(tl, pid, team, list[k]!, standing, {
			seat,
			sat,
			before: list[k - 1],
		});
		if (d && d.t0 - easeOf(d) >= busy) {
			on = d;
			busy = d.t1 + easeOf(d);
		}
	}
	return on && t < busy ? on : undefined;
};
// Whether he reacts to anything over a span (and so has no time for
// anything else then).
const reactsIn = (
	tl: CourtTimeline,
	pid: number,
	team: 0 | 1,
	seat: number,
	sat: BenchSeat,
	a: number,
	b: number,
): boolean => {
	const list = plays(tl, team);
	for (let k = lastAt(list, b); k >= 0; k--) {
		const p = list[k]!;
		if (p.t < a - 4000) {
			break;
		}
		const d = reaction(tl, pid, team, p, false, {
			seat,
			sat,
			before: list[k - 1],
		});
		if (d && d.t0 - easeOf(d) < b && d.t1 + easeOf(d) > a) {
			return true;
		}
	}
	return false;
};

// ON HIS OWN: now and then a drink from his bottle, his face wiped with
// his towel - more of it with the ball dead, and a stretch then too, his
// face wiped with his hands. (So long a slot, ms; how likely in one, live
// and dead; how long each takes, ms.)
const OWN_SLOT = 9000;
const OWN_ODDS_LIVE = 0.05;
const OWN_ODDS_DEAD = 0.25;
const OWN_LONG: Partial<Record<AnimName, number>> = {
	benchStretch: 3000,
	benchWipe: 2200,
	benchDrink: 4800,
	benchTowel: 5600,
};
const OWN_LIVE: AnimName[] = ["benchDrink", "benchDrink", "benchTowel"];
const OWN_DEAD: AnimName[] = [
	"benchDrink",
	"benchDrink",
	"benchTowel",
	"benchTowel",
	"benchStretch",
	"benchWipe",
];
// Just off the floor, a man takes a drink and wipes his face soon after he
// sits (so likely in a slot - see BLOWING).
const OWN_ODDS_OFF = 0.45;
// What he does on his own in the slot round t, if anything (and if it is
// one for a dead ball, it is in one) - before anything else he might be
// doing then is asked about (see ownAct).
const ownPlan = (
	tl: CourtTimeline,
	pid: number,
	t: number,
): BenchDoing | undefined => {
	const off = hash(pid, 31) * OWN_SLOT;
	const k = Math.floor((t + off) / OWN_SLOT);
	const s0 = k * OWN_SLOT - off;
	const r = hash(pid, 32, k);
	const blowing = s0 - offAt(tl, pid, s0) < BLOWING;
	const live = r < OWN_ODDS_LIVE + (blowing ? OWN_ODDS_OFF : 0);
	if (!live && r >= OWN_ODDS_LIVE + OWN_ODDS_DEAD) {
		return undefined;
	}
	const pick = hash(pid, 33, k);
	const list = live ? OWN_LIVE : OWN_DEAD;
	const anim = list[Math.floor(pick * list.length)]!;
	const t0 = s0 + hash(pid, 34, k) * 2500;
	const t1 = t0 + (OWN_LONG[anim] ?? 3000);
	// (A dead ball's once it is dead, and over before it is live again.)
	if (!live && (!deadSpan(tl, t0) || !deadSpan(tl, t1))) {
		return undefined;
	}
	return { anim, t0, t1 };
};
const ownAct = (
	tl: CourtTimeline,
	pid: number,
	team: 0 | 1,
	seat: number,
	t: number,
	sat: BenchSeat,
): BenchDoing | undefined => {
	const plan = ownPlan(tl, pid, t);
	if (!plan) {
		return undefined;
	}
	// (Sat there all through it, and not taken up with a play.)
	const a = plan.t0 - ACT_EASE;
	const b = plan.t1 + ACT_EASE;
	if (sat(seat, a, b) !== pid || reactsIn(tl, pid, team, seat, sat, a, b)) {
		return undefined;
	}
	// (Nor turned to talk to the man next to him then.)
	for (
		let slot = Math.floor(a / TALK_SLOT) - 1;
		slot <= Math.floor(b / TALK_SLOT);
		slot++
	) {
		const talk = talkAct(tl, team, seat, slot, sat);
		if (talk && talk.t0 - TALK_EASE < b && talk.t1 + TALK_EASE > a) {
			return undefined;
		}
	}
	return plan;
};

// TWO NEXT TO EACH OTHER TALKING: the men sat on the bench in pairs, each
// with the man next along (past any empty chair - a man out on the floor),
// each slot paired off the other way from the last; now and then a pair of
// them turned to each other, one talking, the other nodding along. (So
// long, ms; how likely with the ball live, and dead.)
const TALK_SLOT = 11_000;
const TALK_ODDS = 0.3;
const TALK_ODDS_DEAD = 0.55;
const TALK_LOOK = 62;
// (The chairs on a bench, at the most.)
const CHAIRS = 20;
// The chairs of the men sat on a bench all through a slot, in order along
// it.
const satOf = new WeakMap<CourtTimeline, Map<number, number[]>>();
const satThrough = (
	tl: CourtTimeline,
	team: 0 | 1,
	k: number,
	sat: BenchSeat,
): number[] => {
	let m = satOf.get(tl);
	if (!m) {
		m = new Map();
		satOf.set(tl, m);
	}
	let on = m.get(k * 2 + team);
	if (!on) {
		on = [];
		for (let c = 0; c < CHAIRS; c++) {
			if (
				sat(c, k * TALK_SLOT - TALK_EASE, (k + 1) * TALK_SLOT + TALK_EASE) !==
				undefined
			) {
				on.push(c);
			}
		}
		m.set(k * 2 + team, on);
	}
	return on;
};
const talkAct = (
	tl: CourtTimeline,
	team: 0 | 1,
	seat: number,
	k: number,
	sat: BenchSeat,
): BenchDoing | undefined => {
	const on = satThrough(tl, team, k, sat);
	const j = on.indexOf(seat);
	if (j < 0) {
		return undefined;
	}
	const pair = Math.floor((j + (k % 2)) / 2);
	const first = pair * 2 - (k % 2);
	const other = on[j === first ? first + 1 : first];
	if (other === undefined) {
		return undefined;
	}
	const key = team * 97 + pair;
	const s0 = k * TALK_SLOT;
	const odds = deadSpan(tl, s0 + TALK_SLOT / 2) ? TALK_ODDS_DEAD : TALK_ODDS;
	if (hash(key, 41, k) >= odds) {
		return undefined;
	}
	const t0 = s0 + 600 + hash(key, 42, k) * 2500;
	const t1 = t0 + 3500 + hash(key, 43, k) * 4000;
	// (Neither taken up with a play then.)
	const a = t0 - TALK_EASE;
	const b = t1 + TALK_EASE;
	for (const c of [seat, other]) {
		if (reactsIn(tl, sat(c, a, b)!, team, c, sat, a, b)) {
			return undefined;
		}
	}
	// (The one further along the bench is further along the floor - to his
	// right as he faces it, his head turned that way: round the way his yaw
	// turns less.)
	const talker =
		hash(key, 44, k) < 0.5 ? Math.min(seat, other) : Math.max(seat, other);
	return {
		anim: seat === talker ? "benchTalk" : "benchNod",
		t0,
		t1,
		look: other > seat ? -TALK_LOOK : TALK_LOOK,
	};
};

// WHAT HE IS DOING AT t, if anything besides watching: his reaction to the
// last play (if it is still on), else something of his own, else talking. The
// latest one that covers t, from a little before it on (to blend out of).
export const benchDoing = (
	tl: CourtTimeline,
	pid: number,
	team: 0 | 1,
	seat: number,
	t: number,
	sat: BenchSeat,
	// (On his feet - a close finish: what he does about a play up there,
	// and nothing else.)
	standing = false,
): BenchDoing | undefined => {
	const react = reactionAt(tl, pid, team, t, seat, sat, standing);
	if (react && t >= react.t0) {
		return react;
	}
	if (standing) {
		return undefined;
	}
	const own = ownAct(tl, pid, team, seat, t, sat);
	if (own && t >= own.t0 && t < own.t1 + easeOf(own)) {
		return own;
	}
	// (This slot's, or the last's still going.)
	const k = Math.floor(t / TALK_SLOT);
	for (const slot of [k, k - 1]) {
		const talk = talkAct(tl, team, seat, slot, sat);
		if (talk && t >= talk.t0 && t < talk.t1 + easeOf(talk)) {
			return talk;
		}
	}
	return undefined;
};

// How a bench man is posed at t, eased in and out of what he was before.
export type BenchPose = {
	anim: AnimName;
	phase: number;
	from?: Blend;
	mirror?: boolean;
};
// HOW HE IS AT t ON THE BENCH: watching his way, or doing something, blended
// into it and out of it - and his head turned to the man he talks to, and
// how far (0 to 1) that is in place of following the ball.
export const benchLife = (
	tl: CourtTimeline,
	pid: number,
	team: 0 | 1,
	seat: number,
	t: number,
	now: number,
	sat: BenchSeat,
	// On his feet (a close finish - see scene.ts), as he stands there.
	stood?: BenchPose,
): BenchPose & { look: number; lookW: number } => {
	const watching = stood ?? benchWatching(pid, t, now);
	const d = benchDoing(tl, pid, team, seat, t, sat, stood !== undefined);
	if (!d || t < d.t0) {
		return { ...watching, look: 0, lookW: 0 };
	}
	const a = ANIMS[d.anim];
	const doing = {
		anim: d.anim,
		phase:
			a.kind === "act"
				? Math.min(1, Math.max(0, (t - d.t0) / (d.t1 - d.t0)))
				: loopPhase(d.anim, now, pid),
		...(d.mirror ? { mirror: true } : {}),
	};
	const ease = easeOf(d);
	const inW = smooth(1 - (t - d.t0) / ease);
	const outW = smooth((t - d.t1) / ease);
	// (Turned to the man he talks to over the same moment.)
	const lookW = d.look === undefined ? 0 : 1 - Math.max(inW, outW);
	const look = d.look ?? 0;
	if (t >= d.t1) {
		// Done: back to watching, out of it.
		return under(watching, { ...doing, w: 1 - outW }, look, lookW);
	}
	return {
		...doing,
		...(inW > 0 ? { from: { ...watching, w: inW } } : {}),
		look,
		lookW,
	};
};
const smooth = (x: number): number => {
	const e = Math.min(1, Math.max(0, x));
	return e * e * (3 - 2 * e);
};
const under = (
	top: BenchPose,
	m: Blend,
	look: number,
	lookW: number,
): BenchPose & { look: number; lookW: number } => ({
	...underEase(top, m),
	look,
	lookW,
});

// A pose with what it eases out of under it too, as much as `m.w` of it
// still showing: posed as `top` (itself perhaps still easing out of the
// last), then that much of `m` over it. (A blend's own blend is in it
// first: `top` easing out of B by wl, under M by wm, is `top` easing out of
// M by 1 - (1 - wm)(1 - wl), and M out of B by what of B is left in that.)
export const underEase = (top: BenchPose, m: Blend): BenchPose => {
	if (m.w <= 0) {
		return top;
	}
	const b = top.from;
	if (!b || b.w <= 0) {
		return { ...top, from: m };
	}
	const w1 = 1 - (1 - m.w) * (1 - b.w);
	return {
		...top,
		from: { ...m, w: w1, from: { ...b, w: ((1 - m.w) * b.w) / w1 } },
	};
};
