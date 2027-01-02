// THE WHOLE POSSESSION AT ONCE (see README.md, "The whole possession"). One
// network lays all ten men's ways and who has the ball, from where they are
// now to the shot the game has, together: not man by man and choice by
// choice, nothing drawn from tables, and what comes last told to it from the
// first. It begins as noise and is made out in a few passes over the whole
// trip. Fitted to NBA tracking (2015-16, 636 games); only its weights are
// here.
//
// The network runs in WebAssembly's own sums (whole.c, in tools/court3d-whole)
// - the same to the bit in every browser, as the game staged has to be.

import type { ShotSaid } from "../../../../../common/shotKinds.ts";
import { apartDone } from "../apart.ts";
import type { LearnedFrame, LearnedResult, LearnedStart } from "./engine.ts";
import { rngOf } from "./rng.ts";
import type { Settings } from "./nets.ts";
import { passAirMs, QUICK_PASS } from "./passAir.ts";
import { tradePlaces } from "./trade.ts";
import {
	clearCounts,
	keepOnFloor,
	keepOver,
	outThere,
	throwsBy,
	throwsFromOut,
} from "../rules.ts";

const A = 10;
// (How the net is told of a trip, and of a man.)
const TOLD = 36;
const HIS = 22;
const RATED = 16;
// (A fifth of a second a frame, two tenths.)
const EVERY = 2;
const PAST = 20;
// (How much of it the net is shown, tenths: as good as all of it, for less.)
const SEEN = 10;
// (No team of its own told: the league's ordinary one.)
const ANY_TEAM = 30;
// (The rim, and how far from the shot the man on it is, ft.)
const RIM = [5.25, 25] as const;
const ON_HIM = 3;
// Between him and the rim, as near as the man on him is.
export const besideHim = (x: number, y: number): [number, number] => {
	const u = Math.min(
		1,
		ON_HIM / Math.max(0.1, Math.hypot(RIM[0] - x, RIM[1] - y)),
	);
	return [x + (RIM[0] - x) * u, y + (RIM[1] - y) * u];
};
const KINDS = ["rim", "post", "mid", "three"];
// (How they came by it.)
export const CAME = [
	"cut",
	"made",
	"board",
	"oboard",
	"steal",
	"dead",
	"shot",
	"lose",
] as const;
export type Came = (typeof CAME)[number];

// How they came by it, by the game's lines before it (from line i back).
export const cameBy = (
	events: readonly { type?: string }[],
	i: number,
): Came => {
	for (let j = i - 1; j >= 0; j--) {
		const type = events[j]!.type;
		switch (type) {
			case "orb":
				return "oboard";
			case "drb":
				return "board";
			case "stl":
				return "steal";
			case "tp":
			case "fgAtRim":
			case "fgLowPost":
			case "fgMidRange":
				return "made";
			case "tov":
			case "ft":
			case "missFt":
			case "outOfBounds":
			case "timeout":
			case "jumpBall":
			case "heldBall":
			case "period":
				return "dead";
			default:
				if (type?.startsWith("pf") || type?.endsWith("AndOne")) {
					return "dead";
				}
		}
	}
	return "cut";
};

// The director's ways into it are smoothed as the tracking was: a bell .8
// tenths wide.
const BELL = [0.4987, 0.22831, 0.0219, 0.00044, 0, 0, 0] as const;

type Exports = {
	memory: WebAssembly.Memory;
	room: (bytes: number) => number;
	mark: () => number;
	back: (at: number) => void;
	open: (blob: number, most: number) => number;
	play: (job: number) => number;
};
export type Whole = {
	e: Exports;
	passes: number;
	bytes: number;
	settings: Pick<Settings, "rt">;
};
export const isWhole = (engine: object): engine is Whole => "passes" in engine;

// The file: how long its program is, how many passes it is taught to do it in
// and how long its settings are (u32 each; JSON: what the ratings it is told
// are measured by), then the three of them: those two, then the weights, each
// begun on a 16th byte.
const MOST_FRAMES = 140;
// (A browser without four sums at once - Safari before 16.4 - has the same
// program doing them one at a time: `plain`, to the same bits, only slower.)
export const openWhole = async (
	file: ArrayBuffer,
	plain?: () => Promise<ArrayBuffer>,
): Promise<Whole> => {
	const [program, passes, said] = new Uint32Array(file, 0, 3);
	let code = new Uint8Array(file, 16, program!);
	if (plain && !WebAssembly.validate(code)) {
		code = new Uint8Array(await plain());
	}
	const { instance } = await WebAssembly.instantiate(code);
	const e = instance.exports as unknown as Exports;
	const next = 16 + Math.ceil(program! / 16) * 16;
	const settings = JSON.parse(
		new TextDecoder().decode(new Uint8Array(file, next, said!)),
	) as Whole["settings"];
	const weights = new Uint8Array(file, next + Math.ceil(said! / 16) * 16);
	const at = e.room(weights.length);
	new Uint8Array(e.memory.buffer).set(weights, at);
	e.open(at, MOST_FRAMES / EVERY);
	return { e, passes: passes!, bytes: e.memory.buffer.byteLength, settings };
};

// Which man of theirs each of five has, for the least ft in all.
const ORDERS: number[][] = [];
{
	const lay = (head: number[]) => {
		if (head.length === 5) {
			ORDERS.push(head);
			return;
		}
		for (let k = 0; k < 5; k++) {
			if (!head.includes(k)) {
				lay([...head, k]);
			}
		}
	};
	lay([]);
}

// A curve through what is given (natural at both ends), read each tenth.
const curveAt = (
	ts: readonly number[],
	ys: readonly number[],
	n: number,
	put: (k: number, y: number) => void,
) => {
	const m = ts.length;
	const c = new Float64Array(m);
	const d = new Float64Array(m);
	const s = new Float64Array(m);
	for (let i = 1; i < m - 1; i++) {
		const a = ts[i]! - ts[i - 1]!;
		const b = ts[i + 1]! - ts[i]!;
		const r =
			6 * ((ys[i + 1]! - ys[i]!) / b - (ys[i]! - ys[i - 1]!) / a) -
			a * d[i - 1]!;
		const w = 2 * (a + b) - a * c[i - 1]!;
		c[i] = b / w;
		d[i] = r / w;
	}
	for (let i = m - 2; i > 0; i--) {
		s[i] = d[i]! - c[i]! * s[i + 1]!;
	}
	let i = 0;
	for (let k = 0; k <= n; k++) {
		while (i < m - 2 && ts[i + 1]! <= k) {
			i++;
		}
		const h = ts[i + 1]! - ts[i]!;
		const u = (ts[i + 1]! - k) / h;
		const v = 1 - u;
		put(
			k,
			u * ys[i]! +
				v * ys[i + 1]! +
				((u * u * u - u) * s[i]! + (v * v * v - v) * s[i + 1]!) * ((h * h) / 6),
		);
	}
};

// Who has the ball each tenth, from how much the net has each man having it
// every other one: a touch at a time, the ball in the air between two - the
// man it starts with first, the shooter last, off the man the game has
// passing it to him.
type Touch = { m: number; a: number; b: number };
const touchesOf = (
	has: (f: number, m: number) => number,
	frames: number,
	first: number,
	last: number,
): Touch[] => {
	const who: number[] = [];
	for (let f = 0; f < frames; f++) {
		let w = 0;
		for (let m = 1; m < A; m++) {
			if (has(f, m) > has(f, w)) {
				w = m;
			}
		}
		who.push(has(f, w) > 0 ? w : -1);
	}
	who[0] = first;
	who[frames - 1] = last;
	const out: Touch[] = [];
	for (const [f, m] of who.entries()) {
		const t = out.at(-1);
		if (m < 0) {
			continue;
		}
		if (t?.m === m) {
			t.b = f;
		} else {
			out.push({ m, a: f, b: f });
		}
	}
	return out;
};

export type WholeStart = LearnedStart & {
	// Who had it (index into men, -1 in the air) and whether he was on his
	// dribble, k tenths before the start (as `hist`).
	ballWas?: { m: number; dribbles: boolean }[];
	came?: Came;
	// It is his to throw in from behind the line: he has just taken a basket of
	// theirs out of the net, or has it out there on a dead ball. `in`: when the
	// clock is to start again, as it is caught (s on).
	takesOut?: { in?: number };
	// Who has the ball on the way, if the game says (see saidTouches): each man
	// (index into men) in turn, the one it starts with first, and about when he
	// gets it, tenths.
	said?: readonly Said[];
	// The men of theirs (index into men) two of the defense trade on the way, and
	// about when, tenths (see trade.ts): till then each has whom `has` says.
	trade?: { of: readonly [number, number]; at: number };
};
export type Said = { m: number; at: number };
export type WholePlay = {
	frames: LearnedFrame[];
	endHolder: number;
	caughtLate: boolean;
	// (Off the man the game has passing it to him - or off nobody's pass.)
	passed: boolean;
	// How fast the fastest of them has to go, ft/s over three tenths: told to be
	// somewhere too far off by then, he goes there all the same (`pin`).
	fastest: number;
};

// (Feet: farther off than this is all the same; and what a place up or down
// from where he plays counts as.)
const FAR_OFF = 60;
const LIKE_HIM = 8;
// (Told he has him: before all of that.)
const HIS_MAN = -1000;
// (A catch this much too late for the shot he has begun by then, tenths, is
// thrown him that much sooner.)
const SOONER = 6;
// (In his hands at least this long, tenths, before he passes it on.)
const HELD = 2;
// (A throw-in this far off when the clock starts again, tenths.)
const IN_LATE = 8;
// (After a basket: how long the ball is in the air at the least; he has five
// seconds to throw it in, Rule 8; and who shoots has it this long first.)
export const IN_AIR = 4;
const FIVE = 50;
const SHOT_OFF = 6;
// (He is brought to him over this many tenths, no more than this much each.)
const NEARER = 40;
const NEARER_FT = 0.25;

// How each got there, smoothed: where man m was k tenths before. (From now on
// as he goes now: with nothing after it he was told to be slowing down, each of
// them, and ran on with a jolt.)
const wasOf =
	(start: LearnedStart) =>
	(k: number, m: number, c: 0 | 1): number => {
		const at = (q: number): number =>
			(start.hist[Math.min(PAST, q)] ?? start.hist.at(-1)!)[m]![c];
		let v = 0;
		for (let j = -6; j <= 6; j++) {
			const q = k + j;
			v += BELL[Math.abs(j)]! * (q < 0 ? 2 * at(0) - at(-q) : at(q));
		}
		return v;
	};

// The ten as the net has them: the five with the ball, then the man each
// of them has on him.
// (Whom each has is told, and so it goes: as the trip has them - or, where
// nobody says, the men near them who play where they do, as the NBA's take
// them up - tools/court3d-whole/whom.py.)
const tenOf = (
	start: LearnedStart,
	was: ReturnType<typeof wasOf>,
	// (The one who fouls a man off the ball has him.)
	has?: { on: number; to: number },
): { O: number[]; D: number[]; best: number[]; od: number[] } => {
	const O = start.men.flatMap((m, i) => (m.off ? [i] : []));
	const D = start.men.flatMap((m, i) => (m.off ? [] : [i]));
	const away = O.map((o) =>
		D.map((d) =>
			start.has?.[d] === o
				? HIS_MAN
				: Math.min(
						FAR_OFF,
						Math.hypot(
							was(0, o, 0) - was(0, d, 0),
							was(0, o, 1) - was(0, d, 1),
						),
					) +
					LIKE_HIM * Math.abs(start.men[o]!.posc - start.men[d]!.posc),
		),
	);
	let best = ORDERS[0]!;
	let least = Infinity;
	const his = has ? O.indexOf(has.to) : -1;
	const ofHis = has ? D.indexOf(has.on) : -1;
	for (const q of ORDERS) {
		if (his >= 0 && ofHis >= 0 && q[his] !== ofHis) {
			continue;
		}
		let v = 0;
		for (let k = 0; k < 5; k++) {
			v += away[k]![q[k]!]!;
		}
		if (v < least) {
			least = v;
			best = q;
		}
	}
	return { O, D, best, od: [...O, ...best.map((k) => D[k]!)] };
};

// What the net is told of it: of the trip (its word), of a man by his place
// among the ten (see HIS), and where one is to be.
type Tell = {
	word: (i: number, v: number) => void;
	man: (i: number, k: number, v: number) => void;
	there: (i: number, x: number, y: number) => void;
};
// THE NET LAYS IT: n tenths on from the start, as it is told of it. The ten's
// ways each tenth are put in `xy`; who has it, and on his dribble, is asked by
// frame. (Done with it: `done`.)
const layIt = (
	W: Whole,
	start: WholeStart,
	n: number,
	was: ReturnType<typeof wasOf>,
	od: readonly number[],
	tell: (told: Tell) => void,
	seed: number,
	wide: number,
	xy: readonly Float32Array[],
	// (Thrown in: caught between these two tenths, nobody else having it before.)
	caught?: readonly [number, number],
	// (What kind of shot he comes to it for: see COMES.)
	comes: Comes = NOTHING_MORE,
	// (Who has the ball, where the game says: see WholeStart's `said`.)
	said: readonly Said[] = [],
) => {
	const { e } = W;
	const at = new Map(od.map((m, i) => [m, i]));
	// (Every other tenth back from the shot, to 2 s before the start; as many
	// as go four at a time, the first over again before it.)
	const from = (SEEN + n) % EVERY;
	const count = (SEEN + n - from) / EVERY + 1;
	const M = Math.ceil(count / 2) * 2;
	const lead = M - count;
	const tenth = (f: number) => from + Math.max(0, f - lead) * EVERY - SEEN;
	let known = 0;
	while (known < M && tenth(known) <= 0) {
		known++;
	}
	const mark = e.mark();
	const f32 = (size: number) => {
		const p = e.room(size * 4);
		return { p, size };
	};
	const x = f32(M * A * 2);
	const ball = f32(M * A * 2);
	const G = f32(TOLD);
	const att = f32(A * HIS);
	const onat = f32(A * 2);
	const hason = f32(A);
	const Q = f32(A);
	const zs = f32(M * A * 2 * W.passes);
	const hs = f32(M * A * 2 * W.passes);
	const ox = f32(M * A * 2);
	const oh = f32(M * A * 2);
	const man = f32(said.length);
	const when = f32(said.length);
	const job = f32(28);
	const F = new Float32Array(e.memory.buffer);
	const I = new Int32Array(e.memory.buffer);
	for (const r of [x, G, att, onat, hason]) {
		F.fill(0, r.p / 4, r.p / 4 + r.size);
	}
	F.fill(-1, ball.p / 4, ball.p / 4 + ball.size);
	for (let f = 0; f < M; f++) {
		const k = Math.max(0, -tenth(f));
		for (let i = 0; i < A; i++) {
			F[x.p / 4 + (f * A + i) * 2] = was(k, od[i]!, 0);
			F[x.p / 4 + (f * A + i) * 2 + 1] = was(k, od[i]!, 1);
		}
		if (f < known) {
			const b = start.ballWas?.[k] ?? {
				m: start.holder,
				dribbles: start.dribbles === true,
			};
			const i = at.get(b.m);
			if (i !== undefined) {
				F[ball.p / 4 + (f * A + i) * 2] = 1;
				F[ball.p / 4 + (f * A + i) * 2 + 1] = b.dribbles ? 1 : -1;
			}
		}
	}
	const g = G.p / 4;
	F[g + 8] = ((M - known) * 0.2) / 8;
	for (let i = 0; i < A; i++) {
		const man = start.men[od[i]!]!;
		const a = att.p / 4 + i * HIS;
		F[a] = i < 5 ? 1 : 0;
		F[a + 1] = man.posc - 1;
		for (let r = 0; r < RATED; r++) {
			F[a + 6 + r] = man.rt?.[r] ?? 0;
		}
		I[Q.p / 4 + i] = i < 5 ? i + 5 : i - 5;
	}
	tell({
		word: (i, v) => {
			F[g + i] = v;
		},
		man: (i, k, v) => {
			F[att.p / 4 + i * HIS + k] = v;
		},
		there: (i, x, y) => {
			F[onat.p / 4 + i * 2] = x;
			F[onat.p / 4 + i * 2 + 1] = y;
			F[hason.p / 4 + i] = 1;
			F[att.p / 4 + i * HIS + 4] = 1;
			F[g + 35] = 1;
		},
	});
	const frameOf = (k: number) =>
		Math.max(0, Math.min(M - 1, lead + Math.round((k + SEEN - from) / EVERY)));
	const rng = rngOf(seed);
	for (const r of [zs, hs]) {
		for (let k = 0; k < r.size; k++) {
			F[r.p / 4 + k] = rng.normal() * (r === zs ? wide : 1);
		}
	}
	I.set(
		[
			M,
			known,
			x.p,
			ball.p,
			G.p,
			att.p,
			onat.p,
			hason.p,
			Q.p,
			ANY_TEAM,
			ANY_TEAM,
			zs.p,
			hs.p,
			ox.p,
			oh.p,
			1,
			...(caught ? caught.map(frameOf) : [-1, -1]),
		],
		job.p / 4,
	);
	F.set(comes, job.p / 4 + 18);
	I.set([said.length, man.p, when.p], job.p / 4 + 25);
	for (const [k, { m, at: tenths }] of said.entries()) {
		I[man.p / 4 + k] = at.get(m)!;
		F[when.p / 4 + k] = lead + (tenths + SEEN - from) / EVERY;
	}
	e.play(job.p);
	// (Its room may have grown, and been laid out afresh.)
	const R = new Float32Array(e.memory.buffer);
	const X = (f: number, i: number, c: 0 | 1) =>
		R[ox.p / 4 + (f * A + i) * 2 + c]!;
	const H = (f: number, i: number) => R[oh.p / 4 + (f * A + i) * 2]!;
	const B = (f: number, i: number) => R[oh.p / 4 + (f * A + i) * 2 + 1]!;

	// The ways, each tenth.
	const ts: number[] = [];
	for (let f = lead; f < known; f++) {
		ts.push(tenth(f));
	}
	const extra = ts.at(-1)! < 0;
	if (extra) {
		ts.push(0);
	}
	for (let f = known; f < M; f++) {
		ts.push(tenth(f));
	}
	for (let i = 0; i < A; i++) {
		for (const c of [0, 1] as const) {
			const ys: number[] = [];
			for (let f = lead; f < known; f++) {
				ys.push(X(f, i, c));
			}
			if (extra) {
				ys.push(was(0, od[i]!, c));
			}
			for (let f = known; f < M; f++) {
				ys.push(X(f, i, c));
			}
			curveAt(ts, ys, n, (k, y) => {
				xy[k]![2 * od[i]! + c] = y;
			});
		}
	}

	return {
		M,
		H,
		B,
		// (A frame's tenth, and the frame at a tenth or the nearest to it.)
		tenth,
		frameOf,
		done: () => e.back(mark),
	};
};

// THE BALL LOOSE, all ten on from as they are going as it leaves his hand: to
// the man who comes down with the miss having it - or taking a make out of the
// net, or off with what he lost - where the game has him have it, and when.
export type WholeAfter = {
	how: "board" | "net" | "took";
	// (How long it is, s, and how long the ball takes to the rim: none, lost.)
	t: number;
	rim: number;
	shooter: number;
	kind: string;
	from: [number, number];
	// Who has it next, and where he is then (the ball, out of the net).
	by: number;
	spot: [number, number];
};
// (Where each is, a tenth at a time.)
export const afterWhole = (
	W: Whole,
	start: WholeStart,
	after: WholeAfter,
	seed: number,
): Float32Array[] => {
	const n = Math.round(after.t * 10);
	const was = wasOf(start);
	const { od } = tenOf(start, was);
	const xy = Array.from({ length: n + 1 }, () => new Float32Array(2 * A));
	const by = od.indexOf(after.by);
	const [x, y] = after.spot;
	layIt(
		W,
		start,
		n,
		was,
		od,
		({ word, man, there }) => {
			const lost = after.how === "took";
			word(lost ? 13 : after.how === "net" ? 12 : 11, 1);
			word(4, (x - 23) / 12);
			word(5, (y - 25) / 12);
			word(6, after.how === "net" ? 1 : 0);
			if (!lost) {
				word(16, 1);
				word(17, 1);
			}
			word(18 + CAME.indexOf(lost ? "lose" : "shot"), 1);
			word(26, (after.t - after.rim) / 2);
			word(27, (after.from[0] - 23) / 12);
			word(28, (after.from[1] - 25) / 12);
			word(29 + (lost ? 4 : KINDS.indexOf(after.kind)), 1);
			man(od.indexOf(after.shooter), 2, 1);
			there(by, x, y);
		},
		seed,
		1,
		xy,
	).done();
	return xy;
};

// When a throw-in is caught, tenths: as the clock starts again - or after a basket
// once he has had the time to get out there with it.
const caughtIn = (
	start: WholeStart,
	n: number,
): [number, number] | undefined => {
	const { takesOut } = start;
	if (!takesOut) {
		return undefined;
	}
	const by =
		takesOut.in === undefined
			? throwsBy(start.hist[0]![start.holder]![0]) + IN_AIR
			: Math.round(takesOut.in * 10);
	return takesOut.in === undefined
		? [by, Math.min(n - SHOT_OFF, Math.max(by, FIVE))]
		: [by - EVERY, by + EVERY];
};

// What more there is to how he comes to a shot than where it is from: e^ this much
// for each foot he is the farther from his spot 1 s before it, and .6 s before; for
// each foot each of theirs is the farther from him by then; and for each foot he is
// the farther from the rim than his spot is, and that squared, 1 s before, then .6 s
// (`comes` in whole.c).
type Comes = readonly [number, number, number, number, number, number, number];
const NOTHING_MORE: Comes = [0, 0, 0, 0, 0, 0, 0];

// A DUNK IS NOT ANY SHOT AT THE RIM. All the net is told of one is that it is
// there. So a man who was to dunk it came in as a layup man does, somebody by
// him: .6 s before it the nearest of theirs 2.4 ft off - NBA men (1,054 dunks,
// 211 SportVU games) 6.0. What makes it a dunk is nobody there, and a bit longer a way
// in (11.2 ft out a second before it). So of the ways the net has for them,
// the ones like that are the likelier.
const DUNKS = {
	own: [0.1, 0.1, 0.3, 0, 0, 0, 0],
	fed: [0.1, 0, 0.3, 0, 0, 0, 0],
} as const;

// NOR IS A FLOATER ANY SHOT FROM THERE, nor a hook, nor one falling away, nor a
// layup from five feet: told only where they were from, all of them came as the
// average of them does. One floater in four went up from where he stood (NBA men's:
// one in thirty), the men who fall away from it were still coming at it (3.6 ft in
// the last second; NBA -0.3), and layups from 4 to 9 ft had come 8.1 ft where NBA
// ones had 11.3. So with each the ways like the NBA's own are the likelier: fitted
// to the last second of 2,600 of them (81 SportVU games, 2015-16), by how far out he
// goes up, the far end of each in feet. (A layup from nearer is what the net lays
// by itself - 8.6 ft, NBA 8.6 - but for who is by him.)
const COMES: Partial<Record<ShotSaid, readonly (readonly [number, Comes])[]>> =
	{
		layup: [
			[4.4, [0, 0, 0.05, 0, 0, 0, 0]],
			[99, [0, 0, 0.04, 0.03, -0.022, 1.1, 0]],
		],
		floater: [
			[10, [0, 0, 0.19, 0.05, -0.034, 0.85, 0]],
			[99, [0, 0, 0.17, 0.17, -0.032, 0.95, 0]],
		],
		hook: [[99, [0, 0, 0, -0.131, -0.026, -0.05, 0]]],
		fade: [
			[10, [0, 0, 0.05, 0.06, -0.026, -0.65, -0.026]],
			[99, [0, 0, 0, 0.05, -0.027, -1.1, -0.054]],
		],
	};
const howHeComes = (result: LearnedResult): Comes | undefined => {
	const { made, dunks, ast, kind, spot } = result;
	if (made === undefined) {
		return undefined;
	}
	if (dunks) {
		return DUNKS[ast < 0 ? "own" : "fed"];
	}
	// (At the rim the game says no more than that: laid in.)
	const said = result.said ?? (kind === "rim" ? "layup" : undefined);
	const far = Math.hypot(spot[0] - 5.25, spot[1] - 25);
	return said && COMES[said]?.find(([to]) => far < to)?.[1];
};

export const playWhole = (
	W: Whole,
	start: WholeStart,
	result: LearnedResult,
	seed: number,
	// (How wide the noise it begins from is: 1 as it was taught.)
	wide = 1,
): WholePlay | undefined => {
	const n = Math.round(result.t * 10);
	const was = wasOf(start);
	const { O, D, best, od } = tenOf(
		start,
		was,
		result.onTo === undefined
			? undefined
			: { on: result.on ?? -1, to: result.onTo },
	);
	// (Two of them traded by the end of it, each goes by what is to come of the man he
	// has then.)
	const trades = start.trade?.of.map((o) => 5 + O.indexOf(o)) as
		| [number, number]
		| undefined;
	const at = new Map(
		od.map((m, i) => [
			m,
			i === trades?.[0] ? trades[1] : i === trades?.[1] ? trades[0] : i,
		]),
	);
	const act = at.get(result.shooter)!;
	const ast = result.ast >= 0 ? at.get(result.ast) : undefined;
	const frames: LearnedFrame[] = [];
	for (let k = 0; k <= n; k++) {
		frames.push({
			t: k / 10,
			xy: new Float32Array(2 * A),
			ball: [0, 0, 4],
			holder: -1,
			dribbles: false,
			mu: new Int8Array(A).fill(-1),
		});
	}
	// (He has it as it begins, if only just: with a frame a tenth before that, and
	// none then, that one says so too.)
	const [has0, , ...since] = start.ballWas ?? [];
	const { M, H, B, tenth, frameOf, done } = layIt(
		W,
		has0 ? { ...start, ballWas: [has0, has0, ...since] } : start,
		n,
		was,
		od,
		({ word, man, there }) => {
			word(
				result.made === undefined
					? 9 + (result.onFoul ? 1 : 0)
					: KINDS.indexOf(result.kind),
				1,
			);
			word(4, (result.spot[0] - 23) / 12);
			word(5, (result.spot[1] - 25) / 12);
			word(6, result.made ? 1 : 0);
			word(7, ast === undefined ? 0 : 1);
			word(14, result.onFoul ? 1 : 0);
			word(15, result.onBlock ? 1 : 0);
			word(16, Math.max(0, start.sc - result.t) / 24);
			word(17, 1);
			word(18 + CAME.indexOf(start.came ?? "cut"), 1);
			if (start.takesOut?.in !== undefined) {
				word(26, start.takesOut.in / 2);
				word(27, (result.t - start.takesOut.in) / 8);
				word(29, 1);
			}
			man(act, 2, 1);
			if (ast !== undefined) {
				man(ast, 3, 1);
			}
			const board =
				result.board === undefined ? undefined : at.get(result.board);
			if (board !== undefined) {
				man(board, 5, 1);
			}
			// (Where the man who blocks it, fouls or takes it is by then: not
			// said, where the NBA's were as a rule. Whom he fouls off the ball is
			// anywhere.)
			const onAt =
				result.onAt ??
				(result.onTo === undefined ? besideHim(...result.spot) : undefined);
			if (result.on !== undefined && onAt) {
				there(at.get(result.on)!, ...onAt);
			}
		},
		seed,
		wide,
		frames.map((fr) => fr.xy),
		caughtIn(start, n),
		howHeComes(result),
		start.said,
	);
	if (
		trades &&
		tradePlaces(
			frames.map((fr) => fr.xy),
			od[trades[0]]!,
			od[trades[1]]!,
			start.trade!.at,
		) === undefined
	) {
		done();
		return undefined;
	}

	// (A man who fouls one off the ball: wherever that one is by then, he is by
	// him, a little nearer all along the last of it.)
	if (result.on !== undefined && result.onTo !== undefined) {
		const last = frames[n]!.xy;
		const [ax, ay] = besideHim(
			last[2 * result.onTo]!,
			last[2 * result.onTo + 1]!,
		);
		const dx = ax - last[2 * result.on]!;
		const dy = ay - last[2 * result.on + 1]!;
		const long = Math.min(n, NEARER);
		if (Math.hypot(dx, dy) < long * NEARER_FT) {
			for (let k = n - long; k <= n; k++) {
				const u = (k - n + long) / long;
				const w = u * u * (3 - 2 * u);
				frames[k]!.xy[2 * result.on]! += dx * w;
				frames[k]!.xy[2 * result.on + 1]! += dy * w;
			}
		}
	}

	// The ball.
	const f0 = frameOf(0);
	const nf = M - f0;
	const touches = touchesOf(
		(f, i) => H(f0 + f, i),
		nf,
		at.get(start.holder)!,
		act,
	);
	const tenthOf = (f: number) => Math.max(0, Math.min(n, tenth(f0 + f)));
	const spans = touches.map((t) => ({
		m: t.m,
		a: tenthOf(t.a),
		b: tenthOf(t.b),
	}));
	spans[0]!.a = 0;
	spans.at(-1)!.b = n;
	// (How long the throw-in is in the air, tenths: thrown at k, caught at q.)
	const inAir = (k: number, q: number, m: number): number => {
		const a = frames[k]!.xy;
		const b = frames[q]!.xy;
		return Math.round(
			passAirMs(
				"straight",
				Math.hypot(
					b[2 * m]! - a[2 * start.holder]!,
					b[2 * m + 1]! - a[2 * start.holder + 1]!,
				),
				QUICK_PASS,
			) / 100,
		);
	};
	// (Nobody he throws it in to, or not in time. A little early or late: thrown
	// so much later or sooner.)
	if (start.takesOut) {
		const [his, next] = spans;
		const late =
			next && start.takesOut.in !== undefined
				? Math.round(start.takesOut.in * 10) - next.a
				: 0;
		// (Only touched on its way to the next of them, he has it for a moment.)
		const has = (next?.a ?? n) + late + HELD;
		if (!next || Math.abs(late) > IN_LATE || has >= (spans[2] ?? next).b) {
			done();
			return undefined;
		}
		his!.b = Math.max(0, his!.b + late);
		next.a += late;
		next.b = Math.max(next.b, has);
		// (After a basket he throws it once he is out there.)
		if (start.takesOut.in === undefined) {
			const air = inAir(his!.b, next.a, od[next.m]!);
			const k = Math.max(his!.b, next.a - air);
			const out = outThere(
				frames.map((fr) => fr.xy),
				start.holder,
				k,
				next.b - air - HELD,
			);
			if (out === undefined) {
				done();
				return undefined;
			}
			his!.b += out - k;
			next.a += out - k;
		}
	}
	const by = n - Math.ceil((result.catchBy ?? 0) * 10);
	const [thrown, caught] = [spans.at(-2), spans.at(-1)!];
	const laid = apartDone(() => {
		if (thrown && caught.a > by && caught.a - by <= SOONER) {
			thrown.b = Math.max(thrown.a, thrown.b - (caught.a - by));
			caught.a = by;
		}
		const leastAir = (p: (typeof spans)[number], q: (typeof spans)[number]) => {
			const a = frames[p.b]!.xy;
			const b = frames[q.a]!.xy;
			const ft = Math.hypot(
				a[2 * od[p.m]!]! - b[2 * od[q.m]!]!,
				a[2 * od[p.m]! + 1]! - b[2 * od[q.m]! + 1]!,
			);
			return Math.max(2, Math.round(passAirMs("straight", ft, 0.5) / 100));
		};
		// (Each of them gets it soon enough to have it those two tenths and throw it
		// on in time for the next: so late, he had it one.)
		let latest = spans.at(-1)!.b;
		for (let k = spans.length - 1; k > (start.takesOut ? 2 : 1); k--) {
			const p = spans[k - 1]!;
			latest -= leastAir(p, spans[k]!) + HELD;
			p.a = Math.min(p.a, Math.max(spans[k - 2]!.b, latest));
		}
		// (Between two men, the ball is in the air a while: as long as it takes to
		// get there, out of the first one's time with it - but for the two tenths
		// anybody has it in his hands as he passes it on.)
		for (let k = 1; k < spans.length; k++) {
			const p = spans[k - 1]!;
			const q = spans[k]!;
			const least = leastAir(p, q);
			// (Whose it is the net says each fifth of a second: he had it a little
			// before the first of his and after the last, as far as the pass
			// leaves it. Cut off at them, one man in ten had it two tenths.)
			if (!(start.takesOut && k === 1)) {
				const over = q.a - p.b - least;
				q.a -= over > 0 ? 1 : 0;
				p.b += over > 1 ? 1 : 0;
			}
			// (The first of them maybe has had it a while.)
			const had = k > 1 ? 0 : (start.held ?? HELD);
			const held = Math.max(
				p.a,
				Math.min(p.a + Math.max(0, Math.ceil(HELD - had)), q.b - least),
			);
			p.b = Math.max(held, Math.min(p.b, q.a - least));
			if (q.a - p.b < least) {
				q.a = Math.min(q.b, p.b + least);
			}
		}
		for (const s of spans) {
			// His hands, then his dribble, then his hands: the three stretches that
			// go best with what the net has of him.
			const gain: number[] = [0];
			for (let k = s.a; k <= s.b; k++) {
				gain.push(gain.at(-1)! + B(frameOf(k), s.m));
			}
			const len = gain.length - 1;
			let bestV = 0;
			let up: [number, number] = [0, 0];
			const early = s === spans[0] && start.dribbles === true;
			let low = 0;
			for (let j = 1; j <= len; j++) {
				if (!early && gain[j - 1]! < gain[low]!) {
					low = j - 1;
				}
				if (gain[j]! - gain[low]! > bestV) {
					bestV = gain[j]! - gain[low]!;
					up = [low, j];
				}
			}
			// (The pass he throws away at the end: picked up by when his arms go up
			// with it. A shot has its own gather.)
			const puts = s === caught && result.made === undefined ? by : Infinity;
			for (let k = s.a; k <= s.b; k++) {
				const fr = frames[k]!;
				fr.holder = od[s.m]!;
				fr.dribbles =
					k - s.a >= up[0] &&
					k - s.a < up[1] &&
					k < puts &&
					!(start.takesOut && s === spans[0]);
			}
		}
		// (What a referee would blow for is not a man's to do: rules.ts.)
		const way = frames.map((fr) => fr.xy);
		const off = start.men.map((m) => m.off);
		const has = (k: number) => frames[k]!.holder;
		// (Thrown in, it is the floor that throws it: as late as it can get there
		// in time, see plantHolds in inGame.ts.)
		const inAt = start.takesOut ? spans[1]! : undefined;
		const out = inAt && {
			m: start.holder,
			k: Math.max(
				spans[0]!.b,
				inAt.a - inAir(spans[0]!.b, inAt.a, od[inAt.m]!),
			),
		};
		if (
			(out &&
				!throwsFromOut(way, out.m, out.k, start.takesOut?.in === undefined)) ||
			!keepOver(way, off, has, inAt?.a)
		) {
			return false;
		}
		keepOnFloor(way, off, has, out);
		clearCounts(way, off, has, start.lane ?? []);
		for (const fr of frames) {
			if (fr.holder >= 0) {
				fr.ball = [
					fr.xy[2 * fr.holder]!,
					fr.xy[2 * fr.holder + 1]!,
					fr.dribbles ? 2.5 : 4,
				];
			}
		}
		for (let k = 1; k < spans.length; k++) {
			const p = spans[k - 1]!;
			const q = spans[k]!;
			const a = frames[p.b]!.ball;
			const b = frames[q.a]!.ball;
			for (let f = p.b + 1; f < q.a; f++) {
				const u = (f - p.b) / (q.a - p.b);
				frames[f]!.ball = [
					a[0] + (b[0] - a[0]) * u,
					a[1] + (b[1] - a[1]) * u,
					5 + 2 * u * (1 - u),
				];
			}
		}
		return true;
	});
	if (!laid) {
		done();
		return undefined;
	}

	let fastest = 0;
	for (let k = 3; k <= n; k++) {
		const now = frames[k]!.xy;
		const then = frames[k - 3]!.xy;
		for (let i = 0; i < A; i++) {
			const ft = Math.hypot(
				now[2 * i]! - then[2 * i]!,
				now[2 * i + 1]! - then[2 * i + 1]!,
			);
			fastest = Math.max(fastest, ft / 0.3);
		}
	}

	// Whom each has: the five's men the nearest to them in all, and nobody's
	// changed for a moment's sake.
	whomEach(frames, O, D, best);
	done();
	const before = spans.at(-2);
	return {
		frames,
		endHolder: frames[n]!.holder,
		caughtLate:
			spans.length > 1 && result.catchBy !== undefined && caught.a > by,
		passed: ast === undefined || (before !== undefined && before.m === ast),
		fastest,
	};
};

// (A change of man costs this many ft, all told, each.)
const CHANGE = 12;
const whomEach = (
	frames: LearnedFrame[],
	O: number[],
	D: number[],
	first: number[],
) => {
	const N = ORDERS.length;
	const step = 2;
	const T = Math.ceil(frames.length / step);
	// (How many change from one order to another.)
	const start = ORDERS.indexOf(first);
	let cost = new Float64Array(N).fill(Infinity);
	cost[start] = 0;
	const back: Uint8Array[] = [];
	for (let t = 0; t < T; t++) {
		const { xy } = frames[t * step]!;
		const ft: number[] = [];
		for (const o of O) {
			for (const d of D) {
				ft.push(
					Math.min(
						25,
						Math.hypot(
							xy[2 * o]! - xy[2 * d]!,
							xy[2 * o + 1]! - xy[2 * d + 1]!,
						),
					),
				);
			}
		}
		const next = new Float64Array(N);
		const from = new Uint8Array(N);
		// (Any change is two men's at the least: only the cheapest of all to
		// come from, or two who change with each other.)
		let any = 0;
		for (let q = 1; q < N; q++) {
			if (cost[q]! < cost[any]!) {
				any = q;
			}
		}
		for (let q = 0; q < N; q++) {
			let b = q;
			let v = cost[q]!;
			for (const p of swapsOf(q)) {
				if (cost[p]! + 2 * CHANGE < v) {
					v = cost[p]! + 2 * CHANGE;
					b = p;
				}
			}
			if (cost[any]! + 5 * CHANGE < v) {
				v = cost[any]! + 5 * CHANGE;
				b = any;
			}
			const o = ORDERS[q]!;
			next[q] =
				v +
				ft[o[0]!]! +
				ft[5 + o[1]!]! +
				ft[10 + o[2]!]! +
				ft[15 + o[3]!]! +
				ft[20 + o[4]!]!;
			from[q] = b;
		}
		back.push(from);
		cost = next;
	}
	let q = 0;
	for (let k = 1; k < N; k++) {
		if (cost[k]! < cost[q]!) {
			q = k;
		}
	}
	for (let t = T - 1; t >= 0; t--) {
		const o = ORDERS[q]!;
		for (let f = t * step; f < Math.min(frames.length, (t + 1) * step); f++) {
			for (let k = 0; k < 5; k++) {
				frames[f]!.mu[O[k]!] = D[o[k]!]!;
				frames[f]!.mu[D[o[k]!]!] = O[k]!;
			}
		}
		q = back[t]![q]!;
	}
};
const swaps: number[][] = [];
const swapsOf = (q: number): number[] => {
	if (!swaps[q]) {
		const a = ORDERS[q]!;
		swaps[q] = ORDERS.flatMap((b, p) => {
			let d = 0;
			for (let k = 0; k < 5; k++) {
				d += a[k] === b[k] ? 0 : 1;
			}
			return d === 2 ? [p] : [];
		});
	}
	return swaps[q]!;
};
