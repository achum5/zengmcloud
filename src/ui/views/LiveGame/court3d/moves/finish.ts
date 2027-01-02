// REAL FINISHES AT THE RIM, FROM GAME FILM. NBA men's layups and
// dunks lifted off broadcast film a frame at a time and put into the game's
// own language (see finishBake.ts): each the pose that puts our man's bones
// the ways the filmed man's went, gather to landing, with the moments it
// turns on - off the floor, the ball let go (thrown down, on a dunk), his
// hands off the rim again after hanging on it, down again. Worked out ahead
// and fetched once (public/img/moves/finishes.bin), so the page has nothing
// to do but play them. A finish at the rim is then played from one of the
// filmed ones that suit it - what kind it is, off how many feet, how quick
// he comes in, where the ball goes when it is called by that - a different
// one from one time to the next, as men's are; laid over its span: off the
// floor as it has him go up, the ball let go as it leaves his hand, off the
// rim as it lets go of him, down as it has him land; up as high as his own
// jump has him (the act's: the film's jump is the filmed man's); turned in
// the air as the filmed man was, from the way he went in to it, and back
// round to square as he comes down. One for the other hand is the same turned
// round (as every finish is: see poses.ts mirror). None that suits it, or none
// in yet: its own keys, as ever. A floater or a hook, none of them on film, is
// made out of two of them (see madeFor), and so is every dunk, out of two real
// ones of its kind (see dunkFor).
//
// Only the picture: where the ball goes, and when, is the game's.

import {
	ANIMS,
	type AnimName,
	holdBall,
	keyedSmooth,
	type Pose,
	skeleton,
} from "../poses.ts";
import { NET_DEPTH, RING, TOUCH } from "../physics.ts";
import type { V3 } from "../poses.ts";
import { FIT, poseFrom, TYPICAL } from "./fit.ts";
import { readBent, readOver } from "./reader.ts";

export const FINISHES_URL = "/img/moves/finishes.bin?v=15";
// (What a filmed one is: a dunk, a man running another down from behind to
// block it - the ball "let go" as his hand gets to it - or laid in.)
export const DUNK = "dunk";
export const BLOCK = "block";

type Keys = [number, Pose][];
// A filmed finish laid over an act: his poses through it (as an act's own
// keys are), and how far round he is turned through it (radians, round to
// his right - see Finish's turn), each at its fraction of the act.
export type Film = {
	keys: Keys;
	turn: [number, number][];
	// (A dunk: see overRim.)
	over?: Over;
	// DOWN OUT OF IT: his poses on from the end of the act, each so long after
	// it (ms), and how far round he still is as it ends - as the filmed man
	// went on out of his landing, whatever he does next coming in over it (see
	// evaluate.ts comesDown).
	tail?: Keys;
	round?: number;
	// (He was hit on his way up in it, as this one is: what that did to him is in
	// it already - see Finish's hit.)
	struck?: true;
};
// OVER THE RIM. The game sends a man up at the rim where his own way of it
// has the ball over it as he throws it down; the filmed man had his arm his
// own way - straighter up, further out in front - and was turned as he was. So
// he goes up drawn as far off that as puts the ball in his hand where the
// game's is, there as it is thrown down: carried that way from the moment he
// is off the floor (nothing in the air to carry him any other), and back by
// the time he is down. `f` ahead and `s` to his left, the way he goes in
// facing, and `u` up, feet - and through which fractions of the act.
type Over = V3 & { off: number; release: number; free: number; land: number };
// (How much of it he is at `u` of the act.)
export const overAt = (o: Over, u: number): number => {
	if (u <= o.off || u >= o.land) {
		return 0;
	}
	if (u <= o.release) {
		return (u - o.off) / (o.release - o.off);
	}
	const w = clamp((o.land - u) / (o.land - o.free));
	return w * w * (3 - 2 * w);
};
// (Up no more than this, though: a filmed man lets go of it with his arms
// bent, the ball down in the rim already.)
const OVER_UP = 0.3;
// (Nor in toward the ring from beside it by more than this much of the way there.)
const CARRIED_IN = 0.35;
const clamp = (x: number) => Math.min(1, Math.max(0, x));
// (How far round he is turned at `u` of the act.)
export const filmTurnAt = (film: Film, u: number): number => {
	const t = film.turn;
	for (let k = 1; k < t.length; k++) {
		if (t[k]![0] >= u) {
			const [u0, a0] = t[k - 1]!;
			const [u1, a1] = t[k]!;
			return u1 > u0 ? a0 + ((a1 - a0) * Math.max(0, u - u0)) / (u1 - u0) : a1;
		}
	}
	return 0;
};

// A dunk with something more to it than up and down through the rim: brought
// down and up again first, or swung round to it from down by his hip or from
// back behind his head.
export type Show = "pumped" | "swung";

// WHAT A MAN DOES IT FOR. Most he lays in, one way or another: any film of a
// man laying it in will do for those. The rest are each a thing of their own -
// rolled in off his fingers from under, laid in back over his head from the far
// side, pushed up soft and high from short of the big man, hooked over him, tipped
// back up off a miss with nothing in his hands till then - and film of a man doing the
// one is no good for another.
export type Sort = "roll" | "reverse" | "float" | "hook" | "tip";
const SORTS = new Map<AnimName, Sort>([
	["fingerRoll", "roll"],
	["scoop", "roll"],
	["reverseLayup", "reverse"],
	["floater", "float"],
	["floaterKick", "float"],
	["hook", "hook"],
	["hookSky", "hook"],
	["tipShot", "tip"],
]);

// (Neither of these is laid in: no plain one will ever do for it.)
const NOT_LAID = new Set<Sort | undefined>(["float", "hook", "tip"]);

// (And these two, which he goes up off both his feet for, or one: his play says.)
const SAID_TWO = new Set<Sort | undefined>(["float", "hook"]);

// The moments a finish turns on, in frames of its film.
export type Marks = {
	off: number;
	release: number;
	land: number;
	free?: number;
};
// A filmed finish as the game plays it - laid in with his right hand - and
// what it is.
export type Finish = {
	name: string;
	kind: string;
	// Read off film whole, how he leans and all (see balancedAs).
	whole?: true;
	// (What he went up off, if it is known for sure.)
	feet?: "two" | "left" | "right";
	// (A dunk: thrown down in the one hand or both, and the show he made of
	// it, if any - see dunkFor.)
	hands?: "one" | "two";
	show?: Show;
	// (How often men do it, against the rest of them, if it is not as often.)
	odds?: number;
	// (One in a highlight reel: how many of all his shots of the kind are this,
	// however few others there are for the one he takes - see drawn.)
	rare?: number;
	// (A layup or such: one of its own sort - see SORTS. None, laid in plain.)
	sort?: Sort;
	// (Met by a body as he went up: the frame, and which way that sent him - ahead
	// the way he went in, and to his left, a length of one. See suitsHit.)
	hit?: { at: number; way: readonly [number, number] };
	// (Read by a reader that has him as he was, his lean on the floor and all:
	// nothing to put right - see readRight.)
	sure?: true;
	fps: number;
	marks: Marks;
	// How fast he came in to it (feet a second, our man's legs).
	pace: number;
	// The frames of the film it has a pose for, and what is in each: the
	// pose's angles (fit.ts FIT), then how far round he is from the way he
	// went in to it (radians, round to his right, as the game's yaw turns) -
	// his hips turned as the filmed man's were up to letting the ball go,
	// then coming back round to square by the time he is down.
	at: number[];
	rows: Float32Array;
};
// What a frame says of him: his bones' angles (fit.ts), and the rest of how he
// carries himself - his hips tipped, his ribs bent over on them, his neck.
export const SAYS: (keyof Pose)[] = [
	...FIT,
	"hipTilt",
	"sideBend",
	"neckOn",
	"neckBy",
];
const PER = SAYS.length + 1;
export const poseAt = (fin: Finish, k: number): Pose => {
	const o = k * PER;
	const q = poseFrom(Array.from(fin.rows.subarray(o, o + FIT.length)));
	for (let i = FIT.length; i < SAYS.length; i++) {
		q[SAYS[i]!] = fin.rows[o + i]!;
	}
	return q;
};
export const turnedAt = (fin: Finish, k: number): number =>
	fin.rows[k * PER + SAYS.length]!;

// THE FILE (gzipped): a little JSON saying what is in it, then every pose's
// numbers as whole ones (angles to half a degree, the rest to a hundredth), a
// field at a time through every finish - each as it differs from the pose
// before - the low bytes of all of them, then the high: as small as it squeezes.
const FINE = new Set<string>(["wideN", "wideF", "toeN", "toeF"]);
const SCALES = [...SAYS.map((k) => (FINE.has(k) ? 100 : 2)), 100];
export const packFinishes = (all: readonly Finish[]): Uint8Array => {
	const head = new TextEncoder().encode(
		JSON.stringify({
			v: 3,
			fit: SAYS,
			finishes: all.map(({ rows, ...what }) => what),
		}),
	);
	const n = all.reduce((s, f) => s + f.rows.length, 0);
	const out = new Uint8Array(4 + head.length + n * 2);
	new DataView(out.buffer).setUint32(0, head.length, true);
	out.set(head, 4);
	const lo = 4 + head.length;
	let o = 0;
	for (const [k, scale] of SCALES.entries()) {
		for (const f of all) {
			let was = 0;
			for (let i = k; i < f.rows.length; i += PER) {
				const q = Math.round(f.rows[i]! * scale);
				const d = q - was;
				was = q;
				out[lo + o] = d & 255;
				out[lo + n + o] = (d >> 8) & 255;
				o++;
			}
		}
	}
	return out;
};
// THE WAY IN, AND OUT OF IT. Those read whole have the reader's lean to them (see
// reader.ts): put right on the floor, and gone by the time he is up in the air, where
// he goes as he left it - most of those were filmed off the floor behind the rim, and
// up there a man is upright on them as he is. (Over so long either side, seconds.)
const UPRIGHT = 0.2;
const AT_LEAN = SAYS.indexOf("lean");
const LEGS_AT = (["N", "F"] as const).map(
	(k) => [SAYS.indexOf(`hip${k}`), SAYS.indexOf(`knee${k}`)] as const,
);
const readRight = ({ whole, sure, at, marks, fps, rows }: Finish): void => {
	if (!whole || sure) {
		return;
	}
	for (const [k, i] of at.entries()) {
		const off = Math.max(marks.off - i, i - marks.land) / fps / UPRIGHT;
		const u = clamp(off);
		const w = u * u * (3 - 2 * u);
		const o = k * PER;
		rows[o + AT_LEAN]! -= readOver(rows[o + AT_LEAN]!) * w;
		for (const [hip, knee] of LEGS_AT) {
			const less = readBent(rows[o + knee]!) * w;
			rows[o + knee]! -= less;
			rows[o + hip]! -= less / 2;
		}
	}
};
// (`asRead`: as they are in the file, nothing of that.)
export const unpackFinishes = (bytes: Uint8Array, asRead = false): Finish[] => {
	const len = new DataView(
		bytes.buffer,
		bytes.byteOffset,
		bytes.byteLength,
	).getUint32(0, true);
	const head = JSON.parse(
		new TextDecoder().decode(bytes.subarray(4, 4 + len)),
	) as { v: number; fit: string[]; finishes: Omit<Finish, "rows">[] };
	if (head.v !== 3 || head.fit.join() !== SAYS.join()) {
		throw new Error("finishes: not this one");
	}
	const lo = 4 + len;
	const n = (bytes.length - lo) / 2;
	let o = 0;
	const all = head.finishes.map((what) => ({
		...what,
		rows: new Float32Array(what.at.length * PER),
	}));
	for (const [k, scale] of SCALES.entries()) {
		for (const { rows } of all) {
			let was = 0;
			for (let i = k; i < rows.length; i += PER) {
				was += ((bytes[lo + n + o]! << 24) >> 16) | bytes[lo + o]!;
				rows[i] = was / scale;
				o++;
			}
		}
	}
	if (!asRead) {
		all.forEach(readRight);
	}
	return all;
};

// THE LIBRARY: every filmed finish, in the order of the file.
let ready: readonly Finish[] = [];
let loading: Promise<void> | undefined;
// (Bumped as they come in: what was worked out before is worked out again -
// see evaluate.ts filmedKeys.)
let version = 0;
export const finishesVersion = () => version;
export const finishesNow = (): readonly Finish[] => ready;
// (By the load below, and tests and tools.)
export const setFinishes = (all: readonly Finish[]) => {
	ready = all;
	version += 1;
};
export const loadFinishes = (): Promise<void> => {
	loading ??= fetch(FINISHES_URL)
		.then((r) => {
			if (!r.ok) {
				throw new Error(`finishes: ${r.status}`);
			}
			return new Response(
				r.body!.pipeThrough(new DecompressionStream("gzip")),
			).arrayBuffer();
		})
		.then((buf) => setFinishes(unpackFinishes(new Uint8Array(buf))))
		.catch((error: unknown) => {
			// (Not to be had: tried again the next time it is asked for.)
			loading = undefined;
			throw error;
		});
	return loading;
};

// HOW AN ACT GOES: the fractions of it he leaves the floor at, lets the
// ball go at and lands at, and how long it is (ms) - and, a dunk he hangs
// on the rim, the fraction his hands come off it at.
export type Span = {
	off: number;
	release: number;
	land: number;
	ms: number;
	free?: number;
	// How long he really is on the floor before it and after it (ms), if his
	// act does not go through it evenly (see Act.clock).
	before?: number;
	after?: number;
	// How long he really is up before it goes, and after it (ms).
	up: number;
	down: number;
};

// (Which of its poses is nearest frame `m` of its film.)
const nearest = (fin: Finish, m = -Infinity): number => {
	let k = 0;
	fin.at.forEach((i, n) => {
		if (Math.abs(i - m) < Math.abs(fin.at[k]! - m)) {
			k = n;
		}
	});
	return k;
};
// (No further round than this as he lands, radians.)
const ROUND_MOST = 0.7;
// (See keysOver: how soon his hands are off a rim he does not hang on, ms.)
const OFF_IT_MS = 150;
// (No two poses nearer one another than this, ms.)
const POSE_MS = 28;

// THE BALL GOES UP ONCE. A man on film may have had it up over his head before
// his last steps - caught there, or swung over somebody - and down again: that is
// what he did about that man, and here there is none. So a layup is his from the
// last he had it low: the frame it is from. (Up: his arm this far up, and this
// much higher than it is then, degrees.)
const WAS_UP = 60;
const lows = new WeakMap<Finish, number>();
const takenLow = (fin: Finish): number => {
	let from = lows.get(fin);
	if (from === undefined) {
		from = lastLow(fin);
		lows.set(fin, from);
	}
	return from;
};
const lastLow = (fin: Finish): number => {
	let low = Infinity;
	let from = 0;
	for (let k = nearest(fin, fin.marks.off); k >= 0; k--) {
		const { shN, shF } = poseAt(fin, k);
		const up = Math.max(shN, shF);
		if (up < low) {
			low = up;
			from = fin.at[k]!;
		} else if (up > WAS_UP && up > low + WAS_UP) {
			return from;
		}
	}
	return fin.at[0]!;
};

// A filmed finish laid over a span: its frames before he leaves the floor
// played as fast as the film's own (as much of the gather as there is
// time for, and with more than it has, as it begins till then), its time in
// the air stretched or squeezed to the span's - off the floor, the ball gone
// and down again just as the span has them - and as much of its landing as is
// left, at its own pace.
export const keysOver = (fin: Finish, span: Span): Film => {
	const { off, release, land, free } = fin.marks;
	const { fps } = fin;
	// (Not hung on here, though he was on film: his time on the rim gone through
	// so quick, his hands off it as soon as a man's who only throws it down.)
	const hung = free !== undefined && span.free === undefined;
	const quick = hung
		? Math.min(1, (OFF_IT_MS * fps) / 1000 / Math.max(1, free - release))
		: 1;
	const cut = hung ? (free - release) * (1 - quick) : 0;
	const has = ((span.before ?? span.off * span.ms) * fps) / 1000;
	const laid = fin.whole;
	const from = laid ? takenLow(fin) : 0;
	const before = laid ? has : Math.min(off, has);
	const after = ((span.after ?? (1 - span.land) * span.ms) * fps) / 1000;
	// (Hung on the rim, the film's hands off it as the act's are; or none
	// to go by: from the ball let go straight down to the floor.)
	const [fi, fu] =
		free !== undefined && span.free !== undefined
			? [free, span.free]
			: [release, span.release];
	// (Frame `i` from frame `a` to `b` as from `ua` to `ub` of the act.)
	const lerp = (i: number, a: number, b: number, ua: number, ub: number) =>
		ua + ((i - a) / Math.max(1e-6, b - a)) * (ub - ua);
	// The film's frame `i` as a fraction of the act.
	const uOf = (i: number) =>
		i <= off
			? span.off - ((off - i) / Math.max(1e-6, before)) * span.off
			: i <= release
				? lerp(i, off, release, span.off, span.release)
				: i <= fi
					? lerp(i, release, fi, span.release, fu)
					: i <= land
						? lerp(
								hung && i < free ? release + (i - release) * quick : i - cut,
								fi,
								land - cut,
								fu,
								span.land,
							)
						: span.land +
							((i - land) / Math.max(1e-6, after)) * (1 - span.land);
	const keys: Keys = [];
	const turn: [number, number][] = [[0, 0]];
	// (A whole one lands as far round as he did, no further than ROUND_MOST:
	// the rest of it turned back before he is down.)
	const down = fin.whole ? turnedAt(fin, nearest(fin, land)) : 0;
	const back = down - Math.min(ROUND_MOST, Math.max(-ROUND_MOST, down));
	const turnedBy = (k: number, i: number): number => {
		const w = clamp((i - release) / Math.max(1, land - release));
		const by = turnedAt(fin, k) - back * w * w * (3 - 2 * w);
		return fin.whole && i >= land
			? Math.min(ROUND_MOST, Math.max(-ROUND_MOST, by))
			: by;
	};
	// (Where the act goes through it quicker than the film did, no more
	// poses than it has time for.)
	const least = POSE_MS / span.ms;
	const marks = [off, release, land, free].map((m) => nearest(fin, m));
	let last = -Infinity;
	fin.at.forEach((i, k) => {
		if (i < from) {
			return;
		}
		const u = uOf(i);
		if (u > 0 && u < 1 && u - last < least && !marks.includes(k)) {
			return;
		}
		last = u;
		if (u >= -0.05 && u <= 1.05) {
			keys.push([u, poseAt(fin, k)]);
		}
		if (u > 0 && u < 1) {
			// (Come round into it from square over his time on the floor,
			// from the way the game has him facing as he goes into it.)
			const w = Math.min(1, u / Math.max(1e-6, span.off));
			turn.push([u, turnedBy(k, i) * w * w * (3 - 2 * w)]);
		}
	});
	const round = fin.whole ? turn.at(-1)![1] : 0;
	turn.push([1, round]);
	// (From 0 to 1 whole: the first and last as they are at either end.)
	const at = (u: number): Pose => {
		for (let k = 1; k < keys.length; k++) {
			if (keys[k]![0] >= u) {
				const [u0, p0] = keys[k - 1]!;
				const [u1, p1] = keys[k]!;
				const w = u1 > u0 ? Math.min(1, Math.max(0, (u - u0) / (u1 - u0))) : 1;
				const out = { ...p0 };
				for (const f of SAYS) {
					out[f] = p0[f] + (p1[f] - p0[f]) * w;
				}
				return out;
			}
		}
		return keys.at(-1)![1];
	};
	const inside = keys.filter(([u]) => u > 0 && u < 1);
	const film: Film = { keys: [[0, at(0)], ...inside, [1, at(1)]], turn };
	if (fin.whole) {
		const end = land + after;
		film.round = round;
		film.tail = [
			[0, at(1)],
			...fin.at.flatMap((i, k): Keys =>
				i > end + 0.5 ? [[((i - end) * 1000) / fps, poseAt(fin, k)]] : [],
			),
		];
	}
	return film;
};

// WHAT A FINISH IS, as either its own keys or a filmed one has it: off
// both feet or one - and if one, which - and the shooting hand's way up
// (how high over his head, how far out from his chest - whichever way, as
// he turns in the air - through the rise and as it goes); and whether the
// other hand is up there on the ball with it (a two-handed dunk, or a
// one-handed one: where that arm goes then is his own way of it). All on a
// typical man stood up straight: how he leans is neither here nor there (see
// balancedAs).
type Shape = {
	two: boolean;
	left: boolean;
	hand: number[];
	both: boolean;
};
const keyedAt = (keys: Keys, u: number): Pose => {
	for (let k = 1; k < keys.length; k++) {
		if (keys[k]![0] >= u) {
			const [u0, p0] = keys[k - 1]!;
			const [u1, p1] = keys[k]!;
			const w = u1 > u0 ? (u - u0) / (u1 - u0) : 1;
			const out = { ...p0 };
			for (const f of Object.keys(p0) as (keyof Pose)[]) {
				out[f] = p0[f] + (p1[f] - p0[f]) * w;
			}
			return out;
		}
	}
	return keys.at(-1)![1];
};
// (Both feet down - within this of each other, feet - over the last of his
// time on the floor, this much of the act.)
const BOTH_DOWN = 0.3;
const LAST_DOWN = 0.08;
// (The hand looked at so far up through the rise, and at the top.)
const RISE_AT = [0.25, 0.5, 0.75, 1];
// (Both hands on it: no further apart than this, feet.)
const HANDS_ON = 2.5;
const shapeOf = (at: (u: number) => Pose, span: Span): Shape => {
	const sk = (u: number) => skeleton(TYPICAL, { ...at(u), lean: 0, tilt: 0 });
	let both = 0;
	let left = 0;
	const looks = 3;
	for (let k = 0; k < looks; k++) {
		const s = sk(span.off - (LAST_DOWN * (k + 0.5)) / looks);
		const up = s.legR.end.u - s.legL.end.u;
		both += Math.abs(up) < BOTH_DOWN ? 1 : 0;
		left += up;
	}
	const hand: number[] = [];
	let on = 0;
	const handAt = (r: number) => {
		const { armR, armL, head, chest } = sk(
			span.off + (span.release - span.off) * r,
		);
		const { f, s, u } = armR.end;
		return {
			up: u - head.u,
			out: Math.hypot(f - chest.f, s - chest.s),
			apart: Math.hypot(f - armL.end.f, s - armL.end.s, u - armL.end.u),
		};
	};
	for (const r of RISE_AT) {
		const { up, out, apart } = handAt(r);
		hand.push(up, out);
		on += apart;
	}
	return {
		both: on < HANDS_ON * RISE_AT.length,
		two: both * 2 > looks,
		left: left > 0,
		hand,
	};
};
// (A filmed one's, worked out the first time it is wanted: laid over a
// finish as the game has them - see poses.ts THE FINISH AT THE RIM.)
const SPAN: Span = {
	off: 0.24,
	release: 0.6,
	land: 0.93,
	ms: 1009,
	up: 363,
	down: 333,
};
const filmShapes = new WeakMap<Finish, Shape>();
const shapeOfFilm = (fin: Finish): Shape => {
	let s = filmShapes.get(fin);
	if (!s) {
		const { keys } = keysOver(fin, SPAN);
		s = shapeOf((u) => keyedAt(keys, u), SPAN);
		if (fin.feet) {
			s.two = fin.feet === "two";
			s.left = fin.feet === "left";
		}
		filmShapes.set(fin, s);
	}
	return s;
};
// (An act's own: the same span for the same act, near enough.)
const ownShapes = new WeakMap<Keys, Map<string, Shape>>();
const shapeOfOwn = (
	anim: AnimName,
	keys: Keys,
	span: Span,
	dunk: boolean,
): Shape => {
	const id = `${anim} ${span.off.toFixed(2)} ${span.release.toFixed(2)} ${dunk}`;
	let of = ownShapes.get(keys);
	if (!of) {
		of = new Map();
		ownShapes.set(keys, of);
	}
	let s = of.get(id);
	if (!s) {
		s = shapeOf((u) => keyedAt(keys, u), span);
		if (dunk) {
			// (Which his move says: both his hands are put on the ball after,
			// wherever his arms' own way with it has them - see holdBall.)
			s.both = !("oneArmRim" in ANIMS[anim]);
		}
		of.set(id, s);
	}
	return s;
};

// The act's own keys (an act, see poses.ts ANIMS) over its span.
const ownKeysOf = (anim: AnimName): Keys | undefined => {
	const a = ANIMS[anim];
	return a.kind === "act" ? a.keys : undefined;
};

// HIS BALANCE IS THE GAME'S. How far his upper body leans over his hips -
// forward or back, and over to a side - is the one thing film gives least
// surely (each shot's camera tipped a little, read off the court's lines,
// tips the whole filmed man with it - and turned in the air, a lean to his
// side is a lean back from the rim; a camera following him up to the rim,
// its turn read off the arena, tips him more as it goes). So a filmed
// finish leans as the act's own keys do, through it - the whole of him
// turned to it, as a body in the air turns: his legs as they were about his
// hips and trunk (a knee driven up still driven up, as high against his
// chest), his arms as they were about his shoulders (they go with his trunk
// anyway). How he holds his legs and arms, and how far round he turned, are
// the film's.
const balancedAs = (film: Film, own: Keys): Film => ({
	keys: film.keys.map(([u, q]) => {
		const o = keyedAt(own, u);
		return [u, trunkAs(q, o.lean, o.tilt)];
	}),
	turn: film.turn,
});
// (The pose `q` turned whole - his trunk leaning `lean`, tilted `tilt` -
// each leg as it was about his hips and trunk: its thigh and shin turned
// with him, its hip, how far out its foot is and its knee as that has
// them. The game's legs swing in the plane he faces, set out to the side by
// how wide his foot is - see poses.ts skeletonLeg.)
const RAD = Math.PI / 180;
export const trunkAs = (q: Pose, lean: number, tilt: number): Pose => {
	const out: Pose = { ...q, lean, tilt };
	const a = skeleton(TYPICAL, q);
	const b = skeleton(TYPICAL, out);
	const turn = turnBetween(
		[a.chest.f - a.pelvis.f, a.chest.s - a.pelvis.s, a.chest.u - a.pelvis.u],
		[b.chest.f - b.pelvis.f, b.chest.s - b.pelvis.s, b.chest.u - b.pelvis.u],
	);
	for (const right of [true, false]) {
		const l = right ? a.legR : a.legL;
		const legTurn = (q.legs + (right ? q.spinN : q.spinF)) * RAD;
		const c = Math.cos(-legTurn);
		const sn = Math.sin(-legTurn);
		// (Turned with him, then round his hips back off the leg's own turn
		// - its hip and foot read off the plane he faces.)
		const way = (from: V3, to: V3) => {
			const [f, s, u] = turn([to.f - from.f, to.s - from.s, to.u - from.u]);
			return { f: f * c - s * sn, s: f * sn + s * c, u };
		};
		const thigh = way(l.root, l.mid);
		const shin = way(l.mid, l.end);
		const hip = Math.atan2(thigh.f, -thigh.u) / RAD;
		// (His foot out from his hip, his own way out to that side - see
		// skeletonLeg: a leg's wide is how far out its foot is set.)
		const outBy = (right ? -1 : 1) * (thigh.s + shin.s) - q.wide;
		if (right) {
			out.hipN = hip;
			out.wideN = Math.min(1, Math.max(-0.6, outBy));
		} else {
			out.hipF = hip;
			out.wideF = Math.min(1, Math.max(-0.6, outBy));
		}
	}
	return out;
};
type Vec = [number, number, number];
// (The least turn taking the way `a` to the way `b`, as a function on
// ways: Rodrigues', round a cross b.)
const turnBetween = (a: Vec, b: Vec): ((v: Vec) => Vec) => {
	const na = Math.hypot(...a) || 1;
	const nb = Math.hypot(...b) || 1;
	const x: Vec = [a[0] / na, a[1] / na, a[2] / na];
	const y: Vec = [b[0] / nb, b[1] / nb, b[2] / nb];
	const k: Vec = [
		x[1] * y[2] - x[2] * y[1],
		x[2] * y[0] - x[0] * y[2],
		x[0] * y[1] - x[1] * y[0],
	];
	const s = Math.hypot(...k);
	const c = x[0] * y[0] + x[1] * y[1] + x[2] * y[2];
	if (s < 1e-9) {
		return (v) => v;
	}
	const n: Vec = [k[0] / s, k[1] / s, k[2] / s];
	return (v) => {
		const d = n[0] * v[0] + n[1] * v[1] + n[2] * v[2];
		const cr: Vec = [
			n[1] * v[2] - n[2] * v[1],
			n[2] * v[0] - n[0] * v[2],
			n[0] * v[1] - n[1] * v[0],
		];
		return [
			v[0] * c + cr[0] * s + n[0] * d * (1 - c),
			v[1] * c + cr[1] * s + n[1] * d * (1 - c),
			v[2] * c + cr[2] * s + n[2] * d * (1 - c),
		];
	};
};

// (Where the ball is in his hand at `u`, he turned so far round, from where he
// is, feet.)
const reachOf = (keys: Keys, u: number, anim: AnimName, turn: number) => {
	const { ball } = holdBall(TYPICAL, keyedAt(keys, u), anim);
	const c = Math.cos(turn);
	const sn = Math.sin(turn);
	return {
		f: ball.f * c + ball.s * sn,
		s: ball.s * c - ball.f * sn,
		u: ball.u,
	};
};
// (See Over: where the ball is as he lets it go, his own way of it and the
// film's.)
const overRim = (
	film: Film,
	own: Keys,
	span: Span,
	anim: AnimName,
	wide: number,
): Over => {
	const a = reachOf(own, span.release, anim, 0);
	const b = reachOf(
		film.keys,
		span.release,
		anim,
		filmTurnAt(film, span.release),
	);
	return {
		f: a.f - b.f,
		// (And so much more of it to reach over to the rim: see DunkHow.wide. One filmed
		// with his hand straight over him, or across him, is not carried in under the
		// ring for it, the ball down on his head: his arm gives the rest.)
		s: Math.max(a.s - b.s - wide, CARRIED_IN * (a.s - wide)),
		u: Math.min(OVER_UP, a.u - b.u),
		off: span.off,
		release: span.release,
		free: span.free ?? span.release,
		land: span.land,
	};
};

// (The last few laid, kept: most finishes of a kind take the same time over
// each part of it, so the next one from the same film is the same poses - a
// hundred kilobytes or more of them, not made again for each.)
const LAID_KEPT = 8;
const laid = new Map<string, Film>();
const laidOver = (fin: Finish, span: Span, anim: AnimName, own: Keys): Film => {
	const at = [
		span.off,
		span.release,
		span.free ?? 0,
		span.land,
		span.ms,
		span.before ?? 0,
		span.after ?? 0,
	];
	const id = `${version} ${fin.name} ${anim} ${at.map((u) => u.toFixed(4)).join(" ")}`;
	let film = laid.get(id);
	if (!film) {
		film = keysOver(fin, span);
		if (!fin.whole) {
			film = balancedAs(film, own);
		}
		if (fin.hit) {
			film.struck = true;
		}
	}
	laid.delete(id);
	laid.set(id, film);
	if (laid.size > LAID_KEPT) {
		laid.delete(laid.keys().next().value!);
	}
	return film;
};

// THE PICK: which of the filmed ones he goes up with this time. A layup is
// laid in every which way - off one foot or two, the ball up early or late,
// out wide or in by his ear - and the word for it says only that he laid it
// in: any filmed layup is one. A finger roll, a scoop, a double clutch is
// called by where the ball goes: it is played from a filmed one whose ball
// goes there, or none. Of those that suit it, the nearer his pace in - and
// where the ball goes - the likelier.
//
// The hands' way up no further from its own than this (feet, the root of
// the mean square) for a filmed one to go its way:
const HAND_OFF = 0.5;
// - and a plain layup's no further than this.
const HAND_ANY = 1.4;
const PLAIN = new Set<AnimName>(["layup", "layupHop", "powerLayup"]);
// (And those any whole one will do for: how he got it there is his own.)
const WHOLE_ANY = new Set<AnimName>([...PLAIN, "layupClutch"]);
// How much a man's pace in, against the filmed man's, counts beside that
// (feet a second, for as much as a foot of the hands' way).
const PACE_FOR = 15;
// A whole one is played as near its own time as there is one for: how long he
// is up before it goes, and after, against how long the filmed man was - so
// much of a stretch or a squeeze of either (its logarithm), and so much of
// a difference in his pace in (feet a second), for as much as a foot.
const TIME_FOR = 0.35;
const WHOLE_PACE_FOR = 7;
// (So much of his strides in it ought to have, and so much of that missing, ms.)
const STRIDES_HAD = 400;
const STRIDES_FOR = 200;
// (None that came in this much faster or slower than he does, feet a second:
// no fast break's layup for a man stood under the rim.)
const WHOLE_PACE_OFF = 11;
const offTime = (fin: Finish, span: Span): number => {
	const { off, release, land } = fin.marks;
	const ms = 1000 / fin.fps;
	const up = Math.log(span.up / Math.max(1, (release - off) * ms));
	const down = Math.log(span.down / Math.max(1, (land - release) * ms));
	// (And how much of his last strides it has: from the last he had it low - see
	// takenLow - or, cut off short of that, stood as it begins till then.)
	const strides = Math.min(STRIDES_HAD, span.before ?? 0);
	const short = Math.max(0, strides - (off - takenLow(fin)) * ms);
	return (
		(up / TIME_FOR) ** 2 + (down / TIME_FOR) ** 2 + (short / STRIDES_FOR) ** 2
	);
};
// (Off the foot on the side of the hand he lays it in with, "the wrong
// foot": men do now and then.)
const INSIDE_FOOT = 0.7;
// (Off both feet from one who went up off one, or the other way.)
const OTHER_FEET = 1;

// Which of `from` by `draw` (0-1): a rare one as often as its odds say, of every
// hundred he takes so many; the rest of the time one of the others, each as likely as
// its odds beside theirs. (Weighed against the others too, a rare one came up one time
// in ten wherever little else suited the shot.)
const drawn = (
	from: readonly (readonly [Finish, number])[],
	draw: number,
): Finish | undefined => {
	let left = 1;
	let x = draw;
	let sum = 0;
	let last: Finish | undefined;
	for (const [fin, odds] of from) {
		if (fin.rare === undefined) {
			sum += odds;
			last = fin;
			continue;
		}
		if (x < odds) {
			return fin;
		}
		x -= odds;
		left -= odds;
	}
	x *= sum / left;
	for (const [fin, odds] of from) {
		if (fin.rare !== undefined) {
			continue;
		}
		x -= odds;
		if (x <= 0) {
			return fin;
		}
	}
	return last;
};
const oddsOf = (fin: Finish): number => fin.rare ?? fin.odds ?? 1;

// HIT ON HIS WAY UP. A man who meets a body as he goes up finishes as men do who were
// met the same way: his chest back off it or over away from it, the ball out past the
// man and up late, a leg out to hold him level, down wherever that leaves him. So it is
// one of those he is drawn as, all of him - how long after he left the floor he was hit
// (ms; before, less than none), and which way it sent him (ahead, and to his left: any
// length), his right hand the one he lays it in with.
export type Struck = { ms: number; way: readonly [number, number] };
// (So much sooner or later, or so much further round, is as unlike it as the other -
// ms, radians - and none any further off it than that altogether.)
const HIT_WHEN = 170;
const HIT_ROUND = 0.9;
const HIT_LIKE = 2;
const offHit = (fin: Finish, hit: Struck): number => {
	const {
		at,
		way: [f, l],
	} = fin.hit!;
	const ms = ((at - fin.marks.off) * 1000) / fin.fps;
	const [f0, l0] = hit.way;
	const round = Math.atan2(f * l0 - l * f0, f * f0 + l * l0);
	return ((hit.ms - ms) / HIT_WHEN) ** 2 + (round / HIT_ROUND) ** 2;
};

// WHERE THE RIM IS FROM HIM. A man has the ball out towards the rim as he lets it go:
// up in front of him going straight at it, out to his side going by it, back over his
// shoulder past it. So how far out a filmed man had it, and which way, says where his
// rim was - and he is the likelier, the nearer that is to where this man would have to
// reach (all feet, flat on the floor: ahead the way he goes in, and to his left).
export type Flat = readonly [number, number];
// (So far apart is as unlike it as the other things it is weighed against; a man who was
// hit, none further off it than this many of those: there are other ways to go up.)
const REACH_OFF = 1.5;
const REACH_LIKE = 1.5;
const ballsOut = new WeakMap<Finish, Flat>();
const ballOut = (fin: Finish): Flat => {
	let r = ballsOut.get(fin);
	if (!r) {
		const k = nearest(fin, fin.marks.release);
		const s = skeleton(TYPICAL, poseAt(fin, k));
		const f = s.armR.end.f - s.chest.f;
		const l = s.armR.end.s - s.chest.s;
		const turn = turnedAt(fin, k);
		const c = Math.cos(turn);
		const n = Math.sin(turn);
		// (Round to his right, a turn is.)
		r = [f * c + l * n, l * c - f * n];
		ballsOut.set(fin, r);
	}
	return r;
};
const offRim = (fin: Finish, rim: Flat): number => {
	const [f, l] = ballOut(fin);
	const far = Math.hypot(...rim);
	const by = far > 0 ? Math.min(1, Math.hypot(f, l) / far) : 0;
	return Math.hypot(f - rim[0] * by, l - rim[1] * by) / REACH_OFF;
};
// A finish of his (its anim, as it is drawn - his own way of it) over
// `span`, come in at `pace`; `draw` (0-1) his luck of the draw, the same
// every time this one of his is drawn; `rim` where it is from him as he lets it go.
// Undefined: none, its own keys. (A dunk: see dunkFor.)
export const finishFor = (
	anim: AnimName,
	span: Span,
	pace: number,
	draw: number,
	kind?: typeof BLOCK,
	hit?: Struck,
	rim?: Flat,
	// (A floater or a hook: whether he goes up off both feet - see goesUp.ts offBoth.)
	two?: boolean,
): Film | undefined => {
	const own = ownKeysOf(anim);
	if (!own || ready.length === 0) {
		return undefined;
	}
	if (kind === BLOCK) {
		// (Any of them: there is the one way to go and get it.)
		const all = ready.filter((fin) => fin.kind === kind);
		const fin = all[Math.floor(draw * all.length)];
		return fin && laidOver(fin, span, anim, own);
	}
	const most = PLAIN.has(anim) ? HAND_ANY : HAND_OFF;
	const sort = SORTS.get(anim);
	const shape = shapeOfOwn(anim, own, span, false);
	const want = SAID_TWO.has(sort) ? { ...shape, two: two === true } : shape;
	const fits: [Finish, number][] = [];
	const struck: [Finish, number][] = [];
	for (const fin of ready) {
		const met = fin.hit && hit ? offHit(fin, hit) : 0;
		const wide = fin.whole && rim ? offRim(fin, rim) : 0;
		if (
			fin.kind === BLOCK ||
			fin.kind === DUNK ||
			(fin.hit &&
				(!hit || met > HIT_LIKE || wide > REACH_LIKE || sort === "reverse")) ||
			(fin.sort !== sort && (fin.sort !== undefined || NOT_LAID.has(sort))) ||
			(fin.whole === true && Math.abs(pace - fin.pace) > WHOLE_PACE_OFF)
		) {
			continue;
		}
		const s = shapeOfFilm(fin);
		// (A whole one is a layup as a man laid it in, however he did: there
		// is no wrong way for a plain one to go - nor for one of his sort.)
		const free =
			fin.whole === true &&
			(sort === undefined ? WHOLE_ANY.has(anim) : fin.sort === sort);
		if (s.two !== want.two && ((!free && !fin.hit) || SAID_TWO.has(sort))) {
			continue;
		}
		let d = 0;
		for (let k = 0; k < s.hand.length; k++) {
			d += (s.hand[k]! - want.hand[k]!) ** 2;
		}
		const off = Math.sqrt(d / s.hand.length);
		if (off > most && !free && !fin.hit) {
			continue;
		}
		const odds =
			oddsOf(fin) *
			Math.exp(
				-((off / most) ** 2) -
					met -
					wide ** 2 -
					((pace - fin.pace) / (fin.whole ? WHOLE_PACE_FOR : PACE_FOR)) ** 2 -
					(fin.whole ? offTime(fin, span) : 0) -
					(s.two !== want.two
						? OTHER_FEET
						: s.two || s.left === want.left
							? 0
							: INSIDE_FOOT),
			);
		(fin.hit ? struck : fits).push([fin, odds]);
	}
	const fin = drawn(struck.length > 0 ? struck : fits, draw);
	return fin && laidOver(fin, span, anim, own);
};

// A MAN'S OWN, OUT OF REAL ONES. A floater, a hook: no film of either. What is known
// of one is how the ball goes up - on the one hand, pushed soft and high.
// The rest of him does what any man's body does going up and coming down off
// a finish: his trunk leans and turns through it, his other arm comes off the
// ball and drops, the arm he shot with falls after it. So that is made for
// him, a new one each time, from two men filmed whole: one of them his own
// (by who he is - he goes up much the same way every time), the other
// whichever suits this one, so much of each, both off the feet the first
// went up off. The arm he shoots with is the shot's up to letting it go, and
// goes over to theirs once it has.
//
// (How much of it is his own man, at the least and the most.)
const MADE_OWN: [number, number] = [0.5, 0.78];
// (The arm let go of its own way so long after the ball, ms.)
const ARM_AFTER = 50;
// (The ball brought up as late as men do: his arm there this long behind the
// shot's keys, at the most, this long before it goes - half as much by twice
// that - ms.)
const ARM_LATE = 90;
const ARM_LATE_AT = 200;
// (How long before he leaves the floor the shot's own arm starts up, ms.)
const OWN_LOADS = 365;
const SHOT_ARM: (keyof Pose)[] = ["shN", "elN", "abN", "wrN", "elbowN"];
const OFF_ARM: (keyof Pose)[] = ["shF", "elF", "abF", "wrF", "elbowF"];
const ARMS = [...SHOT_ARM, ...OFF_ARM];
// (Which shots are made this way: which of a man's arms are the shot's own up
// to its going - a hook's other one held up between the ball and his man - and
// how late they come up; and over how long they go over to the filmed men's
// after it, ms.)
type Made = { arms: (keyof Pose)[]; late: number; over: number };
const MADE_FLOAT: Made = { arms: SHOT_ARM, late: ARM_LATE, over: 150 };
const MADE_HOOK: Made = {
	arms: [...ARMS, "free"],
	late: 0,
	over: 230,
};
export const MADE = new Map<AnimName, Made>([
	["floater", MADE_FLOAT],
	["floaterKick", MADE_FLOAT],
	["hook", MADE_HOOK],
	["hookSky", MADE_HOOK],
]);
// (He puts it up in front of him: the further round from the rim a filmed man
// was as his went, the less he suits it, and the two of them the same way
// round as they come down - radians.)
const MADE_FACES = 0.8;
const MADE_ROUND = 0.8;
const roundAt = (fin: Finish, m: number) => turnedAt(fin, nearest(fin, m));
// (A pose for each of these, ms.)
const MADE_EACH = 33;
const smooth = (x: number) => {
	const w = clamp(x);
	return w * w * (3 - 2 * w);
};
// (The keys either side of `u`, and how far from the one to the other.)
const between = (keys: Keys, u: number): [Pose, Pose, number] => {
	for (let k = 1; k < keys.length; k++) {
		const [u1, p1] = keys[k]!;
		if (u1 >= u) {
			const [u0, p0] = keys[k - 1]!;
			return [p0, p1, u1 > u0 ? clamp((u - u0) / (u1 - u0)) : 1];
		}
	}
	const last = keys.at(-1)![1];
	return [last, last, 0];
};
const madeFrom = (
	a: Finish,
	b: Finish,
	x: Film,
	y: Film,
	share: number,
	span: Span,
	// (The shot's own arm, if it has one: its keys, and how it goes over to
	// theirs.)
	own?: Keys,
	made?: Made,
): Film => {
	const { off, release, land } = span;
	// (How far through the act is so long before letting it go, or after. The
	// shot's own arm comes up in the last OWN_LOADS on the floor: with two strides
	// to go first, the ball is carried low through them.)
	const late = (u: number): number => {
		const rise = span.up / Math.max(1e-6, release - off);
		const run = (span.before ?? off * span.ms) / Math.max(1e-6, off);
		const comes =
			Math.min(OWN_LOADS, run * Math.max(1e-6, off)) / Math.max(1e-6, off);
		const ms = u >= off ? (release - u) * rise : span.up + (off - u) * run;
		const lag =
			made!.late *
			smooth(ms / ARM_LATE_AT) *
			(1 - 0.5 * smooth(ms / ARM_LATE_AT - 1));
		const at = ms + lag;
		return Math.max(
			0,
			at <= span.up ? release - at / rise : off - (at - span.up) / comes,
		);
	};
	const fall = span.down / Math.max(1e-6, land - release);
	// (His arms come down as quick as the filmed men's did, however long he is
	// up there after it: how far on that is.)
	const armsOn = (fin: Finish, u: number): number => {
		const ms = ((fin.marks.land - fin.marks.release) * 1000) / fin.fps;
		return Math.min(
			1,
			u + Math.max(0, u - release) * Math.max(0, span.down / ms - 1),
		);
	};
	const mixed = (
		m: Keys,
		n: Keys,
		u: number,
		v = u,
		out = { ...between(m, u)[0] },
		fields = SAYS,
	): Pose => {
		const [p0, p1, pw] = between(m, u);
		const [q0, q1, qw] = between(n, v);
		for (const f of fields) {
			out[f] =
				(p0[f] + (p1[f] - p0[f]) * pw) * share +
				(q0[f] + (q1[f] - q0[f]) * qw) * (1 - share);
		}
		return out;
	};
	const at = (u: number): Pose => {
		const out = mixed(x.keys, y.keys, u);
		if (!own || !made) {
			return out;
		}
		if (u > release) {
			mixed(x.keys, y.keys, armsOn(a, u), armsOn(b, u), out, ARMS);
		}
		const w =
			u <= release ? 0 : smooth(((u - release) * fall - ARM_AFTER) / made.over);
		if (w < 1) {
			const arm = keyedSmooth(own, u < release ? late(u) : u);
			for (const f of made.arms) {
				out[f] = arm[f] + (out[f] - arm[f]) * w;
			}
		}
		return out;
	};
	const turnAt = (u: number) =>
		filmTurnAt(x, u) * share + filmTurnAt(y, u) * (1 - share);
	// (Its marks each a pose of its own, the rest evenly between them.)
	const times: number[] = [];
	const marks = [0, off, release, span.free ?? release, land, 1];
	for (let k = 1; k < marks.length; k++) {
		const [u0, u1] = [marks[k - 1]!, marks[k]!];
		const n =
			u1 > u0 ? Math.max(1, Math.round(((u1 - u0) * span.ms) / MADE_EACH)) : 0;
		for (let i = 0; i < n; i++) {
			times.push(u0 + ((u1 - u0) * i) / n);
		}
	}
	times.push(1);
	const tails = [...new Set([...x.tail!, ...y.tail!].map(([ms]) => ms))].sort(
		(m, n) => m - n,
	);
	return {
		keys: times.map((u) => [u, at(u)]),
		turn: times.map((u) => [u, turnAt(u)]),
		round: x.round! * share + y.round! * (1 - share),
		tail: tails.map((ms) => [ms, mixed(x.tail!, y.tail!, ms)]),
	};
};
// One of these of his: `who` (0-1) his own, the same all his life, `draw`
// this one's.
export const madeFor = (
	anim: AnimName,
	span: Span,
	pace: number,
	who: number,
	draw: number,
	two = false,
): Film | undefined => {
	const own = ownKeysOf(anim);
	const made = MADE.get(anim);
	if (!own || !made) {
		return undefined;
	}
	const want = { ...shapeOfOwn(anim, own, span, false), two };
	const fits = ready.flatMap((fin): [Finish, number][] => {
		if (
			!fin.whole ||
			!fin.feet ||
			fin.kind === DUNK ||
			fin.kind === BLOCK ||
			fin.sort !== undefined ||
			// (His own every time: not one seen twice a year, nor one he was hit in.)
			fin.rare !== undefined ||
			fin.hit !== undefined ||
			Math.abs(pace - fin.pace) > WHOLE_PACE_OFF
		) {
			return [];
		}
		const two = fin.feet === "two";
		const odds =
			oddsOf(fin) *
			Math.exp(
				-(((pace - fin.pace) / WHOLE_PACE_FOR) ** 2) -
					offTime(fin, span) -
					(roundAt(fin, fin.marks.release) / MADE_FACES) ** 2 -
					(two !== want.two
						? OTHER_FEET
						: two || (fin.feet === "left") === want.left
							? 0
							: INSIDE_FOOT),
			);
		return [[fin, odds]];
	});
	const a = drawn(fits, who);
	if (!a) {
		return undefined;
	}
	const down = roundAt(a, a.marks.land);
	const b =
		drawn(
			fits.flatMap(([fin, odds]): [Finish, number][] => {
				if (fin === a || fin.feet !== a.feet) {
					return [];
				}
				const off = (roundAt(fin, fin.marks.land) - down) / MADE_ROUND;
				return [[fin, odds * Math.exp(-(off ** 2))]];
			}),
			draw,
		) ?? a;
	// (Another draw out of the same luck: how much of each.)
	const more = (draw * 97) % 1;
	return madeFrom(
		a,
		b,
		keysOver(a, span),
		keysOver(b, span),
		MADE_OWN[0] + (MADE_OWN[1] - MADE_OWN[0]) * more,
		span,
		own,
		made,
	);
};

// UP WITH IT BEFORE HE IS THERE. A man throws it down over the front of the rim: the
// ball is up over the iron before it gets to it, his arm already straight, and it is his
// flight that takes it on over. A filmed man swung his up late, two strides farther out
// from the rim than ours; done as late from here, the ball came up under the ring and
// through it. So his arms have it up as much sooner as it takes from where this one goes
// up - none, most of the time - and as straight as gets it over the iron. What he does
// with them on the way is the filmed man's all the same.
//
// Where the ball is so long before he throws it down (ms) with his hand so far off him
// (reachOf): how far out from the middle of the ring, and how much higher or lower he is
// then than as it goes, feet.
export type ToRim = (ms: number, hand: V3) => { out: number; rose: number };
// (Sooner by so much at the most, a step of it at a time, ms; looked at this often.)
const SOONER_MOST = 260;
const SOONER_STEP = 20;
const LOOK_EACH = 12;
const SOFTLY = 50;
// (The ball over the ring's height by this as it goes, and into the iron by no more than
// this all told, feet.)
const GOES_OVER = 0.5;
const BRUSHES = 0.06;
// (And so much lower there is still no matter, feet: his arm gives that much as it gets to
// the rim - see ballTrue.ts overIron.)
const STRAIGHTENS = 0.35;
// (His arm straighter for it from so long before, and till so long after, ms.)
const REACHES = [260, 180] as const;
const armsAt = (
	film: Film,
	arms: (u: number) => Pose,
	w: (u: number) => number,
): Film => ({
	...film,
	keys: film.keys.map(([u, q]): Keys[number] => {
		const k = w(u);
		if (k <= 0) {
			return [u, q];
		}
		const to = arms(u);
		const out = { ...q };
		for (const f of ARMS) {
			out[f] = q[f] + (to[f] - q[f]) * k;
		}
		return [u, out];
	}),
});
const reachesIt = (
	film: Film,
	own: Keys,
	span: Span,
	anim: AnimName,
	wide: number,
): Film => {
	const { release } = span;
	const rise = span.up / Math.max(1e-6, release - span.off);
	const fall = span.down / Math.max(1e-6, span.land - release);
	const arm = keyedAt(own, release);
	let out = film;
	for (let k = 0.2; k <= 1.001; k += 0.2) {
		const { u } = overRim(out, own, span, anim, wide);
		if (u < OVER_UP - 1e-6) {
			break;
		}
		out = armsAt(
			film,
			() => arm,
			(at) =>
				k *
				smooth(
					1 -
						(at <= release
							? ((release - at) * rise) / REACHES[0]
							: ((at - release) * fall) / REACHES[1]),
				),
		);
	}
	return out;
};
const upBefore = (
	film: Film,
	own: Keys,
	span: Span,
	anim: AnimName,
	toRim: ToRim,
	wide: number,
): Film => {
	const { off, release } = span;
	const rise = span.up / Math.max(1e-6, release - off);
	const run = (span.before ?? off * span.ms) / Math.max(1e-6, off);
	// (So much sooner at `u`: all there is of it in the air, none of it yet as he goes
	// into it, and there as he throws it down all the same.)
	const sooner = (by: number, u: number): number => {
		if (u >= release) {
			return u;
		}
		const ms = u >= off ? (release - u) * rise : span.up + (off - u) * run;
		// (None of it left from `by` before, come to softly.)
		const left = (ms - by + Math.hypot(ms - by, SOFTLY)) / 2;
		const then = (Math.hypot(by, SOFTLY) - by) / 2;
		const all = Math.max(0, ms - Math.max(0, left - then));
		const at = ms - all * (1 - smooth((ms - span.up) / Math.max(1, off * run)));
		return at <= span.up ? release - at / rise : off - (at - span.up) / run;
	};
	const led = (by: number): Film =>
		by === 0
			? film
			: armsAt(
					film,
					(u) => keyedAt(film.keys, sooner(by, u)),
					(u) => (u < release ? 1 : 0),
				);
	// (How far into the iron and the net it is on its way up, all told.)
	const through = (f: Film): number => {
		const over = overRim(f, own, span, anim, wide);
		const reach = (u: number): V3 => {
			const h = reachOf(f.keys, u, anim, filmTurnAt(f, u));
			const w = overAt(over, u);
			return { f: h.f + over.f * w, s: h.s + over.s * w, u: h.u + over.u * w };
		};
		const last = reach(release);
		let sum = 0;
		for (let ms = LOOK_EACH; ms < span.up; ms += LOOK_EACH) {
			const hand = reach(release - ms / rise);
			const { out, rose } = toRim(ms, hand);
			const up = GOES_OVER + rose + hand.u - last.u;
			if (out < RING + TOUCH && up > -NET_DEPTH) {
				const from = Math.max(0, out - RING);
				sum += Math.max(
					0,
					Math.sqrt(TOUCH * TOUCH - from * from) - up - STRAIGHTENS,
				);
			}
		}
		return sum;
	};
	let best = film;
	let least = through(film);
	for (
		let by = SOONER_STEP;
		by <= SOONER_MOST && least > BRUSHES;
		by += SOONER_STEP
	) {
		const f = led(by);
		const into = through(f);
		if (into < least) {
			best = f;
			least = into;
		}
	}
	return best;
};

// A DUNK OF HIS OWN, OUT OF REAL ONES, the same way: no two men throw one down
// alike, nor one man twice. Two men, so much of each - one the way he dunks, all
// his life, the other this time's - and each of them a filmed man who went up
// off the feet this one goes up off, his arms his own if he threw it down in as
// many hands, or another's who did. The ball over the rim as the game has it,
// whatever way his arms got it there (see overRim).
const SHOWS = new Map<AnimName, Show>([
	["dunkPump", "pumped"],
	["dunkPump1", "pumped"],
	["windmill", "swung"],
	["tomahawk", "swung"],
	["tomahawkTwo", "swung"],
]);
// (One all but all the way round in the air: none on film.)
const NOT_FILMED = new Set<AnimName>(["dunk360"]);
// (A pace in so much off, feet a second, for as much as a foot; how much of a
// stretch in the time he is up there counts beside it; and how much likelier a
// man whose arms are his own than one with another's.)
const DUNK_PACE_FOR = 10;
const DUNK_TIME = 0.5;
const OTHER_ARMS = 1.2;
// (The two of them turned much the same way as it goes down, radians.)
const DUNK_ROUND = 0.8;
// (Where his hand has the ball as it goes, from where he is, feet: the nearer
// where this one's own is, the less far he is moved to have it over the rim, and
// the likelier he is - this far off for as much as a foot.)
const DUNK_REACH = 0.9;
const reaches = new WeakMap<Finish, { f: number; s: number }>();
const reachOfFilm = (fin: Finish) => {
	let at = reaches.get(fin);
	if (!at) {
		const { keys } = keysOver(fin, SPAN);
		at = reachOf(
			keys,
			SPAN.release,
			fin.hands === "two" ? "dunk" : "dunk1",
			roundAt(fin, fin.marks.release),
		);
		reaches.set(fin, at);
	}
	return at;
};
type Dunker = { body: Finish; arms: Finish };
export const dunkFor = (
	anim: AnimName,
	span: Span,
	pace: number,
	who: number,
	draw: number,
	own: Keys,
	toRim?: ToRim,
	// (So much farther to reach over to the rim: see dunkThrough.ts DunkHow.)
	wide = 0,
): Film | undefined => {
	if (NOT_FILMED.has(anim)) {
		return undefined;
	}
	const want = shapeOfOwn(anim, own, span, true);
	const show = SHOWS.get(anim);
	const dunks = ready.filter((fin) => fin.kind === DUNK && fin.whole);
	const handed = dunks.filter(
		(fin) => (fin.hands === "two") === want.both && fin.show === show,
	);
	// (Reaching so much farther over to it: see `wide`.)
	const has = reachOf(own, span.release, anim, 0);
	const over = { f: has.f, s: has.s - wide };
	const timed = (fin: Finish) =>
		((pace - fin.pace) / DUNK_PACE_FOR) ** 2 + offTime(fin, span) * DUNK_TIME;
	const bodies = dunks.flatMap((fin): [Finish, number][] => {
		if (
			(fin.feet === "two") !== want.two ||
			(fin.show !== undefined && fin.show !== show)
		) {
			return [];
		}
		const { f, s } = reachOfFilm(fin);
		const odds =
			oddsOf(fin) *
			Math.exp(
				-timed(fin) -
					(Math.hypot(f - over.f, s - over.s) / DUNK_REACH) ** 2 -
					(want.two || (fin.feet === "left") === want.left ? 0 : INSIDE_FOOT) -
					(handed.includes(fin) ? 0 : OTHER_ARMS),
			);
		return [[fin, odds]];
	});
	const dunker = (
		from: [Finish, number][],
		luck: number,
	): Dunker | undefined => {
		const body = drawn(from, luck);
		const arms =
			body && handed.includes(body)
				? body
				: drawn(
						handed.map((fin) => [fin, Math.exp(-timed(fin))]),
						(luck * 31) % 1,
					);
		return body && arms && { body, arms };
	};
	const a = dunker(bodies, who);
	if (!a) {
		return undefined;
	}
	const round = roundAt(a.body, a.body.marks.release);
	const b =
		dunker(
			bodies.flatMap(([fin, odds]): [Finish, number][] => {
				if (fin === a.body) {
					return [];
				}
				const off = (roundAt(fin, fin.marks.release) - round) / DUNK_ROUND;
				return [[fin, odds * Math.exp(-(off ** 2))]];
			}),
			draw,
		) ?? a;
	const laidBy = ({ body, arms }: Dunker): Film => {
		const film = keysOver(body, span);
		return arms === body ? film : withArms(film, keysOver(arms, span));
	};
	const more = (draw * 97) % 1;
	const share = MADE_OWN[0] + (MADE_OWN[1] - MADE_OWN[0]) * more;
	const made = madeFrom(a.body, b.body, laidBy(a), laidBy(b), share, span);
	const reaches = reachesIt(made, own, span, anim, wide);
	const film = toRim
		? upBefore(reaches, own, span, anim, toRim, wide)
		: reaches;
	film.over = overRim(film, own, span, anim, wide);
	return film;
};
// (A man's way of it with another's arms, about his own shoulders.)
const withArms = (film: Film, other: Film): Film => {
	const armed = (keys: Keys, theirs: Keys): Keys =>
		keys.map(([u, q]) => {
			const [p0, p1, w] = between(theirs, u);
			const out = { ...q };
			for (const f of ARMS) {
				out[f] = p0[f] + (p1[f] - p0[f]) * w;
			}
			return [u, out];
		});
	return {
		...film,
		keys: armed(film.keys, other.keys),
		tail: film.tail && armed(film.tail, other.tail!),
	};
};
