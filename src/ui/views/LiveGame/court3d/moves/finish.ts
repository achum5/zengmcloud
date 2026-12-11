// REAL FINISHES AT THE RIM, FROM GAME FILM. NBA men's layups lifted off
// broadcast film a frame at a time - each a man's joints (see library.ts),
// gather to landing, with the moments it turns on: off the floor, the ball
// let go, down again (Move.marks) - fetched once (public/img/moves/
// finishes.bin, packed by moves/finishes.tool.test.ts) and put into
// the game's own language: each frame the pose (see poses.ts Pose) that
// puts our man's bones the ways the filmed man's went, found against the
// game's own skeleton. A finish at the rim (poses.ts LAYUPS) is then played
// from whichever filmed one goes the way its own keys do - up off the same
// feet, the ball carried up the same way - laid over its span: off the floor
// as it has him go up, the ball let go as it leaves his hand, down as it has
// him land; up as high as his own jump has him (the act's: the film's jump
// is the filmed man's); turned in the air as the filmed man was, from the
// way he went in to it, and back round to square as he comes down. One for
// the other hand is the same turned round (as every finish is: see poses.ts
// mirror). None that goes its way, or none in yet: its own keys, as ever.
//
// Only the picture: where the ball goes, and when, is the game's.

import { ANIMS, type AnimName, pose, type Pose, skeleton } from "../poses.ts";
import {
	EVERY,
	FIT,
	filmWays,
	fitFrame,
	kept,
	MISFIT,
	poseFrom,
	R,
	smoothed,
	STEPS,
	STEPS_FIRST,
	TYPICAL,
} from "./fit.ts";
import { J, type Move, unpack } from "./library.ts";
import { trunkOf } from "./retarget.ts";

export const FINISHES_URL = "/img/moves/finishes.bin?v=1";

type Keys = [number, Pose][];
// A filmed finish laid over an act: his poses through it (as an act's own
// keys are), and how far round he is turned through it (radians, round to
// his right - see Finish's turn), each at its fraction of the act.
export type Film = { keys: Keys; turn: [number, number][] };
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

// A filmed finish as the game plays it: the pose each so often (`at`, its
// frames), and what it is.
export type Finish = {
	move: Move;
	at: number[];
	poses: Pose[];
	// How fast he came in to it (feet a second, our man's legs: see pace).
	pace: number;
	// How near our man came to him, off the floor (the fit's mean misfit).
	fit: number;
	// How far round he is, each pose, from the way he went in to it
	// (radians, round to his right, as the game's yaw turns): his hips
	// turned as the filmed man's were up to letting the ball go, then
	// coming back round to square by the time he is down.
	turn: number[];
};

// One our man can't follow closely in the air - no more off than this on
// the mean, there - left out: a filmed finish the film's tracking kept
// losing him in, not a good one to play.
const FIT_OFF = 0.25;

// How fast he came in to it over the last quarter second before he left
// the floor (feet a second, our man's legs).
const PACE_S = 0.25;
const paceOf = (m: Move): number => {
	const off = m.marks?.off ?? 0;
	const a = Math.max(0, Math.round(off - PACE_S * m.fps));
	if (off <= a) {
		return 0;
	}
	const d = Math.hypot(
		m.root[off * 4]! - m.root[a * 4]!,
		m.root[off * 4 + 1]! - m.root[a * 4 + 1]!,
	);
	return (d * (TYPICAL.thigh + TYPICAL.shin) * m.fps) / (off - a);
};

// (Which way he went in to it, over the last of his time on the floor; and
// which way his hips faced a frame: x, z, as the move's root has them.)
const wayIn = (m: Move): [number, number] => {
	const off = m.marks?.off ?? 0;
	const a = Math.max(0, Math.round(off - PACE_S * m.fps));
	const wx = m.root[off * 4]! - m.root[a * 4]!;
	const wz = m.root[off * 4 + 1]! - m.root[a * 4 + 1]!;
	const n = Math.hypot(wx, wz);
	return n > 1e-6
		? [wx / n, wz / n]
		: [m.root[off * 4 + 2]!, m.root[off * 4 + 3]!];
};
const facing = (m: Move, i: number): [number, number] => [
	m.root[i * 4 + 2]!,
	m.root[i * 4 + 3]!,
];
// (Turned from (ax, az) to (bx, bz), anticlockwise, radians.)
const turnOf = (ax: number, az: number, bx: number, bz: number) =>
	Math.atan2(ax * bz - az * bx, ax * bx + az * bz);
function* finishOf(m: Move): Generator<undefined, Finish | undefined> {
	const j = new Float32Array(J * 3);
	const [wx, wz] = wayIn(m);
	const rel = m.marks?.release ?? 0;
	const land = m.marks?.land ?? m.n - 1;
	const film = new Array<number>(R).fill(0);
	const turned: number[] = [];
	let was = 0;
	const at: number[] = [];
	const xs: number[][] = [];
	let air = 0;
	let airN = 0;
	let x: number[] | undefined;
	for (let i = 0; i < m.n; i += EVERY) {
		j.set(m.joints.subarray(i * J * 3, (i + 1) * J * 3));
		filmWays(j, film);
		const first = x === undefined;
		if (!x) {
			const t = trunkOf(j);
			const base = pose({});
			x = kept(
				FIT.map((k) =>
					k === "lean"
						? t.lean
						: k === "twist"
							? t.twist
							: k === "tilt"
								? t.tilt
								: base[k],
				),
			);
		}
		const f = yield* fitFrame(x, film, first ? STEPS_FIRST : STEPS);
		x = f.x;
		if (i >= (m.marks?.off ?? 0) && i <= (m.marks?.land ?? m.n)) {
			air += f.e;
			airN++;
		}
		if (f.e <= MISFIT) {
			const [fx, fz] = facing(m, i);
			const now = turnOf(wx, wz, fx, fz);
			// (Kept going round, not back the short way past half a turn.)
			was =
				at.length === 0
					? now
					: was + Math.atan2(Math.sin(now - was), Math.cos(now - was));
			at.push(i);
			xs.push([...f.x]);
			turned.push(was);
		}
	}
	const poses = smoothed(xs).map(poseFrom);
	const fit = air / Math.max(1, airN);
	if (!m.marks || poses.length < 4 || fit > FIT_OFF) {
		return undefined;
	}
	// (As far round as he was at landing taken off again from letting the
	// ball go to landing - eased - so he comes down square.)
	const round = smoothed(turned.map((a) => [a])).map(([a]) => a!);
	let down = round.length - 1;
	for (let k = 0; k < at.length; k++) {
		if (at[k]! >= land) {
			down = k;
			break;
		}
	}
	const back = round[down]!;
	const turn = round.map((a, k) => {
		const i = at[k]!;
		if (i >= land) {
			return 0;
		}
		const w = Math.min(1, Math.max(0, (i - rel) / Math.max(1, land - rel)));
		return a - back * w * w * (3 - 2 * w);
	});
	return { move: m, at, poses, pace: paceOf(m), fit, turn };
}

// THE LIBRARY: each filmed finish as it is fitted - laid in with his right
// (see finishes.tool.test.ts) - in the order of the file.
let ready: Finish[] = [];
let loading: Promise<void> | undefined;
// (Bumped as they come in: what was worked out before is worked out again -
// see evaluate.ts filmedKeys.)
let version = 0;
export const finishesVersion = () => version;

// Fitted a little at a time on the page - no more than this long a go (ms),
// a go about each frame - so the picture never stutters for it; all of them
// in together once done.
const SLICE_MS = 4;
const SLICE_EVERY_MS = 16;
const fitAll = (moves: Move[]): Promise<void> =>
	new Promise((done) => {
		const todo = moves.map((m) => finishOf(m));
		const fitted: Finish[] = [];
		let k = 0;
		const go = () => {
			const until = performance.now() + SLICE_MS;
			while (k < todo.length && performance.now() < until) {
				const step = todo[k]!.next();
				if (step.done) {
					if (step.value) {
						fitted.push(step.value);
					}
					k += 1;
				}
			}
			if (k < todo.length) {
				setTimeout(go, SLICE_EVERY_MS);
			} else {
				ready = fitted;
				version += 1;
				done();
			}
		};
		go();
	});

export const loadFinishes = (): Promise<void> => {
	loading ??= fetch(FINISHES_URL)
		.then((r) => {
			if (!r.ok) {
				throw new Error(`finishes: ${r.status}`);
			}
			// (Gzipped - see library.ts's pack.)
			return new Response(
				r.body!.pipeThrough(new DecompressionStream("gzip")),
			).arrayBuffer();
		})
		.then((buf) => fitAll(unpack(buf)))
		.catch((error: unknown) => {
			// (Not to be had: tried again the next time it is asked for.)
			loading = undefined;
			throw error;
		});
	return loading;
};
// (For tests and tools: the library as given, fitted there and then.)
export const setFinishes = (moves: readonly Move[] | undefined) => {
	ready = [];
	version += 1;
	for (const m of moves ?? []) {
		const g = finishOf(m);
		let step = g.next();
		while (!step.done) {
			step = g.next();
		}
		if (step.value) {
			ready.push(step.value);
		}
	}
	loading = moves ? Promise.resolve() : undefined;
};
export const finishesNow = (): readonly Finish[] => ready;

// HOW AN ACT GOES: the fractions of it he leaves the floor at, lets the
// ball go at and lands at, and how long it is (ms).
export type Span = { off: number; release: number; land: number; ms: number };
// (Spans this near one another are the same span.)
const spanId = (span: Span) =>
	`${span.off.toFixed(3)} ${span.release.toFixed(3)} ${span.land.toFixed(3)} ${Math.round(span.ms / 10)}`;

// A filmed finish laid over a span: its frames before he leaves the floor
// played as fast as the film's own (as much of the gather as there is
// time for), its time in the air stretched or squeezed to the span's - off
// the floor, the ball gone and down again just as the span has them - and
// as much of its landing as is left, at its own pace.
const laid = new WeakMap<Finish, Map<string, Film>>();
export const keysOver = (fin: Finish, span: Span): Film => {
	const id = spanId(span);
	let byId = laid.get(fin);
	const had = byId?.get(id);
	if (had) {
		return had;
	}
	const m = fin.move;
	const { off, release, land } = m.marks as {
		off: number;
		release: number;
		land: number;
	};
	const fps = m.fps;
	const before = Math.min(off, (span.off * span.ms * fps) / 1000);
	const after = ((1 - span.land) * span.ms * fps) / 1000;
	// The film's frame `i` as a fraction of the act.
	const uOf = (i: number) =>
		i <= off
			? span.off - ((off - i) / Math.max(1e-6, before)) * span.off
			: i <= release
				? span.off +
					((i - off) / Math.max(1e-6, release - off)) *
						(span.release - span.off)
				: i <= land
					? span.release +
						((i - release) / Math.max(1e-6, land - release)) *
							(span.land - span.release)
					: span.land + ((i - land) / Math.max(1e-6, after)) * (1 - span.land);
	const keys: Keys = [];
	const turn: [number, number][] = [[0, 0]];
	fin.at.forEach((i, k) => {
		const u = uOf(i);
		if (u >= -0.05 && u <= 1.05) {
			keys.push([u, fin.poses[k]!]);
		}
		if (u > 0 && u < 1) {
			// (Come round into it from square over his time on the floor,
			// from the way the game has him facing as he goes into it.)
			const w = Math.min(1, u / Math.max(1e-6, span.off));
			turn.push([u, fin.turn[k]! * w * w * (3 - 2 * w)]);
		}
	});
	turn.push([1, 0]);
	// (From 0 to 1 whole: the first and last as they are at either end.)
	const at = (u: number): Pose => {
		for (let k = 1; k < keys.length; k++) {
			if (keys[k]![0] >= u) {
				const [u0, p0] = keys[k - 1]!;
				const [u1, p1] = keys[k]!;
				const w = u1 > u0 ? Math.min(1, Math.max(0, (u - u0) / (u1 - u0))) : 1;
				const out = { ...p0 };
				for (const f of FIT) {
					out[f] = p0[f] + (p1[f] - p0[f]) * w;
				}
				return out;
			}
		}
		return keys.at(-1)![1];
	};
	const inside = keys.filter(([u]) => u > 0 && u < 1);
	const out: Film = { keys: [[0, at(0)], ...inside, [1, at(1)]], turn };
	if (!byId) {
		byId = new Map();
		laid.set(fin, byId);
	}
	byId.set(id, out);
	return out;
};

// WHAT A FINISH IS, as either its own keys or a filmed one has it: off
// both feet or one - and if one, which - and the shooting hand's way up
// (how high over his head, how far out from his chest - whichever way, as
// he turns in the air - through the rise and as it goes), all on a typical
// man.
type Shape = { two: boolean; left: boolean; hand: number[] };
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
// (The shooting hand looked at so far up through the rise, and at the top.)
const RISE_AT = [0.25, 0.5, 0.75, 1];
const shapeOf = (keys: Keys, span: Span): Shape => {
	const sk = (u: number) => skeleton(TYPICAL, keyedAt(keys, u));
	let both = 0;
	const looks = 3;
	for (let k = 0; k < looks; k++) {
		const s = sk(span.off - (LAST_DOWN * (k + 0.5)) / looks);
		both += Math.abs(s.legR.end.u - s.legL.end.u) < BOTH_DOWN ? 1 : 0;
	}
	const atOff = sk(span.off - 0.01);
	const hand: number[] = [];
	for (const r of RISE_AT) {
		const s = sk(span.off + (span.release - span.off) * r);
		hand.push(
			s.armR.end.u - s.head.u,
			Math.hypot(s.armR.end.f - s.chest.f, s.armR.end.s - s.chest.s),
		);
	}
	return {
		two: both * 2 > looks,
		left: atOff.legL.end.u < atOff.legR.end.u,
		hand,
	};
};
const shapes = new WeakMap<Keys, Map<string, Shape>>();
const shapeOfKeys = (keys: Keys, span: Span): Shape => {
	let byId = shapes.get(keys);
	if (!byId) {
		byId = new Map();
		shapes.set(keys, byId);
	}
	const id = spanId(span);
	let s = byId.get(id);
	if (!s) {
		s = shapeOf(keys, span);
		byId.set(id, s);
	}
	return s;
};
// The shooting hand's way up no further from its own than this (feet, the
// root of the mean square) for a filmed one to go its way.
const HAND_OFF = 0.5;
// How much a man's pace in, against the filmed man's, counts beside that
// (feet a second, for as much as a foot of the hand's way).
const PACE_FOR = 6;

// The act's own keys (an act, see poses.ts ANIMS) over its span.
const ownKeysOf = (anim: AnimName): Keys | undefined => {
	const a = ANIMS[anim];
	return a.kind === "act" ? a.keys : undefined;
};

// HIS BALANCE IS THE GAME'S. How far his upper body leans over his hips -
// forward or back, and over to a side - is the one thing film gives least
// surely (each shot's camera tipped a little, read off the court's lines,
// tips the whole filmed man with it - and turned in the air, a lean to his
// side is a lean back from the rim). So a filmed finish leans as the act's
// own keys do, through it; what the filmed man did with his legs and arms,
// and how far round he turned, are the film's.
const balanced = new WeakMap<Film, Map<AnimName, Film>>();
const balancedAs = (film: Film, anim: AnimName, own: Keys): Film => {
	let byAnim = balanced.get(film);
	const had = byAnim?.get(anim);
	if (had) {
		return had;
	}
	const out: Film = {
		keys: film.keys.map(([u, q]) => {
			const o = keyedAt(own, u);
			return [u, { ...q, lean: o.lean, tilt: o.tilt }];
		}),
		turn: film.turn,
	};
	if (!byAnim) {
		byAnim = new Map();
		balanced.set(film, byAnim);
	}
	byAnim.set(anim, out);
	return out;
};

// THE PICK: for a finish of his (its anim, as it is drawn - his own way of
// it), over `span`, come in at `pace` - a filmed one that goes its way, the
// nearer his pace in and its way the likelier (`draw`, 0-1: the same for
// him every time he is drawn); none, its own keys.
export const finishFor = (
	anim: AnimName,
	span: Span,
	pace: number,
	draw: number,
): Film | undefined => {
	if (ready.length === 0) {
		return undefined;
	}
	const own = ownKeysOf(anim);
	if (!own) {
		return undefined;
	}
	const want = shapeOfKeys(own, span);
	const fits: [Film, number][] = [];
	for (const fin of ready) {
		const film = balancedAs(keysOver(fin, span), anim, own);
		const s = shapeOfKeys(film.keys, span);
		if (s.two !== want.two || (!s.two && s.left !== want.left)) {
			continue;
		}
		let d = 0;
		for (let k = 0; k < s.hand.length; k++) {
			d += (s.hand[k]! - want.hand[k]!) ** 2;
		}
		const off = Math.sqrt(d / s.hand.length);
		if (off > HAND_OFF) {
			continue;
		}
		fits.push([
			film,
			(off / HAND_OFF) ** 2 + ((pace - fin.pace) / PACE_FOR) ** 2,
		]);
	}
	if (fits.length === 0) {
		return undefined;
	}
	const odds = fits.map(([, cost]) => Math.exp(-cost));
	let x = draw * odds.reduce((a, b) => a + b, 0);
	for (let k = 0; k < fits.length; k++) {
		x -= odds[k]!;
		if (x <= 0) {
			return fits[k]![0];
		}
	}
	return fits.at(-1)![0];
};
