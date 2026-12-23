import {
	ANALYST_PID,
	HOST_PID,
	onAirSpots,
	THEIR_CAMERA_PID,
} from "./broadcasters.ts";
import type { Track } from "./director.ts";
import { evalPlayer } from "./evaluate.ts";
import {
	COURT_H,
	COURT_W,
	endX,
	rimPt,
	type Pt,
	type Pt3,
	type Side,
} from "./geometry.ts";
import { stoodHeights } from "./poses.ts";
import { WARMUP_MS, type Warmup } from "./pregame.ts";

// THE LEAD-IN'S TAKES: WHICH MOMENT OF THE WARM-UPS EACH SHOT SHOWS, AND
// FROM WHERE. A truck putting a game on the air has a dozen cameras rolling
// on the two teams and cuts to the one with something on it: a man's face,
// up for a shot, nobody walking across the lens. Cut to a camera instead at
// whatever the warm-ups had got to by then, it was the back of a head as
// often as not (the owner's league, 2026-12-21: two close-ups of three), or
// a man stood in front of the lens from one end of the shot to the other.
//
// So each shot is picked, as it is cut to: of all the moments of the
// warm-ups it could open on (a cut has no time in it - nobody can tell that
// they went on from somewhere else) and all the places its camera can
// stand, the best looking. One rule for every shot: the faces of whoever it
// is on turned to the lens, something of theirs going on, all of them in
// the clear part of the picture, nobody else in front of them or walking
// through. Off where everyone is as planned (his moves, his looks, his
// acts), not each man worked out in full: a few thousand sums, once a shot -
// but for the man a shot is in close on, whose head goes where the ball
// does: he is looked at as he truly stands.
// The same on every device.

// WHERE EVERYONE IS, over the whole of the warm-ups, every STEP_MS.
const STEP_MS = 250;
const STEPS = Math.floor(WARMUP_MS / STEP_MS);
type Man = {
	pid: number;
	// (Neither's: somebody stood there who isn't playing.)
	team: Side | undefined;
	x: Float32Array;
	y: Float32Array;
	// The way he faces (a unit vector on the floor).
	fx: Float32Array;
	fy: Float32Array;
	// On his way somewhere (1), or stood where he is.
	going: Uint8Array;
	// When he goes up for each of his shots.
	shots: number[];
};
const lastAt = <T>(list: readonly T[], at: (o: T) => number, t: number) => {
	let k = -1;
	while (k + 1 < list.length && at(list[k + 1]!) <= t) {
		k += 1;
	}
	return list[k];
};
const manOf = (tr: Track): Man => {
	const man: Man = {
		pid: tr.pid,
		team: tr.team,
		x: new Float32Array(STEPS),
		y: new Float32Array(STEPS),
		fx: new Float32Array(STEPS),
		fy: new Float32Array(STEPS),
		going: new Uint8Array(STEPS),
		shots: tr.acts.filter((a) => a.anim === "shoot").map((a) => a.t0),
	};
	for (let k = 0; k < STEPS; k++) {
		const t = k * STEP_MS;
		const move = lastAt(tr.moves, (m) => m.t0, t);
		let at: Pt = tr.start;
		let to: Pt | undefined;
		if (move) {
			const u = Math.min(1, (t - move.t0) / (move.t1 - move.t0));
			at = {
				x: move.from.x + (move.to.x - move.from.x) * u,
				y: move.from.y + (move.to.y - move.from.y) * u,
			};
			if (u < 1) {
				man.going[k] = 1;
				to = move.to;
			}
		}
		to ??= lastAt(tr.looks, (l) => l[0], t)?.[1] ?? rimPt(tr.team);
		const d = Math.hypot(to.x - at.x, to.y - at.y) || 1;
		man.x[k] = at.x;
		man.y[k] = at.y;
		man.fx[k] = (to.x - at.x) / d;
		man.fy[k] = (to.y - at.y) / d;
	}
	return man;
};
// The man a shot is in close on, as he truly stands: which way his face is
// turned - his feet, his shoulders and his neck after the ball together.
// (Worked out in full, so only for him, and only every FROM_STEPS.)
function* closeMan(warm: Warmup, plain: Man): Generator<void, Man> {
	const part = warm.parts.find((p) => p.tracks.has(plain.pid)) ?? warm.tl;
	const man: Man = {
		...plain,
		fx: new Float32Array(STEPS),
		fy: new Float32Array(STEPS),
	};
	for (let k = 0; k < STEPS; k += FROM_STEPS) {
		const st = evalPlayer(part, plain.pid, k * STEP_MS);
		const a = st.yaw + ((st.look ?? 0) * Math.PI) / 180;
		man.fx.fill(Math.cos(a), k, k + FROM_STEPS);
		man.fy.fill(Math.sin(a), k, k + FROM_STEPS);
		yield;
	}
	return man;
}
// Those on the air out on the floor among them (see broadcasters.ts), and
// their camera: in a shot's way like anybody.
const onAirThere = (): [number, Pt][] => {
	const { host, analyst, cameraman } = onAirSpots();
	return [
		[HOST_PID, host],
		[ANALYST_PID, analyst],
		[THEIR_CAMERA_PID, cameraman],
	];
};
const stoodThere = ([pid, at]: [number, Pt]): Man => ({
	pid,
	team: undefined,
	x: new Float32Array(STEPS).fill(at.x),
	y: new Float32Array(STEPS).fill(at.y),
	fx: new Float32Array(STEPS),
	fy: new Float32Array(STEPS),
	going: new Uint8Array(STEPS),
	shots: [],
});
const menKept = new WeakMap<Warmup, Man[]>();
const menOf = (warm: Warmup): Man[] => {
	let men = menKept.get(warm);
	if (!men) {
		men = [
			...[...warm.tl.tracks.values()].map(manOf),
			...onAirThere().map(stoodThere),
		];
		menKept.set(warm, men);
	}
	return men;
};

// A WAY A SHOT CAN GO, `u` along it: where the lens is, what it looks at,
// and how wide the picture is there (feet) - on the man it is in close on,
// where he is then.
export type View = { at: Pt3; look: Pt3; width: number };
export type Way = (u: number, on: Pt) => View;

export type TakeAsk = {
	// Whose faces it is there for: one man's, a side's, or these men's.
	on: number | { side: Side } | { pids: readonly number[] };
	// How long it is on (ms), each time it has been cut to, this one last:
	// not the same moment twice.
	cuts: readonly number[];
	// The ways it can go - for a man in close, off where he is over it (the
	// middle of his spots, and the way he mostly faces, radians).
	ways: readonly Way[] | ((c: Pt, facing: number) => readonly Way[]);
	// What goes up over it, and where its view sits (shares of the picture,
	// down it): the men stood below `to` are behind a graphic there.
	clear?: { to: number; sit: number };
};
export type Take = {
	// The warm-ups' time it opens on.
	from: number;
	way: Way;
};

// (Samples over a shot; how far apart the moments looked at are, in steps;
// and how many of a man's own best moments his camera is tried for, no two
// of them closer than APART steps.)
const N = 8;
const FROM_STEPS = 2;
const BEST = 10;
const APART = 4;
// (Feet: a man nearer the lens than this fills a corner of the picture; as
// wide as he is, to be in front of another.)
const NEAR = 9;
// (In close on one man, anybody at all in front of him, all of him in the
// picture or not, is a big soft shape beside him: so much worse there than
// a piece of somebody at the side of a wide one.)
const CUT_CLOSE = 2;
const WIDE = 1.5;
// (How far up him has to be over a graphic along the foot of the picture
// for him to be seen in it, feet: his chest - his head up over the edge of
// it on its own is worse than nothing of him. A TV's picture, across to
// down.)
const STOOD = stoodHeights();
const CHEST = 0.86 * STOOD.shoulders;
const HEAD_TOP = STOOD.crown;
const TV = 16 / 9;
// (In close on a man: the least his face is turned to the lens, any time in
// it, counts for this much, up to so far round.)
const THREE_QUARTERS = 0.82;
const LEAST = 5;
const LEAST_FULL = 0.7;
// (Up for a shot, his shooting arm goes up in front of his face - and stays
// there till it goes in - to a lens off that side of him: from so long into
// it to so long, ms, and so much worse the further round that side.)
const ARM_UP = [350, 2300] as const;
const ARM_FROM = 0.08;
const ARM_OVER = 9;
// (Where the warm-ups' men first are, before the first of them is under way.)
const FIRST_MS = 1500;
// The basket's own post, behind the baseline, its pads and arm: never
// between a lens and a man (feet - see tools/court3d-arena stanchion).
const POST = { out: 3.5, across: 2.6 };

// How much of what a shot on `him` wants is there from step `k0` on,
// wherever the lens is: him facing one way through it, stood rather than on
// his way somewhere, and up for a shot past the middle of it - caught, set,
// up, and his eyes on it as it goes, there to the end.
const momentOf = (him: Man, k0: number, ms: number) => {
	let fx = 0;
	let fy = 0;
	let going = 0;
	for (let i = 0; i < N; i++) {
		const k = stepOf(k0, i, ms);
		fx += him.fx[k]! / N;
		fy += him.fy[k]! / N;
		going += him.going[k]! / N;
	}
	const from = k0 * STEP_MS;
	const shot = him.shots.some(
		(t0) => t0 >= from + 0.54 * ms && t0 <= from + 0.7 * ms,
	);
	return 4 * Math.hypot(fx, fy) - 14 * going + (shot ? 4 : 0);
};
// (The last of them at or just past the cut away, on a step he is truly
// worked out at: a man turning to go is seen to be.)
const lastStep = (ms: number) =>
	Math.ceil(ms / STEP_MS / FROM_STEPS) * FROM_STEPS;
const stepOf = (k0: number, i: number, ms: number) =>
	k0 + (i === N - 1 ? lastStep(ms) : Math.round((i * ms) / (N - 1) / STEP_MS));

// How a shot looks going `way` from step `k0` on: more for each face in it,
// less for whoever is in front of one, or of the lens.
const looksFrom = (
	men: readonly Man[],
	{ on, clear }: TakeAsk,
	way: Way,
	k0: number,
	ms: number,
): number => {
	const one = typeof on === "number" ? on : undefined;
	const mine = (m: Man) =>
		typeof on === "number"
			? m.pid === on
			: "side" in on
				? m.team === on.side
				: on.pids.includes(m.pid);
	const him = one === undefined ? undefined : men.find((m) => m.pid === one);
	let score = 0;
	let least = 1;
	for (let i = 0; i < N; i++) {
		const u = i / (N - 1);
		const k = stepOf(k0, i, ms);
		const v = way(u, him ? { x: him.x[k]!, y: him.y[k]! } : MIDDLE);
		const dx = v.look.x - v.at.x;
		const dy = v.look.y - v.at.y;
		const len = Math.hypot(dx, dy) || 1;
		// (Half the picture's width, a share of the way out.)
		const half = v.width / 2 / len;
		const outOf = (m: Man) =>
			((m.x[k]! - v.at.x) * dx + (m.y[k]! - v.at.y) * dy) / len;
		const over = (m: Man) =>
			((m.x[k]! - v.at.x) * dy - (m.y[k]! - v.at.y) * dx) / len;
		for (const m of men) {
			const d = outOf(m);
			const a = over(m);
			if (d < -1 || Math.abs(a) > Math.max(0, d) * half + WIDE) {
				continue;
			}
			// (Up at the lens: whoever he is.)
			if (d < NEAR) {
				score -= 3;
				continue;
			}
			// (Cut off by the side of the picture, nearer than who it is of:
			// a shoulder, half a head - the bigger, the nearer.)
			const cut = Math.abs(a) > d * half * 0.86;
			if ((cut || (him && !mine(m))) && d < len * 0.8) {
				score -= Math.min(2, (0.5 * len) / d) * (him ? CUT_CLOSE : 1);
			}
			if (!mine(m) || cut) {
				continue;
			}
			if (clear) {
				// (How far down the picture so high up him is.)
				const down = (z: number) =>
					clear.sit +
					(((v.at.z - z) / d - (v.at.z - v.look.z) / len) * len * TV) / v.width;
				if (down(CHEST) > clear.to) {
					score -= down(HEAD_TOP) < clear.to ? 0.5 : 0;
					continue;
				}
			}
			// How far his face is turned to it (1: square to it) - and how big
			// he is in the picture, of the men a shot of several is on.
			const to = Math.hypot(m.x[k]! - v.at.x, m.y[k]! - v.at.y) || 1;
			const turned =
				(m.fx[k]! * (v.at.x - m.x[k]!) + m.fy[k]! * (v.at.y - m.y[k]!)) / to;
			least = Math.min(least, turned);
			// (In close: a face three-quarters on as good as one square to it.)
			let face =
				turned > 0.25
					? him
						? Math.min(turned, THREE_QUARTERS)
						: turned
					: turned > 0
						? 0
						: -0.6;
			// (Somebody between him and the lens; or the basket's post.)
			for (const o of men) {
				const od = outOf(o);
				if (
					o !== m &&
					od > 0 &&
					od < d - 1 &&
					Math.abs(over(o) - (a * od) / d) < WIDE
				) {
					face = one === undefined ? Math.min(face, 0) : -1.5;
					break;
				}
			}
			if (behindPost(v.at, m.x[k]!, m.y[k]!)) {
				face = -1.5;
			}
			if (him) {
				const t = k * STEP_MS;
				if (m.shots.some((t0) => t >= t0 + ARM_UP[0] && t < t0 + ARM_UP[1])) {
					const right =
						(m.fx[k]! * (v.at.y - m.y[k]!) - m.fy[k]! * (v.at.x - m.x[k]!)) /
						to;
					face -= ARM_OVER * Math.max(0, right - ARM_FROM);
				}
			}
			score += one === undefined ? (face * 24) / (12 + d) : face * 3;
		}
	}
	return (
		score / N + (one === undefined ? 0 : LEAST * Math.min(LEAST_FULL, least))
	);
};
const MIDDLE: Pt = { x: COURT_W / 2, y: COURT_H / 2 };
const behindPost = (at: Pt3, x: number, y: number): boolean => {
	for (const end of [0, 1] as const) {
		const base = end === 1 ? COURT_W : 0;
		const way = endX(end) > COURT_W / 2 ? 1 : -1;
		const px = base + way * POST.out;
		if ((at.x - px) * way <= 0) {
			continue;
		}
		const u = (px - at.x) / (x - at.x || 1e-6);
		if (Math.abs(at.y + (y - at.y) * u - COURT_H / 2) < POST.across) {
			return true;
		}
	}
	return false;
};

const kept = new WeakMap<Warmup, Map<string, Take | undefined>>();
const takesOf = (warm: Warmup) => {
	let mine = kept.get(warm);
	if (!mine) {
		mine = new Map();
		kept.set(warm, mine);
	}
	return mine;
};
// The take for a shot (`key`: which) - picked once, the same one each time
// it is asked after. Tens of ms on a phone, more than a frame has: so done
// in steps (see takeAhead), a yield to each.
function* picking(
	warm: Warmup,
	key: string,
	ask: TakeAsk,
): Generator<void, Take | undefined> {
	const mine = takesOf(warm);
	const id = idOf(key, ask);
	if (mine.has(id)) {
		return mine.get(id);
	}
	// (Not again what this shot has shown before - worked out here, on a
	// device that came in after it - unless it has been all round the
	// warm-ups.)
	const shown: number[] = [];
	for (let n = 1; n < ask.cuts.length; n++) {
		const t = yield* picking(warm, key, { ...ask, cuts: ask.cuts.slice(0, n) });
		if (t) {
			shown.push(t.from);
		}
	}
	const { on } = ask;
	const ms = ask.cuts.at(-1)!;
	let men = menOf(warm);
	let him: Man | undefined;
	if (typeof on === "number") {
		const plain = men.find((m) => m.pid === on);
		if (!plain) {
			return undefined;
		}
		him = yield* closeMan(warm, plain);
		men = men.map((m) => (m === plain ? him! : m));
	}
	let starts: { k0: number; plus: number }[] = [];
	const most = STEPS - 1 - lastStep(ms);
	for (let k0 = FIRST_MS / STEP_MS; k0 <= most; k0 += FROM_STEPS) {
		const again = shown.some((t) => Math.abs(t - k0 * STEP_MS) < ms) ? 8 : 0;
		starts.push({ k0, plus: (him ? momentOf(him, k0, ms) : 0) - again });
	}
	if (him) {
		starts.sort((a, b) => b.plus - a.plus || a.k0 - b.k0);
		const top: typeof starts = [];
		for (const s of starts) {
			if (top.every((o) => Math.abs(o.k0 - s.k0) >= APART)) {
				top.push(s);
			}
		}
		starts = top.slice(0, BEST);
	}
	const waysAt = (k0: number): readonly Way[] => {
		if (typeof ask.ways !== "function") {
			return ask.ways;
		}
		const mean = (of: Float32Array) => {
			let n = 0;
			for (let i = 0; i < N; i++) {
				n += of[stepOf(k0, i, ms)]! / N;
			}
			return n;
		};
		return him
			? ask.ways(
					{ x: mean(him.x), y: mean(him.y) },
					Math.atan2(mean(him.fy), mean(him.fx)),
				)
			: [];
	};
	let best: Take | undefined;
	let bestScore = -Infinity;
	for (const { k0, plus } of starts) {
		for (const [w, way] of waysAt(k0).entries()) {
			// (The first of the ways, all else even.)
			const score = plus + looksFrom(men, ask, way, k0, ms) - w * 0.02;
			if (score > bestScore) {
				bestScore = score;
				best = { from: k0 * STEP_MS, way };
			}
		}
		yield;
	}
	mine.set(id, best);
	return best;
}
// (The one a device is on with, for the shot coming up.)
const under = new WeakMap<
	Warmup,
	{ id: string; job: Generator<void, Take | undefined> }
>();
const idOf = (key: string, ask: TakeAsk) => `${key}:${ask.cuts.length}`;
const jobFor = (warm: Warmup, key: string, ask: TakeAsk) => {
	const id = idOf(key, ask);
	const on = under.get(warm);
	if (on?.id === id) {
		return on.job;
	}
	const job = picking(warm, key, ask);
	under.set(warm, { id, job });
	return job;
};
// The take, now: whatever of it is still to be worked out, all at once.
export const takeOf = (
	warm: Warmup,
	key: string,
	ask: TakeAsk,
): Take | undefined => {
	const id = idOf(key, ask);
	const mine = takesOf(warm);
	if (!mine.has(id)) {
		const job = jobFor(warm, key, ask);
		while (!job.next().done) {}
	}
	return mine.get(id);
};
// The take for a shot after this one, worked on while this one is up: no
// more than `ms` of it a frame, so that it is there by the cut. Whether it
// is there already.
export const takeAhead = (
	warm: Warmup,
	key: string,
	ask: TakeAsk,
	ms: number,
): boolean => {
	if (takesOf(warm).has(idOf(key, ask))) {
		return true;
	}
	const job = jobFor(warm, key, ask);
	const until = performance.now() + ms;
	while (!job.next().done && performance.now() < until) {}
	return false;
};
