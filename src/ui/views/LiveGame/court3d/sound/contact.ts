import type { Act, CourtTimeline, Track } from "../director.ts";
import { floorSpotOf } from "../evaluate.ts";
import { fellKeys, fellMs, liftAt } from "../moves/falls.ts";
import { TYPICAL } from "../moves/fit.ts";
import {
	ANIMS,
	type AnimName,
	type Pose,
	poseAt,
	poseNow,
	skeleton,
	type V3,
} from "../poses.ts";
import type { Cue } from "./cues.ts";

// BODIES: big men into each other, and onto the floor. Into a screen,
// leaning on each other for a board or a spot in the post, hit going up, run
// over on the way to a slam - a dull thump of chests and shoulders; and one
// put on the floor, all of him, as he gets down there, or his hands as he
// catches himself. And palms: slapped with a mate's, or clapped together.
// Where and when the picture has them doing it, as hard as they were going.

// How fast he was going into something (feet a second), just before.
const JUST_BEFORE = 120;
const paceInto = (tr: Track, t: number): number => {
	const a = floorSpotOf(tr, t - JUST_BEFORE);
	const b = floorSpotOf(tr, t);
	return a && b ? (Math.hypot(b.x - a.x, b.y - a.y) * 1000) / JUST_BEFORE : 0;
};
// As hard as it gets, going into a man this fast.
const PACE_MOST = 16;

// Which of what he does is a man into another: when into it (ms), and how
// hard at the least - harder by as fast as he came.
// `near`: only with a man of theirs this near him then (feet) - he can go
// round a screen and never touch it.
const INTO: Partial<
	Record<AnimName, { at: number; least: number; near?: number }>
> = {
	// (Into a screen: see the director's hits on them.)
	bump: { at: 60, least: 0.35 },
	getOver: { at: 280, least: 0.3, near: 2 },
	boxOut: { at: 90, least: 0.2 },
	fight: { at: 90, least: 0.2 },
	hack: { at: 200, least: 0.35 },
	takeCharge: { at: 60, least: 0.7 },
	chargeDown: { at: 60, least: 0.7 },
};
// (Off his feet, one of theirs this near him: put there by him, feet.)
const KNOCKED = 3;
// One thump for all of them going into each other at once (ms).
const TOGETHER = 140;

// ONTO THE FLOOR: his hips down as low as they go sat on it or flat out along
// it (feet), and as hard as they came down (feet a second) - and his hands,
// flat on the wood: whichever of them the fall he takes puts there.
const DOWN_HIPS = 1.15;
const DOWN_MOST = 11;
const DOWN_HAND = 0.3;
const HAND_MOST = 22;
const DOWN = new Set<AnimName>(["takeCharge", "chargeDown"]);
const LOOK_MS = 30;
type Down = { at: number; hard: number; on: "hips" | "hand" };
const downs = new Map<string, readonly Down[]>();
const NOTHING: readonly Down[] = [];
export const downsOf = (
	a: Pick<Act, "t0" | "t1" | "anim" | "fell">,
): readonly Down[] => {
	const { fell } = a;
	if (!fell && !DOWN.has(a.anim)) {
		return NOTHING;
	}
	const ms = fell ? fellMs(fell) : a.t1 - a.t0;
	// (The same for every man it happens to: worked out once.)
	const key = `${fell?.take ?? a.anim} ${fell?.rest ?? 0} ${Math.round(ms)}`;
	const known = downs.get(key);
	if (known) {
		return known;
	}
	const keys = fell ? fellKeys(fell) : undefined;
	const lowest = (t: number) => {
		const u = Math.min(1, t / ms);
		const pose: Pose = keys
			? keys[Math.round(u * (keys.length - 1))]![1]
			: poseAt(a.anim, u);
		const sk = skeleton(TYPICAL, pose);
		const up = fell ? liftAt(fell, Math.min(t, ms), pose) : 0;
		const hand = (l: typeof sk.armR) => Math.min(l.end.u, (l.tip ?? l.end).u);
		return [sk.pelvis.u + up, Math.min(hand(sk.armR), hand(sk.armL)) + up];
	};
	const out: Down[] = [];
	let was = lowest(0);
	const fast = [0, 0];
	for (let t = LOOK_MS; t <= ms + LOOK_MS / 2; t += LOOK_MS) {
		const now = lowest(t);
		for (const [k, on] of (["hips", "hand"] as const).entries()) {
			fast[k] = Math.max(
				fast[k]! * 0.8,
				((was[k]! - now[k]!) * 1000) / LOOK_MS,
			);
			if (
				now[k]! <= (k === 0 ? DOWN_HIPS : DOWN_HAND) &&
				!out.some((d) => d.on === on)
			) {
				out.push({
					at: Math.min(t, ms),
					hard: Math.min(
						1,
						Math.max(0.35, fast[k]! / (k === 0 ? DOWN_MOST : HAND_MOST)),
					),
					on,
				});
			}
		}
		was = now;
	}
	downs.set(key, out);
	return out;
};

// PALMS TOGETHER: a mate's hand slapped, up high or down low, gripped, or
// his chest gone into - how far through it they meet (a share of it), how
// hard, how high up. (Both of them do it: heard once.)
const MEETS: Partial<
	Record<AnimName, { at: number; hard: number; z: number; body?: true }>
> = {
	highFive: { at: 0.45, hard: 0.8, z: 7.5 },
	reachFive: { at: 0.45, hard: 0.7, z: 7.5 },
	lowFive: { at: 0.5, hard: 0.5, z: 3.5 },
	dap: { at: 0.5, hard: 0.4, z: 4 },
	dapPat: { at: 0.5, hard: 0.4, z: 4 },
	dapHug: { at: 0.3, hard: 0.4, z: 4 },
	helpUp: { at: 0.23, hard: 0.35, z: 3 },
	chestBump: { at: 0.5, hard: 0.45, z: 5, body: true },
};
const SAME_MS = 90;
const SAME_FEET = 8;

// HIS OWN TWO: every way he has of clapping, each time his palms come
// together in it - read off the move itself (feet apart: as near as this, and
// come at least so far in since they were last apart).
const CLAPS = /clap/i;
const SHUT = 0.7;
const CAME = 0.35;
const CLAP_STEPS = 50;
const clapsIn = new Map<AnimName, readonly number[]>();
const between = (a: V3, b: V3) => Math.hypot(a.f - b.f, a.s - b.s, a.u - b.u);
export const clapsOf = (anim: AnimName): readonly number[] => {
	let out = clapsIn.get(anim);
	if (!out) {
		const at: number[] = [];
		if (CLAPS.test(anim)) {
			const apart = Array.from({ length: CLAP_STEPS + 1 }, (_, k) => {
				const sk = skeleton(TYPICAL, poseNow(anim, k / CLAP_STEPS));
				return between(sk.armR.tip ?? sk.armR.end, sk.armL.tip ?? sk.armL.end);
			});
			// (One that goes round and round comes to its start out of its end.)
			const round = ANIMS[anim].kind !== "act";
			let far = round ? Math.max(...apart) : apart[0]!;
			for (let k = 0; k < CLAP_STEPS; k++) {
				const d = apart[k]!;
				far = Math.max(far, d);
				if (d < SHUT && far - d > CAME && apart[k + 1]! >= d) {
					at.push(k / CLAP_STEPS);
					far = d;
				}
			}
			if (round && at.length > 1 && 1 + at[0]! - at.at(-1)! < 0.1) {
				at.pop();
			}
		}
		out = at;
		clapsIn.set(anim, out);
	}
	return out;
};
// How long once through a move takes (ms), of one doing it for `ms`.
export const roundMs = (anim: AnimName, ms: number): number => {
	const a = ANIMS[anim];
	return a.kind === "loop" ? (a.n / a.fps) * 1000 : ms;
};
// (Not as hard as he can.)
const CLAP_HARD = 0.45;
const CLAP_Z = 4.5;
const SLAP_Z = 4;

const touching = (
	tl: CourtTimeline,
	tr: Track,
	t: number,
	near: number,
): boolean => {
	const p = floorSpotOf(tr, t);
	const at = p && { x: p.x, y: p.y };
	for (const o of tl.tracks.values()) {
		const q = o.team !== tr.team && at ? floorSpotOf(o, t) : undefined;
		if (q && Math.hypot(q.x - at!.x, q.y - at!.y) <= near) {
			return true;
		}
	}
	return false;
};

// INTO THE FRONT ROW: down in their laps off the floor, all of him - or on his
// feet between them, his hands out onto them and most of it gone by then
// (see hustle.ts intoSeats).
const ON_HIS_FEET = 0.45;
export const intoSeatsHard = (
	tl: CourtTimeline,
	c: { pid: number; there: number },
): number => {
	const a = tl.tracks
		.get(c.pid)
		?.acts.find((x) => x.fell && x.t0 <= c.there && c.there < x.t1);
	return a?.fell?.take === "row" ? ON_HIS_FEET : 1;
};

export const contactCues = (tl: CourtTimeline): Cue[] => {
	if (tl.warmup) {
		return [];
	}
	const into: Cue[] = [];
	const hands: Cue[] = [];
	const out: Cue[] = [];
	const add = (
		list: Cue[],
		kind: "body" | "fall" | "slap" | "chair",
		tr: Track,
		t: number,
		hard: number,
		z: number,
	) => {
		const at = t >= 0 && t < tl.end ? floorSpotOf(tr, t) : undefined;
		if (at) {
			list.push({
				t,
				kind,
				hard: Math.min(1, hard),
				x: at.x,
				y: at.y,
				z,
				fine: kind === "body" || kind === "slap",
			});
		}
	};
	const clapped = (tr: Track, anim: AnimName, t0: number, t1: number) => {
		const each = clapsOf(anim);
		const round = roundMs(anim, t1 - t0);
		for (let from = t0; each.length > 0 && from < t1; from += round) {
			for (const u of each) {
				if (from + u * round < t1) {
					add(hands, "slap", tr, from + u * round, CLAP_HARD, CLAP_Z);
				}
			}
		}
	};
	for (const tr of tl.tracks.values()) {
		for (const a of tr.acts) {
			const i = INTO[a.anim];
			if (
				i &&
				a.t1 - a.t0 > i.at &&
				(i.near === undefined || touching(tl, tr, a.t0 + i.at, i.near))
			) {
				const t = a.t0 + i.at;
				add(
					into,
					"body",
					tr,
					t,
					i.least + (1 - i.least) * (paceInto(tr, a.t0) / PACE_MOST),
					4,
				);
			}
			// (Knocked off his feet by a man there with him.)
			if (a.fell && touching(tl, tr, a.t0, KNOCKED)) {
				const hard = 0.5 + (0.5 * paceInto(tr, a.t0)) / PACE_MOST;
				add(into, "body", tr, a.t0, hard, 4);
			}
			for (const down of downsOf(a)) {
				const t = a.t0 + down.at;
				if (down.on === "hips") {
					add(out, "fall", tr, t, down.hard, 0);
				} else {
					add(hands, "slap", tr, t, down.hard, 0);
				}
			}
			const meet = MEETS[a.anim];
			if (meet) {
				const t = a.t0 + (a.t1 - a.t0) * meet.at;
				if (meet.body) {
					add(into, "body", tr, t, meet.hard, meet.z);
				} else {
					add(hands, "slap", tr, t, meet.hard, meet.z);
				}
			}
			clapped(tr, a.anim, a.t0, a.t1);
		}
		for (const g of tr.arms) {
			if (g.kind === "slap") {
				add(hands, "slap", tr, (g.t0 + g.t1) / 2, 0.45, SLAP_Z);
			} else if (g.kind === "as" && g.anim) {
				clapped(tr, g.anim, g.t0, g.t1);
			}
		}
	}
	// (Into the front row, chairs and all.)
	for (const c of tl.chases ?? []) {
		const tr = c.seats ? tl.tracks.get(c.pid) : undefined;
		if (tr) {
			const hard = intoSeatsHard(tl, c);
			add(into, "body", tr, c.there, 0.9 * hard, 2);
			add(out, "chair", tr, c.there + 40, hard, 1);
		}
	}
	// (Two men's hands on each other: the one slap.)
	hands.sort((a, b) => a.t - b.t);
	for (const [k, c] of hands.entries()) {
		let twice = false;
		for (let j = k - 1; j >= 0 && c.t - hands[j]!.t < SAME_MS; j--) {
			const o = hands[j]!;
			twice ||= Math.hypot(o.x! - c.x!, o.y! - c.y!) < SAME_FEET;
		}
		if (!twice) {
			out.push(c);
		}
	}
	// (Run over on the way to a slam.)
	for (const f of tl.fx) {
		const tr = f.on === undefined ? undefined : tl.tracks.get(f.on);
		if (f.kind === "dunk" && tr) {
			add(into, "body", tr, f.t - 90, 0.9, 7);
		}
	}
	// (The hardest of them together.)
	into.sort((a, b) => a.t - b.t);
	let last: Cue | undefined;
	for (const c of into) {
		if (last && c.t - last.t < TOGETHER) {
			if (c.hard > last.hard) {
				Object.assign(last, c);
			}
		} else {
			out.push(c);
			last = c;
		}
	}
	return out;
};

// THE IRON LET GO OF: a man who hung on it drops off, and it springs back up.
// (One off it as he slams it has that in the slam's own sound.)
const HUNG_MS = 250;
const HOLDING = 0.3;
export const letGoCues = (tl: CourtTimeline): Cue[] => {
	const out: Cue[] = [];
	for (const tr of tl.tracks.values()) {
		for (const a of tr.acts) {
			const grip = a.rim?.grip;
			if (!grip) {
				continue;
			}
			const on = grip.find(([, w]) => w > HOLDING);
			const off = grip.findLast(([, w]) => w > HOLDING);
			if (!on || !off) {
				continue;
			}
			const held = (off[0] - on[0]) * (a.t1 - a.t0);
			const t = a.t0 + (a.t1 - a.t0) * off[0];
			if (held >= HUNG_MS && t < tl.end) {
				const { x, y, z } = a.rim!.at;
				out.push({
					t,
					kind: "spring",
					hard: Math.min(1, 0.45 + held / 2500),
					x,
					y,
					z,
				});
			}
		}
	}
	return out;
};
