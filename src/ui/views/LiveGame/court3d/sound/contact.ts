import type { Act, CourtTimeline, Track } from "../director.ts";
import { floorSpotOf } from "../evaluate.ts";
import { fellKeys, fellMs, goneAt } from "../moves/falls.ts";
import { TYPICAL } from "../moves/fit.ts";
import { type AnimName, type Pose, poseAt, skeleton } from "../poses.ts";
import type { Cue } from "./cues.ts";

// BODIES: big men into each other, and onto the floor. Into a screen,
// leaning on each other for a board or a spot in the post, hit going up, run
// over on the way to a slam - a dull thump of chests and shoulders; and one
// put on the floor, all of him, as he gets down there. Where and when the
// picture has them doing it, as hard as they were going.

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
// One thump for all of them going into each other at once (ms).
const TOGETHER = 140;

// ONTO THE FLOOR: his hips down as low as they go sat on it or flat out along
// it (feet), and as hard as they came down (feet a second).
const DOWN_HIPS = 1.15;
const DOWN_MOST = 11;
const DOWN = new Set<AnimName>(["takeCharge", "chargeDown"]);
const LOOK_MS = 30;
const downs = new Map<string, { at: number; hard: number } | undefined>();
const downOf = (a: Act): { at: number; hard: number } | undefined => {
	const { fell } = a;
	if (!fell && !DOWN.has(a.anim)) {
		return undefined;
	}
	const ms = fell ? fellMs(fell) : a.t1 - a.t0;
	// (The same for every man it happens to: worked out once.)
	const key = `${fell?.take ?? a.anim} ${fell?.rest ?? 0} ${Math.round(ms)}`;
	if (!downs.has(key)) {
		const keys = fell ? fellKeys(fell) : undefined;
		const hips = (t: number) => {
			const u = Math.min(1, t / ms);
			const pose: Pose = keys
				? keys[Math.round(u * (keys.length - 1))]![1]
				: poseAt(a.anim, u);
			return (
				skeleton(TYPICAL, pose).pelvis.u +
				(fell ? goneAt(fell, t, false).up : 0)
			);
		};
		let found: { at: number; hard: number } | undefined;
		let was = hips(0);
		let fast = 0;
		for (let t = LOOK_MS; t <= ms + LOOK_MS / 2; t += LOOK_MS) {
			const now = hips(t);
			fast = Math.max(fast * 0.8, ((was - now) * 1000) / LOOK_MS);
			was = now;
			if (now <= DOWN_HIPS) {
				found = {
					at: Math.min(t, ms),
					hard: Math.min(1, Math.max(0.35, fast / DOWN_MOST)),
				};
				break;
			}
		}
		downs.set(key, found);
	}
	return downs.get(key);
};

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

export const contactCues = (tl: CourtTimeline): Cue[] => {
	if (tl.warmup) {
		return [];
	}
	const into: Cue[] = [];
	const out: Cue[] = [];
	const add = (
		list: Cue[],
		kind: "body" | "fall",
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
				fine: kind === "body",
			});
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
			const down = downOf(a);
			if (down) {
				add(out, "fall", tr, a.t0 + down.at, down.hard, 0);
			}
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
	for (const c of into) {
		const last = out.at(-1);
		if (last?.kind === "body" && c.t - last.t < TOGETHER) {
			if (c.hard > last.hard) {
				out[out.length - 1] = c;
			}
		} else {
			out.push(c);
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
