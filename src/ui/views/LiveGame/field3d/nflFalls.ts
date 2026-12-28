import type { Floor } from "../court3d/mover/mover.ts";
import { hash01 } from "../court3d/stepper.ts";
import type { Leg, Part, Play } from "./director.ts";
import type { Pt } from "./geometry.ts";
import type { Move } from "./poses.ts";

// BROUGHT DOWN, AND WHO BRINGS HIM DOWN, as the two of them are told to the
// network that moves them (see nflMover.ts): who has hold of whom and from when,
// when they go, when they are on the turf, on his front or his back, and when each
// of them gets up. What his body does in it is his own: a runner's knees go, he
// twists, puts an arm out, and gets up off his hands and a knee - taught on
// tackles worked out by weight and momentum, and on real men getting up (see
// tools/court3d-mover).

export type Fall = {
	// Off his feet, down, and from when to when he gets up (ms). (None: he is not up
	// again by himself.)
	t0: number;
	t1: number;
	up: readonly [number, number] | undefined;
	front: 1 | -1;
	// Has hold (1), or is held (-1): of or by whom, from when to when.
	hold: 1 | -1;
	who: Part;
	held: readonly [number, number];
	// His own from the first to the last of these legs of his.
	legs: readonly [number, number];
};

const FALLS: Partial<Record<Move, 1 | -1>> = { tackled: 1, tackledBack: -1 };
const LIES = new Set<Move>(["prone", "supine"]);
const RISES = new Set<Move>(["getUp", "getUpBack"]);
const HOLDS = new Set<Move>(["drive", "run"]);
// Up off the turf over so long (ms): real men take their time to it, and begin
// sooner than the play has them up - no sooner than this after they are down.
const UP_MS = [1450, 1850] as const;
const LIES_MS = 650;

const fallOf = (
	part: Part,
	k: number,
	front: 1 | -1,
): Pick<Fall, "t0" | "t1" | "up" | "front" | "legs"> => {
	const { legs } = part;
	const { t0, t1 } = legs[k]!;
	let last = k;
	while (legs[last + 1] && LIES.has(legs[last + 1]!.move)) {
		last++;
	}
	const l = legs[last + 1];
	// (Pulled up by the hand: the play's own.)
	const rises = l && RISES.has(l.move) && !l.arms ? l : undefined;
	return {
		t0,
		t1,
		front,
		up: rises && [
			Math.min(
				rises.t0,
				Math.max(
					t1 + LIES_MS,
					rises.t1 -
						UP_MS[0] -
						(UP_MS[1] - UP_MS[0]) * hash01(part.pid, Math.round(t0)),
				),
			),
			rises.t1,
		],
		legs: [k, rises ? last + 1 : last],
	};
};

const fallsBy = new WeakMap<Play, Map<Part, Fall[]>>();
const allOf = (play: Play): Map<Part, Fall[]> => {
	const out = new Map<Part, Fall[]>();
	const put = (part: Part, fall: Fall) =>
		out.set(part, [...(out.get(part) ?? []), fall]);
	for (const him of play.parts) {
		const k = him.legs.findLastIndex((l) => FALLS[l.move] !== undefined);
		if (k < 0) {
			continue;
		}
		const fall = fallOf(him, k, FALLS[him.legs[k]!.move]!);
		let first: { by: Part; held: readonly [number, number] } | undefined;
		for (const by of play.parts) {
			const n = by.legs.findIndex((l) => l.on === him.pid && l.move === "dive");
			if (n < 0) {
				continue;
			}
			let a = n;
			while (
				a > 0 &&
				by.legs[a - 1]!.on === him.pid &&
				HOLDS.has(by.legs[a - 1]!.move)
			) {
				a--;
			}
			let b = n;
			while (by.legs[b + 1]?.on === him.pid) {
				b++;
			}
			const held = [by.legs[a]!.t0, by.legs[b]!.t1] as const;
			const his = fallOf(by, n, 1);
			put(by, { ...his, legs: [a, his.legs[1]], hold: 1, who: him, held });
			if (!first || held[0] < first.held[0]) {
				first = { by, held };
			}
		}
		if (first) {
			put(him, { ...fall, hold: -1, who: first.by, held: first.held });
		}
	}
	return out;
};
export const fallsOf = (play: Play, part: Part): readonly Fall[] => {
	let all = fallsBy.get(play);
	if (!all) {
		all = allOf(play);
		fallsBy.set(play, all);
	}
	return all.get(part) ?? [];
};
// Whether what he does in this leg is part of one.
export const fallIn = (play: Play, part: Part, l: Leg): Fall | undefined => {
	const falls = fallsOf(play, part);
	if (falls.length === 0) {
		return undefined;
	}
	const k = part.legs.indexOf(l);
	return falls.find((f) => k >= f.legs[0] && k <= f.legs[1]);
};

const share = (a: number, b: number, t: number) =>
	b > a ? Math.min(1, Math.max(0, (t - a) / (b - a))) : t >= a ? 1 : 0;
const ease = (u: number) => u * u * (3 - 2 * u);
// How far down he is (see mover.ts Floor).
export const downAt = (f: Fall, t: number): number =>
	share(f.t0, f.t1, t) * (f.up ? 1 - share(f.up[0], f.up[1], t) : 1);
export const floorAt = (
	play: Play,
	part: Part,
	t: number,
	spot: (part: Part) => Pt,
): Floor | undefined => {
	for (const f of fallsOf(play, part)) {
		const held = t >= f.held[0] && t < f.held[1];
		const down = downAt(f, t);
		if (held || down > 0) {
			return {
				hold: held ? f.hold : 0,
				...(held ? spot(f.who) : { x: 0, y: 0 }),
				down,
				front: f.front,
				rises: f.up !== undefined && t >= f.up[0] && t < f.up[1],
			};
		}
	}
	return undefined;
};

// WHERE HIS HIPS ARE IN IT, off where the play has him (feet). Low at a man's
// waist, or down across his legs, they are this far back from him.
const BACK_FT = 0.55;
const BACK_MS = 350;
// A man gets up over his feet, not over where his hips lay: that far back from his
// head by the time he is so much of the way up, on his front and on his back.
const UP_AT = [0, 0.2, 0.4, 0.6, 0.8, 1] as const;
const UP_FRONT = [0, 0.98, 1.67, 2.52, 3.04, 2.82] as const;
const UP_BACK = [0, 0.32, 1.01, 1.51, 1.95, 2.11] as const;
const OFF_HIM = 1.3;
// So the two of them go on this much of it further as they go down, and what is
// left he walks after, over so long (ms) - up by himself, that is: pulled up by the
// hand, he is where the play has him all the while.
const FURTHER_FT = 1.2;
const FURTHER_MS = 200;
export const WALKS_MS = 1500;
const along = (ys: readonly number[], u: number) => {
	const k = Math.min(UP_AT.length - 2, Math.floor(u * (UP_AT.length - 1)));
	return ys[k]! + (ys[k + 1]! - ys[k]!) * (u * (UP_AT.length - 1) - k);
};
export const fallOff = (
	play: Play,
	part: Part,
	t: number,
	yawOf: (part: Part, t: number) => number,
	// (When he has to be back where the play has him.)
	backBy: (part: Part, f: Fall) => number,
): Pt | undefined => {
	const f = fallsOf(play, part).find(
		(q) => t > q.held[0] - BACK_MS && t < (q.up?.[1] ?? Infinity) + WALKS_MS,
	);
	if (!f) {
		return undefined;
	}
	let x = 0;
	let y = 0;
	const go = (yaw: number, by: number) => {
		x += Math.cos(yaw) * by;
		y += Math.sin(yaw) * by;
	};
	const back = backBy(part, f);
	const from = f.up ? Math.min(f.up[1], back - WALKS_MS / 2) : f.t1;
	const left = 1 - ease(share(from, back, t));
	if (f.hold > 0) {
		go(
			yawOf(part, Math.min(t, f.t1)),
			-BACK_FT * ease(share(f.held[0] - BACK_MS, f.held[0], t)) * left,
		);
	}
	const him = f.hold > 0 ? f.who : part;
	const his = f.hold > 0 ? fallsOf(play, him).find((q) => q.hold < 0) : f;
	if (his?.up) {
		go(
			yawOf(him, his.t1),
			FURTHER_FT * his.front * ease(share(f.t0, f.t1 + FURTHER_MS, t)) * left,
		);
	}
	if (f.up) {
		const u = share(f.up[0], f.up[1], t);
		// (Off a man on his back, who sits up where he was: back out of his way.)
		const more = f.hold > 0 && his && his.front < 0 ? OFF_HIM * ease(u) : 0;
		go(
			yawOf(part, f.up[0]),
			-f.front * (along(f.front > 0 ? UP_FRONT : UP_BACK, u) + more) * left,
		);
	}
	return { x, y };
};
