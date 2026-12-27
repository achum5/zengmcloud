// A REAL MAN'S WHOLE MOVE AS AN ACT OF OURS. An act is keys - how a man has his
// joints at so many moments of it (see poses.ts) - written by hand, for want of
// better: a jump shot's stood him up stiff, his feet together, both arms straight
// up. These are off film: one man's one move, frame by frame, his trunk, his hips,
// his legs, his arms and his neck all his own and all at once.
//
// Only what his body does. Where he goes, when, his steps and the ball stay the
// game's, as with any act, so nothing round him needs to know: it is staged, eased
// into and out of, and drawn as the hand-made one was, for as little.
//
// Written by tools/court3d-film/filmed.py out of the film library, a list of moves to
// a file (see its README): nothing of the library is needed to play them.

import type { Pose } from "./poses.ts";

// So many frames, 15 a second, the numbers in HAS of each and how far round to his
// left of the way to the hoop he faces, ONE of each a step - and what happens at
// which frame (`go`: he lets the ball go; `off` and `land`: the floor).
export type FilmedMove = {
	n: number;
	at: Readonly<Record<string, number>>;
	q: string;
};
export const FILMED_HZ = 15;
const HAS = [
	"legs",
	"lean",
	"twist",
	"tilt",
	"hipN",
	"kneeN",
	"hipF",
	"kneeF",
	"wideN",
	"wideF",
	"spinN",
	"spinF",
	"toeN",
	"toeF",
	"shN",
	"elN",
	"abN",
	"shF",
	"elF",
	"abF",
	"elbowN",
	"elbowF",
	"hipTilt",
	"sideBend",
	"neckOn",
	"neckBy",
] as const satisfies readonly (keyof Pose)[];
export type FilmedPose = Pick<Pose, (typeof HAS)[number]>;
const ONE = HAS.map((k) =>
	/^(sh|el|ab)[FN]$/.test(k) ? 1.5 : /^(wide|toe)/.test(k) ? 0.02 : 1,
);
const WIDE = HAS.length + 1;

const read = new WeakMap<FilmedMove, Int8Array>();
const framesOf = (m: FilmedMove): Int8Array => {
	let q = read.get(m);
	if (!q) {
		const s = atob(m.q);
		q = new Int8Array(s.length);
		for (let i = 0; i < s.length; i++) {
			q[i] = s.charCodeAt(i);
		}
		read.set(m, q);
	}
	return q;
};
// One of its numbers at a frame, or between two.
const numberAt = (m: FilmedMove, j: number, k: number): number => {
	const q = framesOf(m);
	const x = Math.max(0, Math.min(m.n - 1, j));
	const i = Math.min(m.n - 2, Math.floor(x));
	const a = q[i * WIDE + k]!;
	return a + (q[(i + 1) * WIDE + k]! - a) * (x - i);
};
// Him at a frame of it.
export const filmedAt = (m: FilmedMove, j: number): FilmedPose => {
	const out = {} as FilmedPose;
	for (const [k, name] of HAS.entries()) {
		out[name] = numberAt(m, j, k) * ONE[k]!;
	}
	return out;
};
// (And how far round to his left he faces, degrees.)
export const filmedTurn = (m: FilmedMove, j: number): number =>
	numberAt(m, j, HAS.length);

// WHEN IT IS WHERE: so far through the act (0 to 1), at that frame - straight on from
// each to the next.
export type FilmedWhen = readonly (readonly [u: number, frame: number])[];
export const frameAt = (when: FilmedWhen, u: number): number => {
	let i = 1;
	while (i < when.length - 1 && u > when[i]![0]) {
		i++;
	}
	const [u0, j0] = when[i - 1]!;
	const [u1, j1] = when[i]!;
	return j0 + ((j1 - j0) * (Math.max(u0, Math.min(u1, u)) - u0)) / (u1 - u0);
};
// Its keys: one at each of those, at every frame between, and at whatever other
// moments there is something to say of him (none all but on top of another).
//
// (An arm is swung, bent and turned out by so much each, and half way from one frame
// to the next in all of those is not half way there: up past his shoulder, his elbow
// went out round it and back in. So `between` says how he has his arms part of the
// way from one to another, and there is a key half way wherever that is not it.)
const NEAR = 0.02;
export type FilmedArms = Pick<
	Pose,
	"shN" | "elN" | "abN" | "elbowN" | "shF" | "elF" | "abF" | "elbowF"
>;
export type ArmsBetween = (
	a: FilmedPose,
	b: FilmedPose,
	w: number,
) => FilmedArms;
const OFF = 3;
export const filmedKeys = (
	m: FilmedMove,
	when: FilmedWhen,
	between: ArmsBetween,
	also: readonly number[] = [],
): [number, FilmedPose][] => {
	const poseIn = (u: number): FilmedPose => {
		const j = frameAt(when, u);
		const i = Math.max(0, Math.min(m.n - 2, Math.floor(j)));
		const at = filmedAt(m, j);
		return j <= i || j >= i + 1
			? at
			: { ...at, ...between(filmedAt(m, i), filmedAt(m, i + 1), j - i) };
	};
	const at = when.map(([u]) => u);
	const last = at.at(-1)!;
	const add = (u: number) => {
		if (u > 0 && u < last && at.every((x) => Math.abs(x - u) > NEAR)) {
			at.push(u);
		}
	};
	for (const u of also) {
		add(u);
	}
	for (let i = 1; i < when.length; i++) {
		const [u0, j0] = when[i - 1]!;
		const [u1, j1] = when[i]!;
		for (let j = Math.ceil(j0); j < j1; j++) {
			add(u0 + ((u1 - u0) * (j - j0)) / (j1 - j0));
		}
	}
	const out = at
		.sort((a, b) => a - b)
		.map((u): [number, FilmedPose] => [u, poseIn(u)]);
	for (let i = out.length - 1; i > 0; i--) {
		const [u0, a] = out[i - 1]!;
		const [u1, b] = out[i]!;
		const u = (u0 + u1) / 2;
		const mid = poseIn(u);
		const off = (k: keyof FilmedArms) => Math.abs(mid[k] - (a[k] + b[k]) / 2);
		if (
			Math.max(off("shN"), off("abN"), off("shF"), off("abF")) > OFF ||
			Math.max(off("elN"), off("elF"), off("elbowN"), off("elbowF")) > 2 * OFF
		) {
			out.splice(i, 0, [u, mid]);
		}
	}
	return out;
};
