// THE HANDS GO WITH THE BALL. Drawn, it goes its own way (see ballTrue.ts): in his
// hands it is as far off where his move has it as it takes for him to give with it and
// send it, and the hands on it are as far off as it is, as far as his arms go. A moment
// before he has it and a moment after they go out to it and on after it; handed over,
// the hands of both are on it. Put on the men of a picture once its ball is worked out.
import {
	type BallDrawn,
	ballDrawn,
	type HandsBy,
	handsBy,
	handsOver,
	tookUpAt,
} from "./ballTrue.ts";
import { smooth01 } from "./crewSense.ts";
import type { BallSeg, CourtTimeline } from "./director.ts";
import {
	armsDrawn,
	dribblesWith,
	evalPlayer,
	heldBall,
	holdOf,
	pictured,
	type PlayerState,
	poseOf,
	pushOnto,
	toBody,
	withBody,
} from "./evaluate.ts";
import type { Pt3 } from "./geometry.ts";
import { onBallShare } from "./keepBall.ts";
import type { Body, Limb, Skeleton, V3 } from "./poses.ts";

const less = (p: Pt3, by: Pt3): Pt3 => ({
	x: p.x - by.x,
	y: p.y - by.y,
	z: p.z - by.z,
});
const partOf = (by: V3, w: number): V3 | undefined =>
	w > 0 ? { f: by.f * w, s: by.s * w, u: by.u * w } : undefined;
// His hands closing on it, or letting go: how much on it each is, as he holds it, and
// how far they have it.
const holding = (
	p: PlayerState,
	body: Body,
): { R: number; L: number; g: number } => {
	const g = smooth01(p.grip ?? 0);
	if (g <= 0) {
		return { R: 0, L: 0, g };
	}
	const { sk, ball } = holdOf(p, body, poseOf(p));
	return {
		R: g * onBallShare(sk.armR, ball),
		L: g * onBallShare(sk.armL, ball),
		g,
	};
};
// (On his dribble, the one that has it.)
const rideDribble = (
	tl: CourtTimeline,
	t: number,
	p: PlayerState,
	ball: BallDrawn,
	ride: Pt3,
	body: Body,
): void => {
	const hand = dribblesWith(p);
	const own = { ...ball, ...less(ball, ride) };
	// (Both still on it, as he starts it out of them.)
	const { R, L, g } = holding(p, body);
	const push = pushOnto(tl, t, p, own, body, true);
	if (push) {
		p.push = push;
	}
	const by = toBody({ ...p, x: 0, y: 0, z: 0 }, ride);
	p.withBall = {
		R: partOf(by, hand === "R" ? 1 - g + R : R),
		L: partOf(by, hand === "L" ? 1 - g + L : L),
	};
};
// TAKEN UP OFF HIS DRIBBLE, the hand that had it stays on it, the way it was, while the
// other comes to it: how that hand was on it as he took it up (his own frame, feet from
// the middle of it).
type HadBy = { hand: "R" | "L"; from: V3 };
const hadBy = new WeakMap<BallSeg, HadBy | null>();
const hadIn = (
	tl: CourtTimeline,
	t: number,
	pid: number,
	bodyFor: (pid: number) => Body,
): HadBy | undefined => {
	const up = tookUpAt(tl, t, pid);
	if (!up) {
		return undefined;
	}
	let had = hadBy.get(up);
	if (had === undefined) {
		had = null;
		const at = up.t0 - 0.5;
		const body = bodyFor(pid);
		const st = pictured(withBody(evalPlayer(tl, pid, at), body));
		const ball = ballDrawn(tl, at, bodyFor);
		const hand = dribblesWith(st);
		if (ball.ride && hand) {
			rideDribble(tl, at, st, ball, ball.ride, body);
			const sk = armsDrawn(st, body);
			const { end } = hand === "R" ? sk.armR : sk.armL;
			const b = toBody(st, ball);
			had = { hand, from: { f: end.f - b.f, s: end.s - b.s, u: end.u - b.u } };
		}
		hadBy.set(up, had);
	}
	return had ?? undefined;
};
const both = (a: V3 | undefined, b: V3 | undefined): V3 | undefined =>
	a && b ? { f: a.f + b.f, s: a.s + b.s, u: a.u + b.u } : (a ?? b);
// (Nearer than that, feet, it is in them.)
const OFF_THEM = 0.01;
// HIS OWN HANDS MEET IT. Moving by himself, his hands go where a real man's went with
// it about there - not to the ball itself, which comes up off the floor, or to him out
// of the air, a foot or two from them. They were put on it in the frame it got there.
// So how far that is, each of them, from just before he takes it to just after, or lets
// it go (his own frame, feet): on their way there a moment before it, and back out of
// it a moment after.
type OffOwn = { at: number; pid: number; R?: V3; L?: V3 };
const offsOwn = new WeakMap<CourtTimeline, OffOwn[]>();
const OFFS_KEPT = 8;
const offOwn = (
	tl: CourtTimeline,
	{ pid, at, leaves }: HandsBy,
	bodyFor: (pid: number) => Body,
): OffOwn => {
	let kept = offsOwn.get(tl);
	if (!kept) {
		kept = [];
		offsOwn.set(tl, kept);
	}
	const had = kept.find((x) => x.at === at && x.pid === pid);
	if (had) {
		return had;
	}
	const body = bodyFor(pid);
	const him = (off: number) =>
		pictured(withBody(evalPlayer(tl, pid, at + (leaves ? -off : off)), body));
	const has = him(0.5);
	const ball = ballDrawn(tl, at + (leaves ? -0.5 : 0.5), bodyFor);
	const out: OffOwn = { at, pid };
	if (ball.ride && ball.rider === pid) {
		handsCarry(tl, at + (leaves ? -0.5 : 0.5), [has], ball, bodyFor);
		const on = armsDrawn(has, body);
		const own = armsDrawn(him(-0.5), body);
		const by = ({ end: a }: Limb, { end: b }: Limb): V3 => ({
			f: b.f - a.f,
			s: b.s - a.s,
			u: b.u - a.u,
		});
		out.R = by(own.armR, on.armR);
		out.L = by(own.armL, on.armL);
	}
	kept.push(out);
	if (kept.length > OFFS_KEPT) {
		kept.shift();
	}
	return out;
};
// HOW HE HAS IT AT THE MOMENT IT LEAVES THEM, or comes into them: the same all the way
// there, so worked out once for it, not again each frame.
type Then = {
	at: number;
	pid: number;
	body: Body;
	// (How much on it each hand is.)
	R: number;
	L: number;
	// (Where he has it, and his arms, drawn.)
	own?: V3;
	arms: Skeleton;
};
const thens = new WeakMap<CourtTimeline, Then[]>();
const thenOf = (
	tl: CourtTimeline,
	pid: number,
	at: number,
	body: Body,
): Then => {
	let kept = thens.get(tl);
	if (!kept) {
		kept = [];
		thens.set(tl, kept);
	}
	const had = kept.find((x) => x.at === at && x.pid === pid && x.body === body);
	if (had) {
		return had;
	}
	const st = withBody(evalPlayer(tl, pid, at), body);
	const held =
		st.holding || st.grip !== undefined
			? holdOf(st, body, poseOf(st))
			: undefined;
	const hand = dribblesWith(st);
	const out: Then = {
		at,
		pid,
		body,
		R: held ? onBallShare(held.sk.armR, held.ball) : hand === "R" ? 1 : 0,
		L: held ? onBallShare(held.sk.armL, held.ball) : hand === "L" ? 1 : 0,
		own: held?.ball,
		arms: armsDrawn(st, body),
	};
	kept.push(out);
	if (kept.length > OFFS_KEPT) {
		kept.shift();
	}
	return out;
};
const handsCarry = (
	tl: CourtTimeline,
	t: number,
	players: PlayerState[],
	ball: BallDrawn,
	bodyFor: (pid: number) => Body,
) => {
	const { ride } = ball;
	const p = ride && players.find((q) => q.pid === ball.rider);
	if (ride && p) {
		const body = bodyFor(p.pid);
		if (p.dribble !== undefined) {
			rideDribble(tl, t, p, ball, ride, body);
			return;
		}
		const still = { ...p, x: 0, y: 0, z: 0 };
		const all = toBody(still, ride);
		// (But for how it goes in his fingers: see ballTrue.ts.)
		const by = ball.alone ? toBody(still, less(ride, ball.alone)) : all;
		if (p.holding) {
			p.withBall = ball.alone ? { by: all, hands: by } : { by };
			const at = heldBall(p, body);
			// (Just up off his dribble, and not all the way in his own two hands yet: it is
			// where it is on its way there, and they are on it.)
			const off = toBody(still, less(ball, at));
			if (Math.hypot(off.f, off.s, off.u) > OFF_THEM) {
				p.withBall = {
					by: both(all, off)!,
					...(ball.alone ? { hands: both(by, off)! } : {}),
				};
				return;
			}
			ball.x = at.x;
			ball.y = at.y;
			ball.z = at.z;
			return;
		}
		const { R, L, g } = holding(p, body);
		const had = hadIn(tl, t, p.pid, bodyFor);
		if (had) {
			const { hand, from } = had;
			const sk = armsDrawn(p, body);
			const { end } = hand === "R" ? sk.armR : sk.armL;
			const at = toBody(p, ball);
			const w = 1 - g;
			p.push = {
				[hand]: {
					f: (at.f + from.f - end.f) * w,
					s: (at.s + from.s - end.s) * w,
					u: (at.u + from.u - end.u) * w,
				},
			};
		}
		p.withBall = { R: partOf(by, R), L: partOf(by, L) };
		return;
	}
	for (const way of handsBy(tl, t, bodyFor)) {
		const { pid, by, at } = way;
		const q = players.find((x) => x.pid === pid);
		if (!q) {
			continue;
		}
		if (q.moved) {
			const { R, L } = offOwn(tl, way, bodyFor);
			q.withBall = {
				R: both(q.withBall?.R, R && partOf(R, way.near)),
				L: both(q.withBall?.L, L && partOf(L, way.near)),
			};
			continue;
		}
		// (As much as each hand was on it as it left them, or will be as it comes.)
		const { R, L } = thenOf(tl, pid, at, bodyFor(pid));
		// (One hand done with it, the other already on its way to it.)
		const go = toBody({ ...q, x: 0, y: 0, z: 0 }, by);
		q.withBall = {
			R: both(q.withBall?.R, partOf(go, R)),
			L: both(q.withBall?.L, partOf(go, L)),
		};
	}
};
// Handed over, the hands of both on it, each as he has it in them (see ballTrue.ts
// handsOver).
const handsBoth = (
	tl: CourtTimeline,
	t: number,
	players: PlayerState[],
	ball: BallDrawn,
	bodyFor: (pid: number) => Body,
) => {
	for (const { pid, at, w } of handsOver(tl, t, bodyFor)) {
		const p = players.find((q) => q.pid === pid);
		if (!p || w <= 0) {
			continue;
		}
		const body = bodyFor(pid);
		const { R, L, own, arms: had } = thenOf(tl, pid, at, body);
		if (!own) {
			continue;
		}
		const now = armsDrawn(p, body);
		const b = toBody(p, ball);
		const by = (had: Limb, now: Limb, share: number): V3 | undefined =>
			partOf(
				{
					f: had.end.f + b.f - own.f - now.end.f,
					s: had.end.s + b.s - own.s - now.end.s,
					u: had.end.u + b.u - own.u - now.end.u,
				},
				w * share,
			);
		p.withBall = {
			R: both(p.withBall?.R, by(had.armR, now.armR, R)),
			L: both(p.withBall?.L, by(had.armL, now.armL, L)),
		};
	}
};
// (The first bounce out of his hands, his hand on it; off it, on its way back to it.
// Run through quick, no more than that.)
export const handOnIt = (
	tl: CourtTimeline,
	t: number,
	players: PlayerState[],
	ball: BallDrawn,
	bodyFor: (pid: number) => Body,
): void => {
	const his = players.find((p) => p.pid === ball.holder);
	if (his && !(his.withBall && ball.ride)) {
		his.push = pushOnto(tl, t, his, ball, bodyFor(his.pid)) ?? his.push;
	}
};
export const handsRide = (
	tl: CourtTimeline,
	t: number,
	players: PlayerState[],
	ball: BallDrawn,
	bodyFor: (pid: number) => Body,
): void => {
	handsCarry(tl, t, players, ball, bodyFor);
	handsBoth(tl, t, players, ball, bodyFor);
	handOnIt(tl, t, players, ball, bodyFor);
};
