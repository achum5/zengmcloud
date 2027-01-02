// SAT AT A TABLE. A chair is as high as it is, whoever is on it: his move
// has his feet on the floor and the rest of him on his own legs from there,
// which sits a short woman down through the seat, her chin at the
// tablecloth. So whoever is sat on one of a scene's chairs (see Authored
// seats) is lifted to it, his hips over the pad; and up on his feet he is on
// the floor again, that much less of a lift as he rises. And a table is
// solid: a hand that would be in it, or under it, is laid on it, and his
// forearm with it. Worked out from his own body as he is that moment, in
// every scene that says where its chairs are (see acting.ts); nobody else is
// touched.
import { bodyPoint, type PlayerState, poseOf } from "./evaluate.ts";
import {
	type Body,
	type HandOn,
	HIP_OVER,
	type HoldOn,
	type Limb,
	skeleton,
	type V3,
} from "./poses.ts";

// A chair he could be on: how high its seat is, and the table it is drawn up
// to (how high its top is; round, its middle and how far out it goes, or
// straight, from where to where: feet).
export type Sat = {
	up: number;
	table?: { z: number } & (
		| { x: number; y: number; r: number }
		| { x0: number; x1: number; y0: number; y1: number }
	);
};
// A wrist this far over the table's top, lying on it, and his fingertips; and
// his forearm's middle (feet).
const WRIST_OVER = 0.13;
const TIP_OVER = 0.07;
// (With something held up in them, his phone, that much more: the backs of
// his hands on it.)
const HELD_OVER = 0.12;
const ELBOW_OVER = 0.16;
// In over its edge so far, all of it; and so far down into it.
const EDGE = 0.3;
const INTO = 0.12;
// (A hand that has come up from under it so far lies flat on it.)
const FLAT = 0.2;

const clamp = (x: number, lo: number, hi: number) =>
	Math.min(hi, Math.max(lo, x));
const smooth = (x: number) => {
	const k = clamp(x, 0, 1);
	return k * k * (3 - 2 * k);
};
const unit = (v: V3): V3 => {
	const l = Math.hypot(v.f, v.s, v.u) || 1;
	return { f: v.f / l, s: v.s / l, u: v.u / l };
};

// Up on the seat, if his hips are lower than it.
export const upOnSeat = (st: PlayerState, body: Body, sat: Sat): number =>
	Math.max(
		0,
		sat.up + HIP_OVER * body.hipH - skeleton(body, poseOf(st)).legR.root.u,
	);

// His hand on the table, if it would be in it - or is put down on it (`lies`,
// how much: clasped with his other, sat up to it): however tall he is, that is
// where it is. `side` the way out from him.
const onTable = (
	st: PlayerState,
	body: Body,
	arm: Limb,
	side: 1 | -1,
	table: NonNullable<Sat["table"]>,
	holds: boolean,
	lies: number,
): HandOn | undefined => {
	const wristUp = table.z + WRIST_OVER + (holds ? HELD_OVER : 0);
	const tipUp = table.z + TIP_OVER + (holds ? HELD_OVER : 0);
	const tip0 = arm.tip ?? arm.end;
	const tip = bodyPoint(st, tip0);
	const wrist = bodyPoint(st, arm.end);
	const over = (p: { x: number; y: number }) =>
		"r" in table
			? table.r - Math.hypot(p.x - table.x, p.y - table.y)
			: Math.min(
					p.x - table.x0,
					table.x1 - p.x,
					p.y - table.y0,
					table.y1 - p.y,
				);
	const inBy = smooth((Math.max(over(tip), over(wrist)) + 0.05) / EDGE);
	const short = Math.max(wristUp - wrist.z, tipUp - tip.z);
	const laid = Math.max(0, wrist.z - wristUp) * lies;
	if (inBy <= 0 || (short <= 0 && laid <= 0)) {
		return undefined;
	}
	const at: V3 = {
		...arm.end,
		u: Math.max(arm.end.u - laid, wristUp - st.z),
	};
	const hand = body.handR * 2.2;
	const way = unit({
		f: tip0.f - arm.end.f,
		s: tip0.s - arm.end.s,
		u: tip0.u - arm.end.u,
	});
	const fingers = unit({
		...way,
		u: Math.max(way.u, (tipUp - st.z - at.u) / hand),
	});
	// Which way his elbow goes: as low as it hangs, but not into the table if
	// it is out over it - out to his side, then, till it clears it.
	const { root } = arm;
	const to = { f: at.f - root.f, s: at.s - root.s, u: at.u - root.u };
	const d = clamp(
		Math.hypot(to.f, to.s, to.u),
		Math.abs(body.upper - body.fore) + 0.05,
		(body.upper + body.fore) * 0.985,
	);
	const k = unit(to);
	const x = (d * d + body.upper ** 2 - body.fore ** 2) / (2 * d);
	const h = Math.sqrt(Math.max(0, body.upper ** 2 - x * x));
	const down = unit({ f: k.u * k.f, s: k.u * k.s, u: k.u * k.u - 1 });
	const out = unit({
		f: k.u * down.s - k.s * down.u,
		s: k.f * down.u - k.u * down.f,
		u: k.s * down.f - k.f * down.s,
	});
	const outward = Math.sign(out.s) === side ? 1 : -1;
	const elbow = bodyPoint(st, {
		f: root.f + k.f * x + down.f * h * 0.5,
		s: root.s + k.s * x + down.s * h * 0.5,
		u: 0,
	});
	const need =
		over(elbow) > -0.1 ? table.z + ELBOW_OVER - st.z : Number.NEGATIVE_INFINITY;
	const c =
		h > 0.01 && down.u < 0
			? clamp((need - root.u - k.u * x) / (h * down.u), -0.2, 1)
			: 1;
	const s = Math.sqrt(1 - c * c) * outward;
	return {
		at,
		fingers,
		palm: { f: 0, s: 0, u: holds ? 1 : -1 },
		elbow: {
			f: down.f * c + out.f * s,
			s: down.s * c + out.s * s,
			u: down.u * c + out.u * s,
		},
		w: inBy * smooth(Math.max(short, laid) / INTO),
		...(short > FLAT && !holds ? { grip: "drape" as const } : {}),
	};
};

const mixV = (a: V3, b: V3, w: number): V3 => ({
	f: a.f + (b.f - a.f) * w,
	s: a.s + (b.s - a.s) * w,
	u: a.u + (b.u - a.u) * w,
});
// The same, of an arm that is part the way to something else: from where it
// is now, all of it.
const laidFrom = (on: HandOn, arm: Limb, held: HandOn): HandOn => {
	const tip = arm.tip ?? arm.end;
	const half = mixV(arm.root, arm.end, 0.5);
	const from = (a: V3, b: V3) =>
		unit({ f: a.f - b.f, s: a.s - b.s, u: a.u - b.u });
	return {
		at: mixV(arm.end, on.at, on.w),
		fingers: unit(mixV(from(tip, arm.end), on.fingers, on.w)),
		palm: unit(mixV(on.palm, held.palm, held.w)),
		elbow: unit(mixV(from(arm.mid, half), on.elbow, on.w)),
		w: 1,
		...(on.grip ? { grip: on.grip } : {}),
	};
};

const NONE: HoldOn = { lean: 0, knee: 0, nod: 0 };

// Everybody on a chair of the scene's up on it.
export const seatOn = (
	all: PlayerState[],
	bodyFor: (pid: number) => Body,
	seats: (x: number, y: number) => Sat | undefined,
): PlayerState[] =>
	all.map((st) => {
		const sat = st.shown ? seats(st.x, st.y) : undefined;
		const up = sat && upOnSeat(st, bodyFor(st.pid), sat);
		return up ? { ...st, z: st.z + up } : st;
	});

// And their hands off the tables' insides: after whatever else they have
// hold of (see embrace.ts), which is left as it is.
export const handsOn = (
	all: PlayerState[],
	bodyFor: (pid: number) => Body,
	seats: (x: number, y: number) => Sat | undefined,
): PlayerState[] =>
	all.map((st) => {
		const table = st.shown ? seats(st.x, st.y)?.table : undefined;
		if (!table) {
			return st;
		}
		const body = bodyFor(st.pid);
		const q = poseOf(st);
		const holds = q.inHands > 0.5;
		const lies = holds ? 0 : q.clasp * q.seat;
		const sk = skeleton(body, q);
		const of = (arm: Limb, side: 1 | -1, held: HandOn | undefined) => {
			const on = onTable(st, body, arm, side, table, holds, lies);
			// (On his way out of whatever he has hold of, or to it: from where
			// that has it.)
			return on && held ? laidFrom(on, arm, held) : (on ?? held);
		};
		const R = of(sk.armR, -1, st.hold?.R);
		const L = of(sk.armL, 1, st.hold?.L);
		return R === st.hold?.R && L === st.hold?.L
			? st
			: {
					...st,
					hold: {
						...(st.hold ?? NONE),
						...(R ? { R } : {}),
						...(L ? { L } : {}),
					},
				};
	});
