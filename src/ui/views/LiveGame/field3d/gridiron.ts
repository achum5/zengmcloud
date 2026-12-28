import {
	bodyPoint,
	type OffHead,
	type PlayerState,
} from "../court3d/evaluate.ts";
import type { Look } from "../court3d/figure.ts";
import {
	bodyOf,
	type FootAt,
	type Limb,
	MESH_BUILD,
	type Body,
	type Posed,
	skeleton,
} from "../court3d/poses.ts";
import type { PicCanvas } from "../court3d/canvases.ts";
import type { HandGrip } from "../court3d/sculpt.ts";
import type { FieldMoment } from "./evaluate.ts";
import type { Pt3 } from "./geometry.ts";
import { withDrink } from "./gridironDrink.ts";
import { helmetOff, withHelmet } from "./gridironHeld.ts";
import { BALL, TEE_H } from "./gridironSolids.ts";
import type { FieldGear, FieldKit } from "./kit.ts";
import type { BallHold } from "./director.ts";
import {
	CHOPS,
	gripsOf,
	moveKind,
	type Move,
	poseOfMove,
	tuckBent,
} from "./poses.ts";
import { BALL_LEN } from "./sculpt.ts";
import {
	ballOfMan,
	type BlockStep,
	liftOfMan,
	poseOf,
	type FieldPlayerState,
} from "./sprite.ts";

// FOOTBALL ON THE COURT'S ENGINE. The director stages the game and evaluate.ts
// says where everybody is and what each of them is doing, as ever; here that
// is told to the one engine that draws every sport's men (court3d/gpu): the
// same bodies, heads, hands, skin and light as a basketball player's, each of
// them the size he is in life - in his pads, his jersey and his helmet (see
// gridironKit.ts), on the field (see gridironField.ts).

// A football player's build on the players' own body: how tall he is and what
// he weighs, and strong with it.
export const gridironBody = (
	hgt: number,
	weight: number,
	strength = 0.75,
): Body => bodyOf(hgt, weight, MESH_BUILD, { strength, athletic: 0.6 });

// BOTH HIS FEET ON THE TURF as he stands in a stance: one foot up, one back,
// his hips where the longer of his legs has them - and the other leg going
// down to where its own foot is (see poses.ts reachFeet), not held just off
// the grass. Nothing of it on his strides; over to it as he comes to a stop.
const OFF_TURF = 0.5;
const standing = (m: Move) => {
	const kind = moveKind(m);
	return kind === "still" || kind === "loop";
};
// How far up a foot comes through a step in a block (feet).
const STEP_LIFT = 0.3;
// (His feet in a block with neither of them up, off his own pose for it.)
const blockFeet = new WeakMap<Body, Map<Move, [Limb, Limb]>>();
const blockFeetOf = (body: Body, m: Move): [Limb, Limb] => {
	const of = blockFeet.get(body) ?? new Map<Move, [Limb, Limb]>();
	blockFeet.set(body, of);
	let had = of.get(m);
	if (!had) {
		const sk = skeleton(body, poseOfMove(m, 0));
		had = [sk.legR, sk.legL];
		of.set(m, had);
	}
	return had;
};
const pointing = (l: Limb) =>
	l.tip ? Math.atan2(l.tip.s - l.end.s, l.tip.f - l.end.f) : 0;
// LOCKED UP IN A BLOCK, his feet where they came down on the turf, each
// stepping after him as he goes (see evaluate.ts blockSteps).
const stepping = (st: FieldPlayerState, body: Body): [FootAt, FootAt] => {
	const { feet, w } = st.steps!;
	const { from } = st;
	const now = blockFeetOf(
		body,
		CHOPS.has(st.move) || !from ? st.move : from.move,
	);
	// (Out of one way of blocking into another, over from the one's to the
	// other's.)
	const was =
		from && CHOPS.has(from.move) && CHOPS.has(st.move)
			? blockFeetOf(body, from.move)
			: undefined;
	const c = Math.cos(st.yaw);
	const s = Math.sin(st.yaw);
	const at = (p: BlockStep, i: 0 | 1): FootAt => {
		const l = now[i];
		const o = was?.[i] ?? l;
		const part = was ? from!.w : 0;
		const f0 = l.end.f + (o.end.f - l.end.f) * part;
		const s0 = l.end.s + (o.end.s - l.end.s) * part;
		// (His left is (sin, -cos) of the way he faces: see bodyPoint.)
		const pc = Math.cos(p.yaw);
		const ps = Math.sin(p.yaw);
		const x = p.x + f0 * pc + s0 * ps;
		const y = p.y + f0 * ps - s0 * pc;
		return {
			f: x * c + y * s,
			s: x * s - y * c,
			lift: p.up === undefined ? 0 : STEP_LIFT * Math.sin(Math.PI * p.up),
			yaw: pointing(l) + (st.yaw - p.yaw),
			roll: 0,
			w,
			down: p.up === undefined,
			...(p.up === undefined ? {} : { swing: p.up }),
		};
	};
	return [at(feet[0], 0), at(feet[1], 1)];
};
const planted = (st: FieldPlayerState, body: Body, q: Posed): Posed => {
	const { from } = st;
	const w =
		(standing(st.move) ? 1 - (from?.w ?? 0) : 0) +
		(from && standing(from.move) ? from.w : 0);
	if (st.steps) {
		return { ...q, feetAt: stepping(st, body) };
	}
	if (w <= 0 || st.z > 0) {
		return q;
	}
	const sk = skeleton(body, q);
	const up = [sk.legR, sk.legL].map((l) =>
		Math.min(l.end.u - body.ankleH, (l.tip ?? l.end).u - body.ankleR),
	);
	if (Math.abs(up[0]! - up[1]!) < 0.01 || Math.max(...up) > OFF_TURF) {
		return q;
	}
	const foot = (l: Limb): FootAt => ({
		f: l.end.f,
		s: l.end.s,
		lift: 0,
		yaw: pointing(l),
		roll: 0,
		w,
		down: true,
	});
	return { ...q, feetAt: [foot(sk.legR), foot(sk.legL)] };
};

// THE BALL TUCKED AWAY, as a real body has it: his upper arm down by his ribs, his
// forearm along under the ball and in across him, his fingers over its nose. So
// much further round than his pose for it has them (degrees), that being all the
// figures drawn without hands have use for; and the ball so much further on along
// his forearm (of its length), into his hand.
const TUCKED = { sh: -23, el: 4, ab: -14, wr: 26 };
const INTO_HAND = 0.18;
const IN_ARM = {
	R: new Set<BallHold | undefined>(["carry", "cover"]),
	L: new Set<BallHold | undefined>(["carryL", "coverL"]),
};
// (How much it is, under that arm of his: a little at a time, from one way of
// having it to another.)
const tuckedIn = (st: FieldPlayerState, arm: "R" | "L"): number => {
	if (tuckBent(st.arms?.move)) {
		return 0;
	}
	const was = st.from?.w ?? 0;
	return (
		(IN_ARM[arm].has(st.ball) ? 1 - was : 0) +
		(IN_ARM[arm].has(st.from?.ball) ? was : 0)
	);
};
const withTuck = (st: FieldPlayerState, q: Posed): Posed => {
	const r = tuckedIn(st, "R");
	const l = tuckedIn(st, "L");
	return r > 0 || l > 0
		? {
				...q,
				shN: q.shN + TUCKED.sh * r,
				elN: q.elN + TUCKED.el * r,
				abN: q.abN + TUCKED.ab * r,
				wrN: q.wrN + TUCKED.wr * r,
				shF: q.shF + TUCKED.sh * l,
				elF: q.elF + TUCKED.el * l,
				abF: q.abF + TUCKED.ab * l,
				wrF: q.wrF + TUCKED.wr * l,
			}
		: q;
};

// HIS HANDS as what he is doing has them (see poses.ts gripsOf): fists on the
// run, open to block and to catch, loose stood about - and round what they have
// in them, a pole, a bottle, a camera, their fingers closed on it.
// (And his left round the bars of his helmet, off his head in it.)
const ROUND_IT: Partial<Record<Move, [boolean, boolean]>> = {
	holdPole: [true, true],
	carryWater: [true, false],
	drink: [true, false],
	shoulderCam: [true, true],
	shoot: [true, true],
	tablet: [true, true],
	micAsk: [true, false],
	micOut: [true, false],
};
const handsOf = (
	st: FieldPlayerState,
	offHead: OffHead | undefined,
): [HandGrip, HandGrip] => {
	const [right, left] = gripsOf(
		st.move,
		st.ball,
		st.arms?.move,
		st.mirrored,
		st.phase,
		st.arms?.phase,
	);
	const round = ROUND_IT[st.arms?.move ?? st.move] ?? ROUND_IT[st.move];
	const [a, b] = round && st.mirrored ? [round[1], round[0]] : (round ?? []);
	return [
		a || tuckedIn(st, "R") > 0.5 ? "hook" : right,
		b || offHead?.hand || tuckedIn(st, "L") > 0.5 ? "hook" : left,
	];
};

// He as the engine has him: where he is, which way he faces, and his pose as
// football's own moves have it, exactly as this moment is.
export const gridironState = (
	st: FieldPlayerState,
	body: Body,
): PlayerState => {
	const z = liftOfMan(st);
	const posed = planted(
		st,
		body,
		withDrink(st, withHelmet(st, withTuck(st, poseOf(st)), body), body),
	);
	const offHead = helmetOff(st, posed, body, z);
	return {
		pid: st.id,
		team: st.team,
		shown: true,
		x: st.x,
		y: st.y,
		z,
		yaw: st.faces ?? st.yaw,
		anim: "easy",
		phase: 0,
		moving: false,
		holding: false,
		posed,
		grips: handsOf(st, offHead),
		...(offHead && { offHead }),
		...(st.mouth === undefined ? {} : { mouth: st.mouth }),
	};
};

// THE BALL, wherever it is: its middle, the way its points go, and the way
// its laces face (feet, the field's) - in a man's hands where his body has
// them, or on its own.
export type GridironBall = { at: Pt3; axis: Pt3; laces: Pt3 };
const UP: Pt3 = { x: 0, y: 0, z: 1 };
export const gridironBall = (
	m: FieldMoment,
	men: ReadonlyMap<number, { st: PlayerState; body: Body }>,
): GridironBall | undefined => {
	if (m.ball) {
		const { at, lies, stood } = m.ball;
		const axis = stood ? UP : (m.ball.axis ?? lies ?? { x: 1, y: 0, z: 0 });
		// (On the turf, or its tee: never down in it, however it lies.)
		const l = Math.hypot(axis.x, axis.y, axis.z) || 1;
		const under = Math.hypot(
			(BALL.half * axis.z) / l,
			(BALL.round * Math.hypot(axis.x, axis.y)) / l,
		);
		return {
			at: {
				...at,
				z: Math.max(at.z, under + (stood === "tee" ? TEE_H : 0)),
			},
			axis,
			// (Stood up to be kicked: the laces away from the kicker.)
			laces: stood ? { x: m.play?.dir ?? 1, y: 0, z: 0 } : UP,
		};
	}
	for (const st of m.players) {
		const man = st.ball && !st.unseen ? men.get(st.id) : undefined;
		const held = man && ballOfMan(st, man.body, man.st.posed!);
		if (held) {
			const on = (tuckedIn(st, "R") + tuckedIn(st, "L")) * INTO_HAND * BALL_LEN;
			held.at.f += held.axis.f * on;
			held.at.s += held.axis.s * on;
			held.at.u += held.axis.u * on;
			const at = bodyPoint(man.st, held.at);
			const way = (v: typeof held.axis): Pt3 => {
				const p = bodyPoint(man.st, {
					f: held.at.f + v.f,
					s: held.at.s + v.s,
					u: held.at.u + v.u,
				});
				return { x: p.x - at.x, y: p.y - at.y, z: p.z - at.z };
			};
			return {
				at,
				axis: way(held.axis),
				laces: way(held.laces),
			};
		}
	}
	return undefined;
};

// WHAT HE WEARS, as the engine takes it: his team's uniform (see kit.ts
// fieldKitsFor), his own gear on it (fieldGearFor), and his helmet on.
export const gridironLook = (
	kit: FieldKit,
	gear: FieldGear,
	who: {
		number: string;
		lastName: string;
		// How wide his face is (his faces.js fatness).
		fat?: number;
		logo?: PicCanvas;
		belt?: string;
	},
): Pick<Look, "kit" | "gear" | "own" | "jerseyNumber" | "lastName"> => ({
	kit: {
		jersey: kit.jersey,
		trim: kit.collar,
		number: kit.number,
		numberEdge: kit.numberEdge,
		shorts: kit.pants,
		stripe: kit.pantsStripes[0] ?? kit.pants,
		sock: kit.sock,
		shoe: gear.cleat,
		sole: gear.cleatSole,
	},
	gear: {
		shoe: gear.cleat,
		sole: gear.cleatSole,
		accent: gear.cleatAccent,
		cut: "low",
		sock: kit.sock,
		sockTop: 0.262,
		...(kit.sockStripes.length > 0 ? { sockStripes: kit.sockStripes } : {}),
		...(gear.sleeve
			? { sleeve: { ...gear.sleeve, elbow: false } }
			: gear.glove
				? // (Its cuff.)
					{ wrist: { arms: gear.glove.hands, color: gear.glove.color } }
				: gear.wrist
					? { wrist: gear.wrist }
					: {}),
	},
	own: {
		...kit,
		...(who.belt ? { belt: who.belt } : {}),
		...(gear.glove ? { glove: gear.glove } : {}),
		helmet: {
			shell: kit.helmet,
			...(kit.helmetStripe ? { stripe: kit.helmetStripe } : {}),
			...(kit.helmetStripeEdge ? { stripeEdge: kit.helmetStripeEdge } : {}),
			mask: kit.facemask,
			style: gear.mask,
			...(gear.visor ? { visor: gear.visor } : {}),
			...(who.logo ? { logo: who.logo } : {}),
			...(who.fat === undefined ? {} : { fat: who.fat }),
		},
	},
	jerseyNumber: who.number,
	lastName: who.lastName,
});
