import { bodyPoint, type PlayerState } from "../court3d/evaluate.ts";
import type { Look } from "../court3d/figure.ts";
import { bodyOf, MESH_BUILD, type Body } from "../court3d/poses.ts";
import type { PicCanvas } from "../court3d/canvases.ts";
import type { FieldMoment } from "./evaluate.ts";
import type { Pt3 } from "./geometry.ts";
import type { FieldGear, FieldKit } from "./kit.ts";
import {
	ballOfMan,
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

// He as the engine has him: where he is, which way he faces, and his pose as
// football's own moves have it, exactly as this moment is.
export const gridironState = (st: FieldPlayerState): PlayerState => ({
	pid: st.id,
	team: st.team,
	shown: true,
	x: st.x,
	y: st.y,
	z: liftOfMan(st),
	yaw: st.faces ?? st.yaw,
	anim: "easy",
	phase: 0,
	moving: false,
	holding: false,
	posed: poseOf(st),
	...(st.mouth === undefined ? {} : { mouth: st.mouth }),
});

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
		const { at, axis, lies, stood } = m.ball;
		return {
			at,
			axis: stood ? UP : (axis ?? lies ?? { x: 1, y: 0, z: 0 }),
			laces: UP,
		};
	}
	for (const st of m.players) {
		const man = st.ball && !st.unseen ? men.get(st.id) : undefined;
		const held = man && ballOfMan(st, man.body, man.st.posed!);
		if (held) {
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
			: gear.wrist
				? { wrist: gear.wrist }
				: {}),
	},
	own: {
		...kit,
		...(who.belt ? { belt: who.belt } : {}),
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
