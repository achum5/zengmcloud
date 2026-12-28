import { type Camera, depthOf, project } from "../court3d/camera.ts";
import { bodyPoint } from "../court3d/evaluate.ts";
import { type Body, type Limb, skeleton, type V3 } from "../court3d/poses.ts";
import type { FieldMoment } from "./evaluate.ts";
import type { Pt3 } from "./geometry.ts";
import { gridironState } from "./gridiron.ts";
import { tippedAt } from "./gridironDrink.ts";
import {
	block,
	type C3,
	drum,
	FLOATS,
	type Mesh,
	pole,
	put,
	rgb1,
	sheet,
	TEE_H,
	under,
} from "./gridironSolids.ts";
import type { Move } from "./poses.ts";
import type { FlagFlight } from "./crew.ts";
import { type FieldPlayerState, liftOfMan } from "./sprite.ts";

// THE SMALL THINGS OF A GAME: what an official throws - his flag, his bean bag
// - and the tee a kickoff goes off, on the field; and what the men round it
// have in their hands: the bottles at a timeout and the trainers' carriers of
// them, a tablet, a play sheet, the TV cameras and the photographers'. All of
// it one mesh, each frame's (see gridironGear.ts).

type Piece = "bottle" | "carrier" | "tablet" | "sheet" | "tv" | "photo";
// Each in his frame: where its middle is, and the ways its front and its top
// go.
type Held = { piece: Piece; o: V3; X: V3; Z: V3 };
// (The same, on the field.)
// (`plain`: from so far off that no more of it shows: see thingsSeen.)
type Placed = { piece: Piece; o: Pt3; X: Pt3; Y: Pt3; Z: Pt3; plain?: true };
type Lying = {
	what: "flag" | "bag" | "tee";
	at: Pt3;
	// The way it goes over the field, and up (1) or down (-1); how much it is
	// still in the air: 1, till 0 is lying there; and how far round it has
	// turned (radians).
	way: Pt3;
	up: number;
	turn: number;
};
export type Things = { held: Placed[]; lying: Lying[] };

// ---- in their hands ---------------------------------------------------------

// The middle of his palm, on past his wrist (heights).
const PALM = 0.062;
const norm = (v: V3): V3 => {
	const l = Math.hypot(v.f, v.s, v.u) || 1;
	return { f: v.f / l, s: v.s / l, u: v.u / l };
};
// Its front square to its top, as near `f` as that lets it be.
const square = (f: V3, Z: V3): V3 => {
	const d = f.f * Z.f + f.s * Z.s + f.u * Z.u;
	const v = { f: f.f - Z.f * d, s: f.s - Z.s * d, u: f.u - Z.u * d };
	return Math.hypot(v.f, v.s, v.u) < 1e-3 ? { f: 0, s: 1, u: 0 } : norm(v);
};
const FORWARD: V3 = { f: 1, s: 0, u: 0 };
const STRAIGHT_UP: V3 = { f: 0, s: 0, u: 1 };
const palmOf = (body: Body, { mid, end }: Limb): V3 => {
	const w = norm({ f: end.f - mid.f, s: end.s - mid.s, u: end.u - mid.u });
	const k = body.H * PALM;
	return { f: end.f + w.f * k, s: end.s + w.s * k, u: end.u + w.u * k };
};

// A drink: his bottle in his hand for so much of it.
const DRINKING = [0.05, 0.96] as const;
// A tablet, tipped back so far (its top away from him), out from his hands.
const TABLET = { tip: (50 * Math.PI) / 180, out: 0.05, up: 0.18 };
// The play sheet: off the fingers that hold it.
const SHEET = { out: 0.07, up: 0.36 };
const SHEET_MOVES = new Set<Move>(["callIn", "coachTalk"]);
// A TV camera: its foot this far over his shoulder. A photographer's: its back
// this far out from his eyes - or, between shots, in his hands, so much of it
// back of them, its lens tipped down so far.
const ON_SHOULDER = 0.13;
const TO_EYE = { f: 0.5, u: -0.1 };
const IN_HANDS = 0.25;
const LOWERED = (38 * Math.PI) / 180;

const heldBy = (st: FieldPlayerState, body: Body): Held | undefined => {
	const arms = st.arms?.move;
	const photographer = isPhotographer(st.id);
	if (
		!photographer &&
		st.move !== "drink" &&
		st.move !== "tablet" &&
		!SHEET_MOVES.has(st.move) &&
		arms !== "carryWater" &&
		arms !== "shoulderCam" &&
		st.move !== "carryWater"
	) {
		return undefined;
	}
	const sk = skeleton(body, gridironState(st, body).posed!);
	const right = palmOf(body, sk.armR);
	const hand = st.mirrored ? palmOf(body, sk.armL) : right;
	if (photographer) {
		// (Up at his eye, or in both his hands: how much of each.)
		const w = arms === "shoot" ? 1 - (st.from?.w ?? 0) : 0;
		const left = palmOf(body, sk.armL);
		const tip = LOWERED * (1 - w);
		const X = { f: Math.cos(tip), s: 0, u: -Math.sin(tip) };
		const mix = (a: number, b: number) => a + (b - a) * w;
		return {
			piece: "photo",
			o: {
				f: mix((left.f + right.f) / 2 - IN_HANDS, sk.head.f + TO_EYE.f),
				s: mix((left.s + right.s) / 2, sk.head.s),
				u: mix((left.u + right.u) / 2, sk.head.u + TO_EYE.u),
			},
			X,
			Z: square(STRAIGHT_UP, X),
		};
	}
	if (arms === "shoulderCam") {
		const at = sk.armR.root;
		return {
			piece: "tv",
			o: { ...at, u: at.u + body.H * 0.02 + ON_SHOULDER },
			X: FORWARD,
			Z: STRAIGHT_UP,
		};
	}
	if (st.move === "tablet") {
		const left = palmOf(body, sk.armL);
		const c = Math.cos(TABLET.tip);
		const s = Math.sin(TABLET.tip);
		return {
			piece: "tablet",
			o: {
				f: Math.max(left.f, right.f) + TABLET.out + TABLET.up * s,
				s: (left.s + right.s) / 2,
				u: Math.min(left.u, right.u) + TABLET.up * c,
			},
			// (Its screen to him.)
			X: { f: -c, s: 0, u: s },
			Z: { f: s, s: 0, u: c },
		};
	}
	if (st.move === "drink") {
		if (st.phase < DRINKING[0] || st.phase > DRINKING[1]) {
			return undefined;
		}
		// (Straight up till it is tipped to his mouth: see gridironDrink.ts.)
		const { w, way } = tippedAt(st);
		const Z = norm({ f: way.f * w, s: way.s * w, u: 1 - w + way.u * w });
		return { piece: "bottle", o: hand, X: square(FORWARD, Z), Z };
	}
	if (SHEET_MOVES.has(st.move)) {
		// (In whichever hand he has up nearer his face, over toward the middle
		// of him.)
		const left = palmOf(body, sk.armL);
		const gap = (v: V3) =>
			Math.hypot(v.f - sk.head.f, v.s - sk.head.s, v.u - sk.head.u);
		const g = gap(left) <= gap(right) ? left : right;
		return {
			piece: "sheet",
			o: {
				f: g.f + SHEET.out,
				s: g.s + (sk.chest.s - g.s) * 0.7,
				u: g.u - SHEET.up,
			},
			X: FORWARD,
			Z: STRAIGHT_UP,
		};
	}
	return { piece: "carrier", o: hand, X: FORWARD, Z: STRAIGHT_UP };
};

// (What he has as he is posed, worked out once while he is posed so.)
const kept = new WeakMap<Body, { as: string; held: Held | undefined }>();
const inHand = (st: FieldPlayerState, body: Body): Held | undefined => {
	const as = [
		st.id,
		st.move,
		st.phase,
		st.arms?.move,
		st.arms?.phase,
		st.mirrored,
		st.bare,
		st.from?.move,
		st.from?.w,
	].join("|");
	let k = kept.get(body);
	if (k?.as !== as) {
		k = { as, held: heldBy(st, body) };
		kept.set(body, k);
	}
	return k.held;
};

const isPhotographer = (id: number) => id <= -200 && id > -300;

// Down onto the turf from the air in this long (ms).
const LANDS_MS = 160;

// All of it at one moment: on the field, and in the hands of these men, whose
// bodies are these.
export const thingsOf = (
	m: FieldMoment,
	men: Iterable<FieldPlayerState>,
	bodyOf: (st: FieldPlayerState) => Body | undefined,
): Things => {
	const lying: Lying[] = [];
	const thrown = (
		what: "flag" | "bag",
		now: FieldMoment["flags"],
		all: readonly FlagFlight[],
	) => {
		const of = all.filter((f) => m.t >= f.t0);
		for (const [k, { at, down, turn }] of (now ?? []).entries()) {
			const f = of[k]!;
			const l = Math.hypot(f.to.x - f.from.x, f.to.y - f.from.y) || 1;
			const u = (m.t - f.t0) / (f.t1 - f.t0);
			lying.push({
				what,
				at,
				way: {
					x: (f.to.x - f.from.x) / l,
					y: (f.to.y - f.from.y) / l,
					// (Up to its top a third of the way along, and down.)
					z: Math.max(-1, 1 - u / 0.35),
				},
				up: down ? Math.max(0, 1 - (m.t - f.t1) / LANDS_MS) : 1,
				turn,
			});
		}
	};
	thrown("flag", m.flags, m.play?.flags ?? []);
	thrown("bag", m.bags, m.play?.bags ?? []);
	const tee = m.ball?.stood === "tee" ? { ...m.ball.at, z: 0 } : m.tee;
	if (tee) {
		lying.push({
			what: "tee",
			at: tee,
			way: { x: 1, y: 0, z: 0 },
			up: 0,
			turn: 0,
		});
	}
	const held: Placed[] = [];
	for (const st of men) {
		const body = st.unseen ? undefined : bodyOf(st);
		const h = body && inHand(st, body);
		if (!h) {
			continue;
		}
		const yaw = st.faces ?? st.yaw;
		const c = Math.cos(yaw);
		const s = Math.sin(yaw);
		// (His left: see bodyPoint.)
		const way = (v: V3): Pt3 => ({
			x: v.f * c + v.s * s,
			y: v.f * s - v.s * c,
			z: v.u,
		});
		const { X, Z } = h;
		held.push({
			piece: h.piece,
			o: bodyPoint({ x: st.x, y: st.y, z: liftOfMan(st), yaw }, h.o),
			X: way(X),
			Y: way({
				f: Z.s * X.u - Z.u * X.s,
				s: Z.u * X.f - Z.f * X.u,
				u: Z.f * X.s - Z.s * X.f,
			}),
			Z: way(Z),
		});
	}
	return { held, lying };
};

// As much of it as this camera sees: what is in its picture, or nearly - each
// plain, under so many pixels to a foot.
const PLAIN_K = 15;
const ROUND_IT = 0.06;
export const thingsSeen = ({ held, lying }: Things, cam: Camera): Things => {
	const w = cam.viewW * ROUND_IT;
	const h = cam.viewH * ROUND_IT;
	const seen = (at: Pt3): number => {
		if (depthOf(cam, at) <= 1) {
			return 0;
		}
		const { x, y, k } = project(cam, at);
		return x > -w && x < cam.viewW + w && y > -h && y < cam.viewH + h ? k : 0;
	};
	return {
		held: held.flatMap((it) => {
			const k = seen(it.o);
			return k === 0 ? [] : k < PLAIN_K ? [{ ...it, plain: true }] : [it];
		}),
		lying: lying.filter((it) => seen(it.at) > 0),
	};
};

export const thingsKey = ({ held, lying }: Things): string =>
	[
		...held.map(({ piece, o, X, Z, plain }) =>
			[piece, plain ? 1 : 0, o.x, o.y, o.z, X.x, X.y, X.z, Z.x, Z.y, Z.z]
				.map((v) => (typeof v === "number" ? v.toFixed(2) : v))
				.join(),
		),
		...lying.map(({ what, at, up, turn }) =>
			[what, at.x, at.y, at.z, up, turn]
				.map((v) => (typeof v === "number" ? v.toFixed(2) : v))
				.join(),
		),
	].join("|");

// ---- what each is -------------------------------------------------------------

const at = (x: number, y: number, z: number): Pt3 => ({ x, y, z });
// A round thing, so big each way.
const blob = (
	m: Mesh,
	o: Pt3,
	r: Pt3,
	c: C3,
	way: (p: Pt3) => Pt3 = (p) => p,
) => {
	const ROUND = 10;
	const UP = 6;
	const first = m.v.length / FLOATS;
	for (let j = 0; j <= UP; j++) {
		const b = (j / UP - 0.5) * Math.PI;
		for (let k = 0; k <= ROUND; k++) {
			const a = (k / ROUND) * 2 * Math.PI;
			const n = at(
				Math.cos(b) * Math.cos(a),
				Math.cos(b) * Math.sin(a),
				Math.sin(b),
			);
			const p = way(at(n.x * r.x, n.y * r.y, n.z * r.z));
			const w = way(at(n.x / r.x, n.y / r.y, n.z / r.z));
			const l = Math.hypot(w.x, w.y, w.z);
			put(
				m,
				at(o.x + p.x, o.y + p.y, o.z + p.z),
				at(w.x / l, w.y / l, w.z / l),
				c,
				1,
			);
		}
	}
	for (let j = 0; j < UP; j++) {
		for (let k = 0; k < ROUND; k++) {
			const i = first + j * (ROUND + 1) + k;
			const up = i + ROUND + 1;
			m.solid.push(i, i + 1, up, i + 1, up + 1, up);
		}
	}
};

const BLACK = "#1c1d21";
const GRAY = "#3a3c42";
const STEEL = "#8f9296";
// A squeeze bottle: green, its lid orange, its spout out of that.
const GREEN = "#2fa84f";
const LID = "#f27b1c";
const bottle = (m: Mesh, foot: Pt3, h = 0.66) => {
	const r = 0.118;
	drum(m, foot, r * 0.92, h * 0.62, GREEN, 10, r);
	drum(m, { ...foot, z: foot.z + h * 0.62 }, r, h * 0.13, GREEN, 10, r * 0.72);
	drum(m, { ...foot, z: foot.z + h * 0.75 }, r * 0.8, h * 0.11, LID, 10);
	drum(
		m,
		{ ...foot, z: foot.z + h * 0.86 },
		r * 0.36,
		h * 0.14,
		"#f2f2ee",
		6,
		r * 0.2,
	);
};
const PIECES: Record<Piece, (m: Mesh) => void> = {
	// (In his fist two thirds up it.)
	bottle: (m) => {
		bottle(m, at(0, 0, -0.34));
	},
	// Six of them in a rack, hung by its handle.
	carrier: (m) => {
		const foot = -1.05;
		block(m, [-0.44, -0.29, foot], [0.44, 0.29, foot + 0.04], BLACK);
		const rim = foot + 0.34;
		for (const y of [-0.29, 0.29]) {
			block(m, [-0.44, y - 0.015, rim], [0.44, y + 0.015, rim + 0.05], BLACK);
		}
		for (const x of [-0.44, 0.44]) {
			block(m, [x - 0.015, -0.29, foot], [x + 0.015, 0.29, rim + 0.05], BLACK);
			pole(m, at(x, 0, rim), at(x * 0.4, 0, 0), 0.025, GRAY);
		}
		pole(m, at(-0.18, 0, 0), at(0.18, 0, 0), 0.045, BLACK);
		for (const x of [-0.28, 0, 0.28]) {
			for (const y of [-0.14, 0.14]) {
				bottle(m, at(x, y, foot + 0.04));
			}
		}
	},
	// Its case blue, its screen lit, a play drawn up on it (its front: its
	// screen).
	tablet: (m) => {
		const w = 0.47;
		const h = 0.33;
		block(m, [-0.045, -w, -h], [0, w, h], "#1f58b8");
		const on = (
			y0: number,
			y1: number,
			z0: number,
			z1: number,
			c: string,
			out: number,
		) => {
			sheet(
				m,
				[at(out, y0, z0), at(out, y1, z0), at(out, y1, z1), at(out, y0, z1)],
				at(1, 0, 0),
				rgb1(c),
			);
		};
		on(-w + 0.07, w - 0.07, -h + 0.06, h - 0.06, "#dfe9f2", 0.004);
		on(-0.3, 0.3, -0.06, -0.045, "#2a4a86", 0.008);
		for (const y of [-0.26, -0.02, 0.22]) {
			on(y, y + 0.018, -0.04, 0.18, "#c43a34", 0.008);
			on(y, y + 0.1, 0.165, 0.18, "#c43a34", 0.008);
		}
	},
	// Laminated, both faces printed: rows of plays in blocks of color.
	sheet: (m) => {
		const w = 0.36;
		const h = 0.46;
		block(m, [-0.008, -w, -h], [0.008, w, h], "#f1f0ea");
		const rows = ["#c4202b", "#f3cf3a", "#3d7fc9", "#f1a33c", "#4aa35a"];
		for (const way of [1, -1]) {
			rows.forEach((color, k) => {
				const z1 = h - 0.05 - k * 0.17;
				for (const y of [-0.17, 0.17]) {
					const x = way * 0.014;
					sheet(
						m,
						[
							at(x, y - 0.15, z1 - 0.055),
							at(x, y + 0.15, z1 - 0.055),
							at(x, y + 0.15, z1),
							at(x, y - 0.15, z1),
						],
						at(way, 0, 0),
						rgb1(color),
					);
					for (const z of [0.085, 0.12]) {
						sheet(
							m,
							[
								at(x, y - 0.14, z1 - z - 0.012),
								at(x, y + 0.12, z1 - z - 0.012),
								at(x, y + 0.12, z1 - z),
								at(x, y - 0.14, z1 - z),
							],
							at(way, 0, 0),
							rgb1("#77787c"),
						);
					}
				}
			});
		}
	},
	// A broadcast camera, its foot on his shoulder: its battery behind, its
	// long lens and the hood of it out in front, its finder out to his eye,
	// a handle over it and the microphone along that.
	tv: (m) => {
		block(m, [-0.55, -0.17, 0], [0.6, 0.17, 0.52], GRAY, "#55585f");
		block(m, [-0.9, -0.15, 0.06], [-0.55, 0.15, 0.46], BLACK);
		block(m, [0.6, -0.11, 0.1], [0.72, 0.11, 0.38], BLACK);
		pole(m, at(0.72, 0, 0.24), at(1.25, 0, 0.24), 0.13, BLACK);
		pole(m, at(0.86, 0, 0.24), at(0.98, 0, 0.24), 0.145, STEEL);
		block(m, [1.25, -0.2, 0.09], [1.5, 0.2, 0.39], BLACK);
		sheet(
			m,
			[
				at(1.504, -0.17, 0.12),
				at(1.504, 0.17, 0.12),
				at(1.504, 0.17, 0.36),
				at(1.504, -0.17, 0.36),
			],
			at(1, 0, 0),
			rgb1("#0d1524"),
		);
		pole(m, at(0.25, 0.17, 0.4), at(0.25, 0.42, 0.4), 0.05, BLACK);
		block(m, [-0.02, 0.3, 0.3], [0.34, 0.46, 0.48], BLACK);
		for (const x of [-0.35, 0.4]) {
			pole(m, at(x, 0, 0.5), at(x, 0, 0.72), 0.035, BLACK);
		}
		pole(m, at(-0.38, 0, 0.72), at(0.5, 0, 0.72), 0.05, BLACK);
		pole(m, at(0.42, -0.12, 0.66), at(1.05, -0.12, 0.66), 0.06, BLACK);
		block(m, [0.44, -0.03, 0.78], [0.5, 0.03, 0.84], "#e0262e");
	},
	// A photographer's, its long white lens on it, dark rings round that and
	// a dark hood on the end.
	photo: (m) => {
		block(m, [-0.13, -0.26, -0.2], [0.13, 0.26, 0.16], BLACK);
		block(m, [-0.1, -0.1, 0.16], [0.13, 0.1, 0.27], BLACK);
		pole(m, at(0.13, 0, 0), at(0.45, 0, 0), 0.13, BLACK);
		pole(m, at(0.45, 0, 0), at(1.0, 0, 0), 0.17, "#e6e3da");
		pole(m, at(0.62, 0, 0), at(0.7, 0, 0), 0.178, GRAY);
		pole(m, at(0.86, 0, 0), at(0.9, 0, 0), 0.178, "#b3322c");
		pole(m, at(1.0, 0, 0), at(1.3, 0, 0), 0.225, BLACK);
		drumFace(m, 1.29, 0.21, "#0e1626");
		pole(m, at(0.72, 0, -0.17), at(0.72, 0, -0.32), 0.05, BLACK);
	},
};
// (The glass at the end of a lens.)
const drumFace = (m: Mesh, x: number, r: number, color: string) => {
	const n = at(1, 0, 0);
	const c = rgb1(color);
	const mid = put(m, at(x, 0, 0), n, c, 1);
	const ROUND = 8;
	for (let k = 0; k <= ROUND; k++) {
		const a = (k / ROUND) * 2 * Math.PI;
		put(m, at(x, Math.cos(a) * r, Math.sin(a) * r), n, c, 1);
		if (k < ROUND) {
			m.solid.push(mid, mid + 1 + k, mid + 2 + k);
		}
	}
};
// And as plain as they are from across the field.
const PLAIN: Record<Piece, (m: Mesh) => void> = {
	bottle: (m) => {
		block(m, [-0.1, -0.1, -0.34], [0.1, 0.1, 0.17], GREEN, LID);
	},
	carrier: (m) => {
		block(m, [-0.44, -0.29, -1.05], [0.44, 0.29, -0.66], BLACK);
		block(m, [-0.38, -0.24, -0.66], [0.38, 0.24, -0.42], GREEN, LID);
	},
	tablet: (m) => {
		block(m, [-0.045, -0.47, -0.33], [0, 0.47, 0.33], "#1f58b8");
	},
	sheet: (m) => {
		block(m, [-0.008, -0.36, -0.46], [0.008, 0.36, 0.46], "#d9d3bd");
	},
	tv: (m) => {
		block(m, [-0.9, -0.17, 0], [0.7, 0.17, 0.52], GRAY, "#55585f");
		block(m, [0.7, -0.17, 0.09], [1.5, 0.17, 0.39], BLACK);
		block(m, [-0.38, -0.05, 0.68], [0.5, 0.05, 0.76], BLACK);
	},
	photo: (m) => {
		block(m, [-0.13, -0.26, -0.2], [0.13, 0.26, 0.24], BLACK);
		block(m, [0.13, -0.14, -0.14], [0.45, 0.14, 0.14], BLACK);
		block(m, [0.45, -0.16, -0.16], [1, 0.16, 0.16], "#e6e3da");
		block(m, [1, -0.2, -0.2], [1.3, 0.2, 0.2], BLACK);
	},
};
const made = new Map<(m: Mesh) => void, Mesh>();
const pieceOf = (make: (m: Mesh) => void): Mesh => {
	let m = made.get(make);
	if (!m) {
		m = { v: [], solid: [], clear: [] };
		make(m);
		made.set(make, m);
	}
	return m;
};
const add = (m: Mesh, { piece, o, X, Y, Z, plain }: Placed) => {
	const { v, solid } = pieceOf((plain ? PLAIN : PIECES)[piece]);
	const first = m.v.length / FLOATS;
	for (let i = 0; i < v.length; i += FLOATS) {
		const x = v[i]!;
		const y = v[i + 1]!;
		const z = v[i + 2]!;
		const nx = v[i + 3]!;
		const ny = v[i + 4]!;
		const nz = v[i + 5]!;
		m.v.push(
			o.x + X.x * x + Y.x * y + Z.x * z,
			o.y + X.y * x + Y.y * y + Z.y * z,
			o.z + X.z * x + Y.z * y + Z.z * z,
			X.x * nx + Y.x * ny + Z.x * nz,
			X.y * nx + Y.y * ny + Z.y * nz,
			X.z * nx + Y.z * ny + Z.z * nz,
			v[i + 6]!,
			v[i + 7]!,
			v[i + 8]!,
			v[i + 9]!,
		);
	}
	for (const k of solid) {
		m.solid.push(first + k);
	}
};

// ---- on the field ---------------------------------------------------------------

// THE FLAG: a square of yellow cloth round a weight. In the air the weight goes
// first and the cloth streams out behind it, wider toward its end, shaking;
// down, it is a heap of folds, no two lying alike.
// (Brighter than bright: it is made to be seen, even in the shade down on the
// turf.)
const YELLOW: C3 = [1.32, 1.1, 0.08];
const CLOTH = 9;
const STREAMS = { l: 1, w: 0.42, shake: 0.13 } as const;
const HEAP = { x: 0.9, y: 0.76, z: 0.2 } as const;
const flag = (m: Mesh, { at: o, way, up, turn }: Lying) => {
	const rise = way.z;
	const back = { x: -way.x * 0.75, y: -way.y * 0.75, z: -rise * 0.66 };
	const l = Math.hypot(back.x, back.y, back.z) || 1;
	const across = { x: -way.y, y: way.x };
	const c = Math.cos(turn);
	const s = Math.sin(turn);
	const seed = Math.round(turn * 100);
	const points: Pt3[] = [];
	for (let i = 0; i < CLOTH; i++) {
		const a = i / (CLOTH - 1);
		for (let j = 0; j < CLOTH; j++) {
			const b = (j / (CLOTH - 1)) * 2 - 1;
			const out = STREAMS.w * (0.12 + 0.88 * a) * b;
			const shake =
				STREAMS.shake * a * Math.sin(a * 7 + b * 1.7 - turn * 2.6) +
				0.05 * a * Math.sin(b * 5 + turn * 3.7);
			const fly = at(
				o.x + (back.x / l) * a * STREAMS.l + across.x * out + way.x * shake,
				o.y + (back.y / l) * a * STREAMS.l + across.y * out + way.y * shake,
				o.z + (back.z / l) * a * STREAMS.l + shake * 0.8,
			);
			if (up === 1) {
				points.push(fly);
				continue;
			}
			// (Drawn in at its edges here and there, up in ridges between.)
			const e = Math.max(Math.abs(a * 2 - 1), Math.abs(b));
			const w = 0.78 + 0.22 * Math.sin(seed + a * 9.1 + b * 6.3);
			const x = (a - 0.5) * HEAP.x * w;
			const y = b * 0.5 * HEAP.y * (1.72 - w * 0.8);
			const fold = Math.sin(seed * 1.7 + x * 13 + y * 5) * 0.5 + 0.5;
			const cross = Math.sin(seed * 0.6 - x * 4 + y * 15) * 0.5 + 0.5;
			const z =
				0.03 +
				HEAP.z * (1 - 0.8 * e * e * e) * (0.65 * fold * fold + 0.35 * cross);
			const lies = at(o.x + x * c - y * s, o.y + x * s + y * c, z);
			points.push(
				at(
					lies.x + (fly.x - lies.x) * up,
					lies.y + (fly.y - lies.y) * up,
					lies.z + Math.max(0, fly.z - lies.z) * up,
				),
			);
		}
	}
	const p = (i: number, j: number) =>
		points[
			Math.min(CLOTH - 1, Math.max(0, i)) * CLOTH +
				Math.min(CLOTH - 1, Math.max(0, j))
		]!;
	const first = m.v.length / FLOATS;
	for (let i = 0; i < CLOTH; i++) {
		for (let j = 0; j < CLOTH; j++) {
			const [q, r] = [p(i - 1, j), p(i + 1, j)];
			const [t, u] = [p(i, j - 1), p(i, j + 1)];
			const e = at(r.x - q.x, r.y - q.y, r.z - q.z);
			const f = at(u.x - t.x, u.y - t.y, u.z - t.z);
			const n = at(
				e.y * f.z - e.z * f.y,
				e.z * f.x - e.x * f.z,
				e.x * f.y - e.y * f.x,
			);
			const d = Math.hypot(n.x, n.y, n.z) || 1;
			// (Its folds darker, down between its ridges.)
			const deep = up < 1 ? 0.74 + 0.26 * Math.min(1, p(i, j).z / 0.12) : 1;
			const k = up + (1 - up) * deep;
			put(
				m,
				p(i, j),
				at(n.x / d, n.y / d, n.z / d),
				[YELLOW[0] * k, YELLOW[1] * k, YELLOW[2] * k],
				1,
			);
		}
	}
	for (let i = 0; i < CLOTH - 1; i++) {
		for (let j = 0; j < CLOTH - 1; j++) {
			const a = first + i * CLOTH + j;
			m.solid.push(a, a + CLOTH, a + 1, a + 1, a + CLOTH, a + CLOTH + 1);
		}
	}
	// The weight.
	blob(m, { ...o, z: Math.max(0.09, o.z) }, at(0.08, 0.08, 0.08), YELLOW);
};
// The dark under it, less the higher it is.
const DARK_TO = 5;
const dark = (m: Mesh, { x, y, z }: Pt3, r: number) => {
	const a = 0.5 * Math.max(0, 1 - z / DARK_TO);
	if (a > 0) {
		under(m, x - r, y - r, x + r, y + r, 0.25 + z * 0.12, a);
	}
};
const LIES: Record<Lying["what"], (m: Mesh, it: Lying) => void> = {
	flag: (m, it) => {
		dark(m, it.at, 0.25);
		flag(m, it);
	},
	// A BEAN BAG, over and over in the air, flat on the turf.
	bag: (m, { at: o, way, up, turn }) => {
		dark(m, o, 0.12);
		const a = turn * up;
		const c = Math.cos(a);
		const s = Math.sin(a);
		blob(
			m,
			{ ...o, z: Math.max(0.07, o.z) },
			at(0.24, 0.17, 0.075),
			rgb1("#2457c5"),
			(p) => {
				const f = p.x * c + p.z * s;
				return at(
					way.x * f - way.y * p.y,
					way.y * f + way.x * p.y,
					p.z * c - p.x * s,
				);
			},
		);
	},
	// THE TEE: a low cup, the ball stood up on its three prongs.
	tee: (m, { at: o }) => {
		dark(m, o, 0.1);
		drum(m, o, 0.17, 0.06, "#f26b1d", 12, 0.14);
		for (let k = 0; k < 3; k++) {
			const a = (k / 3) * 2 * Math.PI;
			drum(
				m,
				at(o.x + Math.cos(a) * 0.09, o.y + Math.sin(a) * 0.09, o.z + 0.05),
				0.035,
				TEE_H - 0.02,
				"#f26b1d",
				6,
				0.03,
			);
		}
	},
};

export const thingsMesh = ({ held, lying }: Things): Mesh => {
	const m: Mesh = { v: [], solid: [], clear: [] };
	for (const it of lying) {
		LIES[it.what](m, it);
	}
	for (const h of held) {
		add(m, h);
	}
	return m;
};
