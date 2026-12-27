import { bodyPoint } from "../court3d/evaluate.ts";
import { type Body, type Limb, skeleton } from "../court3d/poses.ts";
import { CHAIN, chainId, type ChainMan } from "./chains.ts";
import type { FieldMoment } from "./evaluate.ts";
import { MID_Y, type Pt3 } from "./geometry.ts";
import { gridironState } from "./gridiron.ts";
import { CASTS } from "./gridironLights.ts";
import {
	block,
	type C3,
	FLOATS,
	type Mesh,
	pole,
	put,
	rgb1,
	sheet,
} from "./gridironSolids.ts";
import type { FieldPlayerState } from "./sprite.ts";

// THE CHAIN CREW'S POLES (the men, see chains.ts): the two rods, eight feet,
// padded in orange, a bull's-eye on top of each, ten yards of chain between
// them along the turf; and the boxes, on a pole of their own, the down in
// black on both faces. Up in his hands, or laid on the turf by him - lowered
// to it and picked up again, never there from one moment to the next.

export type Stick = {
	who: ChainMan;
	// Its foot, and how far over it is: 0 up, 1 flat on the turf.
	at: Pt3;
	over: number;
};
export type Sticks = { sticks: Stick[]; down: number };

const ORANGE = "#ff6414";
const BLACK = "#16161a";
const STEEL = "#8f9296";
const PAD_R = 0.12;
const SPIKE_R = 0.045;
const SPIKE_FT = 0.4;
// The bull's-eye: its middle so high, so big, so thick; its ring from here to
// here of it.
const EYE = { z: 7.45, r: 0.62, d: 0.16, ring: [0.42, 0.72] } as const;
const ROUND = 20;
// The box: from so high up, so wide, tall and deep; the number on it so wide,
// so tall, its strokes so thick.
const BOX = { z: 5.9, w: 1.25, h: 1.45, d: 0.34 } as const;
const NUM = { w: 0.72, h: 1.08, by: 0.23 } as const;
const OUT = 0.03;
// (Which of its seven strokes make each: across the top, the middle and the
// bottom; up its left side and its right, upper and lower.)
const STROKES: Record<number, string> = {
	1: "bc",
	2: "abged",
	3: "abgcd",
	4: "fgbc",
};
const LINK = { w: 0.1, color: "#b9bbbd", a: 0.8 };
// How far on past his wrist the middle of his hand is (heights).
const PALM = 0.062;
// Where it is laid: so far from where he stands, toward the field.
const LAID = { x: -1, y: 1.5 };

const upright = (st: { move: string; arms?: { move: string } }) =>
	st.move === "holdPole" || st.arms?.move === "holdPole" ? 1 : 0;
// How much of him still has it up in his hands.
const holds = (st: FieldPlayerState): number =>
	st.from
		? upright(st) * (1 - st.from.w) + upright(st.from) * st.from.w
		: upright(st);

// The poles at one moment, in the hands of the men the bodies are of.
export const sticksOf = (
	m: FieldMoment,
	bodyOf: (id: number) => Body | undefined,
): Sticks => {
	const sticks: Stick[] = [];
	for (const who of CHAIN) {
		const st = m.players.find((p) => p.id === chainId(who));
		const body = st && bodyOf(st.id);
		if (!st || !body) {
			continue;
		}
		const as = gridironState(st, body);
		const sk = skeleton(body, as.posed!);
		// (In his palms, on past his wrists.)
		const palm = ({ mid, end }: Limb) => {
			const l = Math.hypot(end.f - mid.f, end.s - mid.s, end.u - mid.u);
			const k = (body.H * PALM) / l;
			return {
				f: end.f + (end.f - mid.f) * k,
				s: end.s + (end.s - mid.s) * k,
			};
		};
		const r = palm(sk.armR);
		const l = palm(sk.armL);
		const held = bodyPoint(as, {
			f: (r.f + l.f) / 2,
			s: (r.s + l.s) / 2,
			u: 0,
		});
		const up = holds(st);
		const on = up * up * (3 - 2 * up);
		const laid = {
			x: st.x + LAID.x,
			y: st.y + (st.y < MID_Y ? LAID.y : -LAID.y),
		};
		sticks.push({
			who,
			at: {
				x: laid.x + (held.x - laid.x) * on,
				y: laid.y + (held.y - laid.y) * on,
				z: 0,
			},
			over: 1 - on,
		});
	}
	return { sticks, down: m.play?.down ?? 1 };
};
export const sticksKey = ({ sticks, down }: Sticks): string =>
	`${down}|${sticks
		.map((s) =>
			[s.who, s.at.x.toFixed(2), s.at.y.toFixed(2), s.over.toFixed(3)].join(),
		)
		.join("|")}`;

const at = (x: number, y: number, z: number): Pt3 => ({ x, y, z });
// The bull's-eye, both faces and its edge.
const eye = (m: Mesh) => {
	const orange = rgb1(ORANGE);
	const black = rgb1(BLACK);
	const [r0, r1] = EYE.ring;
	const bands: [number, number, C3][] = [
		[0, r0, orange],
		[r0, r1, black],
		[r1, 1, orange],
	];
	const on = (k: number, r: number, y: number) => {
		const a = (k / ROUND) * 2 * Math.PI;
		return at(Math.cos(a) * r * EYE.r, y, EYE.z + Math.sin(a) * r * EYE.r);
	};
	for (const way of [1, -1]) {
		const y = (way * EYE.d) / 2;
		for (const [a, b, c] of bands) {
			for (let k = 0; k < ROUND; k++) {
				sheet(
					m,
					[on(k, a, y), on(k, b, y), on(k + 1, b, y), on(k + 1, a, y)],
					at(0, way, 0),
					c,
				);
			}
		}
	}
	for (let k = 0; k < ROUND; k++) {
		const a = ((k + 0.5) / ROUND) * 2 * Math.PI;
		const y = EYE.d / 2;
		sheet(
			m,
			[on(k, 1, -y), on(k + 1, 1, -y), on(k + 1, 1, y), on(k, 1, y)],
			at(Math.cos(a), 0, Math.sin(a)),
			orange,
		);
	}
};
// The down, on both faces of the box, each read from in front of it.
const number = (m: Mesh, down: number) => {
	const { w, h, by } = NUM;
	const mid = BOX.z + BOX.h / 2;
	const x = w / 2;
	const z = h / 2;
	const strokes: Record<string, readonly [number, number, number, number]> = {
		a: [-x, x, z - by, z],
		g: [-x, x, -by / 2, by / 2],
		d: [-x, x, -z, by - z],
		f: [-x, by - x, 0, z],
		b: [x - by, x, 0, z],
		e: [-x, by - x, -z, 0],
		c: [x - by, x, -z, 0],
	};
	// (A one, in the middle of it.)
	const over = down === 1 ? by / 2 - x : 0;
	for (const way of [1, -1]) {
		const y = way * (BOX.d / 2 + OUT);
		for (const s of STROKES[down] ?? "") {
			const [x0, x1, z0, z1] = strokes[s]!;
			const p = (px: number, pz: number) => at(-(px + over) * way, y, mid + pz);
			sheet(
				m,
				[p(x0, z0), p(x1, z0), p(x1, z1), p(x0, z1)],
				at(0, way, 0),
				rgb1(BLACK),
			);
		}
	}
};

// THE DARK IT THROWS on the turf, off each side's lights (see gridironField.ts
// CASTS): so wide along it, wider where the box is on it or the bull's-eye.
const DARK: C3 = [0, 0, 0];
const THROWN = { w: 0.2, a: 0.26, soft: 0.12 } as const;
const thrown = (m: Mesh, foot: Pt3, over: number, box: boolean) => {
	const a = (over * Math.PI) / 2;
	const up = at(0, 0, 1);
	// (Where the light puts what is so far up it.)
	const on = (l: number, way: readonly [number, number]) => ({
		x: foot.x + Math.sin(a) * l + way[0] * Math.cos(a) * l,
		y: foot.y + way[1] * Math.cos(a) * l,
	});
	const strip = (
		way: readonly [number, number],
		l0: number,
		l1: number,
		w: number,
	) => {
		const p = on(l0, way);
		const q = on(l1, way);
		const l = Math.hypot(q.x - p.x, q.y - p.y) || 1;
		const n = { x: -(q.y - p.y) / l, y: (q.x - p.x) / l };
		const first = m.v.length / FLOATS;
		for (const e of [p, q]) {
			for (const [k, dark] of [
				[-w / 2 - THROWN.soft, 0],
				[-w / 2, THROWN.a],
				[w / 2, THROWN.a],
				[w / 2 + THROWN.soft, 0],
			] as const) {
				put(m, at(e.x + n.x * k, e.y + n.y * k, 0.02), up, DARK, dark);
			}
		}
		for (let k = 0; k < 3; k++) {
			const i = first + k;
			m.clear.push(i, i + 1, i + 5, i, i + 5, i + 4);
		}
	};
	const [z0, z1, w] = box
		? [BOX.z, BOX.z + BOX.h, BOX.w * 0.8]
		: [EYE.z - EYE.r * 0.85, EYE.z + EYE.r * 0.85, EYE.r * 1.6];
	for (const way of CASTS.ways) {
		strip(way, 0, z0, THROWN.w);
		strip(way, z0, z1, w);
	}
};

// All of it, one mesh.
export const sticksMesh = ({ sticks, down }: Sticks): Mesh => {
	const m: Mesh = { v: [], solid: [], clear: [] };
	const up = at(0, 0, 1);
	for (const { who, at: foot, over } of sticks) {
		const box = who === "box" || who === "aux";
		thrown(m, foot, over, box);
		const first = m.v.length;
		const top = box ? BOX.z : EYE.z - EYE.r;
		pole(m, at(0, 0, 0), at(0, 0, SPIKE_FT), SPIKE_R, STEEL);
		pole(m, at(0, 0, SPIKE_FT), at(0, 0, top + 0.05), PAD_R, ORANGE);
		if (box) {
			block(
				m,
				[-BOX.w / 2, -BOX.d / 2, BOX.z],
				[BOX.w / 2, BOX.d / 2, BOX.z + BOX.h],
				ORANGE,
			);
			number(m, down);
		} else {
			eye(m);
		}
		// (Over toward the end of the field, and round on itself as it goes, to
		// lie flat; its own thickness off the turf.)
		const a = (over * Math.PI) / 2;
		const c = Math.cos(a);
		const s = Math.sin(a);
		const lift = s * (box ? BOX.d / 2 + OUT : PAD_R);
		for (let i = first; i < m.v.length; i += FLOATS) {
			for (const j of [0, 3]) {
				const x = m.v[i + j]! * c - m.v[i + j + 1]! * s;
				const y = m.v[i + j]! * s + m.v[i + j + 1]! * c;
				const z = m.v[i + j + 2]!;
				const moved = j === 0;
				m.v[i + j] = x * c + z * s + (moved ? foot.x : 0);
				m.v[i + j + 1] = y + (moved ? foot.y : 0);
				m.v[i + j + 2] = -x * s + z * c + (moved ? foot.z + lift : 0);
			}
		}
	}
	const rear = sticks.find((s) => s.who === "rear")?.at;
	const front = sticks.find((s) => s.who === "front")?.at;
	if (rear && front) {
		const x = front.x - rear.x;
		const y = front.y - rear.y;
		const l = Math.hypot(x, y) || 1;
		const n = { x: (-y / l) * (LINK.w / 2), y: (x / l) * (LINK.w / 2) };
		const c = rgb1(LINK.color);
		const i = put(m, at(rear.x + n.x, rear.y + n.y, 0.03), up, c, LINK.a);
		put(m, at(front.x + n.x, front.y + n.y, 0.03), up, c, LINK.a);
		put(m, at(front.x - n.x, front.y - n.y, 0.03), up, c, LINK.a);
		put(m, at(rear.x - n.x, rear.y - n.y, 0.03), up, c, LINK.a);
		m.clear.push(i, i + 1, i + 2, i, i + 2, i + 3);
	}
	return m;
};
