// THE BUILDING STOOD STILL: the stands, everybody in them, the table, the
// benches and the front rows as ONE PICTURE, on a device whose owner has its 3D
// set low (see quality.ts `arena`).
//
// Drawn as it is, a building is tens of thousands of seats and people, each in
// front of the next, its light, its boards, its front rows, worked out again
// sixty times a second - and hardly looked at. So here it is drawn once, as any
// other device draws it: from over center court, all the way round, a quarter
// turn at a time, into one picture (see stillTaker.ts). All it was made from is
// let go of. From then on the picture is what is there - laid on a plain shape
// of the building (a few thousand triangles: how far off its seats are, each way
// round), each point of it showing what was seen that way from over center court.
// So from any camera the stands are where they are, as high as they are, and the
// near things go by faster than the far ones. One look at a picture for each
// pixel, nothing behind anything else: next to nothing for the card.
//
// Twice over: everybody sat, and everybody up - each spot of the crowd shown
// from the one or the other as the crowd is.

import type { Bowl } from "../bowlData.ts";
import type { Camera } from "../camera.ts";
import { COURT_H, COURT_W, type Pt3 } from "../geometry.ts";
import { type Prog, attrib, buffer, compile } from "./gl.ts";

// WHERE IT IS SEEN FROM (feet): each quarter turn of it - the right end, the near
// side, the left end, the far side - from a place of its own, over the floor's
// far edge from it and, but for the near side's, on the side of the floor the TV
// camera is: the nearer to how that sees it, the less anybody in it leans. As
// high as sees over the table and the front rows to what is behind them - lower
// under a low ceiling, and never as high as that.
export type StillView = {
	at: Pt3;
	// How far to the left and to the right it goes, and how far down and up (feet, a
	// foot out): as far as what is in it.
	from: number;
	to: number;
	down: number;
	up: number;
};
export const STILL_TURNS = 4;
// (Each one's picture, pixels.)
export const STILL_W = 768;
export const STILL_H = 576;
const UNDER_CEILING = 6;
const MID_HIGH = 27;
const HIGH = 33;
// (How far back from the middle, along the court and across it.)
const BACK = { along: 20, across: 37 };
// (How far up each goes, at least: feet, a foot out.)
const LEAST_UP = 0.7;
const EDGES = 0.01;

// (Which way each looks, and which way its picture's right is.)
const turnOf = (k: number) => {
	const a = (k * Math.PI) / 2;
	const x = Math.round(Math.cos(a));
	const y = Math.round(Math.sin(a));
	return { x, y, rx: -y, ry: x };
};

// The camera one of them is taken with, `w` pixels across - or a part of it, the
// `part`th of `parts` across.
export const stillCamera = (
	views: readonly StillView[],
	turn: number,
	w: number,
	part = 0,
	parts = 1,
): Camera => {
	const { x, y, rx, ry } = turnOf(turn);
	const { at, from, to, down, up } = views[turn]!;
	const f = w / (to - from);
	return {
		pos: at,
		right: { x: rx, y: ry, z: 0 },
		up: { x: 0, y: 0, z: 1 },
		fwd: { x, y, z: 0 },
		f,
		cx: -from * f - (part * w) / parts,
		cy: f * up,
		viewW: w / parts,
		viewH: f * (down + up),
		upright: false,
	};
};

// Where on the whole picture a point is, in one of its turns: across, up and what
// to divide both by (so it goes straight across a triangle).
export const stillAt = (
	views: readonly StillView[],
	turn: number,
	p: Pt3,
): readonly [number, number, number] => {
	const { x, y, rx, ry } = turnOf(turn);
	const { at, from, to, down, up } = views[turn]!;
	const dx = p.x - at.x;
	const dy = p.y - at.y;
	const q = dx * x + dy * y;
	const s = dx * rx + dy * ry;
	return [
		(turn * q + (s - from * q) / (to - from)) / STILL_TURNS,
		(p.z - at.z + down * q) / (down + up),
		q,
	];
};

// THE SHAPE OF THE BUILDING, off its seats: how far off they are each way round
// and each way up from the eye - under the first of them a wall down to the
// floor, and the floor in from there; over the last of them a wall on up.
export type StillShape = {
	// (What each of its pictures is taken from.)
	views: StillView[];
	// Seven numbers a point: where it is, where on the picture (stillAt), and
	// which stand it is in (0 the sides', 1 the left end's, 2 the right end's).
	points: Float32Array;
	index: Uint16Array;
	// How many of the index are not the near side's (those last), and how many in
	// all are the building's.
	far: number;
	stands: number;
	y1: number;
	// What stands on the floor in front of it, each a wall as high as those at it:
	// where in the index, and the side of it that shows (the eye's): x, y out
	// from it and how far out it is.
	walls: { at: number; n: number; nx: number; ny: number; d: number }[];
};
const NUMBERS = 7;
// (So many ways round in a turn, so many up.)
const ROUND = 24;
const RISES = 14;
// (A man sat is seen this far over his seat; a few of them stand nearer than the
// rest at a rail: not those.)
const SAT = 2;
const NEAREST = 0.25;
// (Where there are no seats at all, that way round: this far off.)
const NO_SEATS = 110;
// (Nothing of it nearer the court than this, past its lines.)
const EDGE = 4;
// (Over its last seats a wall, this far up from the middle: feet, a foot out.)
const WALL_UP = 0.8;
// The floor the seats begin at the edge of is laid over it as far as here
// (feet in from the first row).
const FLOOR_IN = 14;
// What stands on the floor (see geometry.ts, arena.ts): the table and the
// benches, the rows behind each basket, the row along the near side.
const WALLS = [
	{ from: [-12.5, -7.4], to: [106.5, -7.4], high: 5.4 },
	{ from: [103.6, -12], to: [103.6, 62], high: 4.8 },
	{ from: [106.5, 57.5], to: [-12.5, 57.5], high: 4.8 },
	{ from: [-9.6, 62], to: [-9.6, -12], high: 4.8 },
] as const;

const median = (xs: number[], share = 0.5) => {
	const s = xs.toSorted((a, b) => a - b);
	return s[Math.min(s.length - 1, Math.floor(s.length * share))]!;
};

export const stillShape = (
	bowl: Pick<Bowl, "seat" | "seats" | "unit" | "anchors">,
	ceiling: number,
): StillShape => {
	const { seat, seats, unit } = bowl;
	// (The near side's first seats: some of them rolled out in front of where the
	// building's own begin.)
	let { y1 } = bowl.anchors;
	for (let i = 0; i < seats; i++) {
		const x = seat[i * 4]! * unit;
		const y = seat[i * 4 + 1]! * unit;
		if (x > 0 && x < COURT_W && y > COURT_H) {
			y1 = Math.min(y1, y);
		}
	}
	// (The middle of it all: the shape goes round it.)
	const eye = {
		x: COURT_W / 2,
		y: COURT_H / 2,
		z: Math.min(MID_HIGH, ceiling - UNDER_CEILING),
	};
	const all = ROUND * STILL_TURNS;
	// Each way round's seats: how far off, how far up (a foot out).
	const ways: { r: number; up: number }[][] = Array.from(
		{ length: all },
		() => [],
	);
	for (let i = 0; i < seats; i++) {
		const dx = seat[i * 4]! * unit - eye.x;
		const dy = seat[i * 4 + 1]! * unit - eye.y;
		const r = Math.hypot(dx, dy);
		const round = (Math.atan2(dy, dx) / (2 * Math.PI)) * all + ROUND / 2;
		ways[((Math.round(round) % all) + all) % all]!.push({
			r,
			up: (seat[i * 4 + 2]! * unit + SAT - eye.z) / r,
		});
	}
	// How far off it is each way up, that way round.
	const profile = (way: { r: number; up: number }[]) => {
		if (way.length < 3) {
			return undefined;
		}
		const ups = way.map((s) => s.up);
		const low = Math.min(...ups);
		const high = Math.max(...ups);
		const step = Math.max((high - low) / (RISES - 1), 1e-3);
		const at = Array.from({ length: RISES }, (_, k) => {
			const up = low + k * step;
			const there = way.filter((s) => Math.abs(s.up - up) <= step * 0.6);
			return there.length > 0
				? median(
						there.map((s) => s.r),
						NEAREST,
					)
				: undefined;
		});
		// (Between two decks: from the one to the other.)
		const known = at.flatMap((r, k) => (r === undefined ? [] : [k]));
		return Array.from({ length: RISES }, (_, k) => {
			const b = known.find((j) => j >= k) ?? known.at(-1)!;
			const a = known.findLast((j) => j <= k) ?? b;
			const share = a === b ? 0 : (k - a) / (b - a);
			return {
				up: low + k * step,
				r: at[a]! + (at[b]! - at[a]!) * share,
			};
		});
	};
	// (Each as so many times as far as the floor's edge is that way: the corners of
	// a building go out as the floor's do.)
	const edge = Array.from({ length: all }, (_, i) => {
		const a = ((i - ROUND / 2) / all) * 2 * Math.PI;
		return Math.min(
			(COURT_W / 2 + EDGE) / Math.max(Math.abs(Math.cos(a)), 1e-6),
			(COURT_H / 2 + EDGE) / Math.max(Math.abs(Math.sin(a)), 1e-6),
		);
	});
	const found = ways.map((way, i) =>
		profile(way)?.map(({ up, r }) => ({ up, r: r / edge[i]! })),
	);
	const filled = found.map((own, i) => {
		for (let d = 0; d <= all / 2; d++) {
			const one =
				d === 0 ? own : (found[(i + d) % all] ?? found[(i - d + all) % all]);
			if (one) {
				return one;
			}
		}
		return Array.from({ length: RISES }, (_, k) => ({
			up: -0.2 + 0.03 * k,
			r: NO_SEATS / edge[i]!,
		}));
	});
	// (A stair, a way in, a few seats on their own: as those on either side of it.)
	const shape = filled.map((own, i) =>
		own.map((_, k) => {
			const by = [-2, -1, 0, 1, 2].map((d) => filled[(i + d + all) % all]![k]!);
			return {
				up: median(by.map((p) => p.up)),
				r: Math.max(1, median(by.map((p) => p.r))) * edge[i]!,
			};
		}),
	);

	const put: { turn: number; p: Pt3; stand: number; floor: boolean }[] = [];
	const add = (turn: number, p: Pt3, stand: number, floor = false) =>
		put.push({ turn, p, stand, floor }) - 1;
	const farIndex: number[] = [];
	const nearIndex: number[] = [];
	for (let turn = 0; turn < STILL_TURNS; turn++) {
		const stand = turn === 0 ? 2 : turn === 2 ? 1 : 0;
		let last: { ids: number[]; near: boolean } | undefined;
		for (let c = 0; c <= ROUND; c++) {
			const a = ((turn - 0.5 + c / ROUND) * Math.PI) / 2;
			const x = Math.cos(a);
			const y = Math.sin(a);
			const way = shape[(turn * ROUND + c) % all]!;
			const on = (r: number, z: number, floor = false) =>
				add(turn, { x: eye.x + x * r, y: eye.y + y * r, z }, stand, floor);
			const first = way[0]!.r;
			const top = way.at(-1)!.r;
			const ids = [
				on(Math.max(first - FLOOR_IN, 1), 0, true),
				on(first, 0),
				...way.map(({ r, up }) => on(r, Math.max(0, eye.z + up * r))),
				on(top, eye.z + WALL_UP * top),
			];
			// (The near side's: as far back as its first seat, or along the court on
			// that side of it.)
			const over = eye.x + x * first;
			const back = eye.y + y * first;
			const near =
				back > y1 - 0.5 || (back > COURT_H && over > -2 && over < COURT_W + 2);
			if (last) {
				const into = near || last.near ? nearIndex : farIndex;
				for (let k = 0; k + 1 < ids.length; k++) {
					const [p, q, r, s] = [
						last.ids[k]!,
						ids[k]!,
						ids[k + 1]!,
						last.ids[k + 1]!,
					];
					into.push(p, q, r, p, r, s);
				}
			}
			last = { ids, near };
		}
	}
	const index = [...farIndex, ...nearIndex];
	const stands = index.length;
	// The walls, each in as many pieces as it is in turns.
	const walls = WALLS.map(({ from, to, high }) => {
		const at = index.length;
		const [x0, y0] = from;
		const dx = to[0] - x0;
		const dy = to[1] - y0;
		// (Where it goes from one turn to the next: as far across from the eye as
		// it is along.)
		const cuts = [1, -1]
			.map(
				(s) => -(y0 - eye.y - s * (x0 - eye.x)) / (dy - s * dx || Number.NaN),
			)
			.filter((t) => t > 0 && t < 1);
		const ts = [0, ...cuts.toSorted((a, b) => a - b), 1];
		for (let k = 0; k + 1 < ts.length; k++) {
			const mid = (ts[k]! + ts[k + 1]!) / 2;
			const mx = x0 + dx * mid - eye.x;
			const my = y0 + dy * mid - eye.y;
			const turn =
				Math.abs(mx) > Math.abs(my) ? (mx > 0 ? 0 : 2) : my > 0 ? 1 : 3;
			const [a, b, c, d] = (
				[
					[ts[k]!, 0],
					[ts[k + 1]!, 0],
					[ts[k + 1]!, high],
					[ts[k]!, high],
				] as const
			).map(([t, z]) => add(turn, { x: x0 + dx * t, y: y0 + dy * t, z }, -1));
			index.push(a!, b!, c!, a!, c!, d!);
		}
		// (Out from it toward the eye.)
		const long = Math.hypot(dx, dy);
		let nx = -dy / long;
		let ny = dx / long;
		if ((eye.x - x0) * nx + (eye.y - y0) * ny < 0) {
			nx = -nx;
			ny = -ny;
		}
		return { at, n: index.length - at, nx, ny, d: x0 * nx + y0 * ny };
	});
	// Where each picture is taken from; and as wide as what is in it.
	const near = Math.min(y1, eye.y + BACK.across);
	const z = Math.min(HIGH, ceiling - UNDER_CEILING);
	const views = [
		{ x: eye.x - BACK.along, y: near, z },
		{ x: eye.x, y: 0, z },
		{ x: eye.x + BACK.along, y: near, z },
		{ x: eye.x, y: near, z },
	].map((at, turn): StillView => {
		const { x, y, rx, ry } = turnOf(turn);
		let from = Infinity;
		let to = -Infinity;
		let down = 0;
		for (const { turn: its, p, floor } of put) {
			if (its === turn) {
				const dx = p.x - at.x;
				const dy = p.y - at.y;
				const out = dx * x + dy * y;
				const side = (dx * rx + dy * ry) / out;
				from = Math.min(from, side - EDGES);
				to = Math.max(to, side + EDGES);
				// (Not down to the floor in front of it: that is there itself.)
				if (!floor) {
					down = Math.max(down, (at.z - p.z) / out + EDGES);
				}
			}
		}
		// (And no lower than sees up to its last rows.)
		const wider = Math.max(
			0,
			(((down + LEAST_UP) * STILL_W) / STILL_H - (to - from)) / 2,
		);
		from -= wider;
		to += wider;
		return {
			at,
			from,
			to,
			down,
			up: ((to - from) * STILL_H) / STILL_W - down,
		};
	});
	return {
		views,
		points: new Float32Array(
			put.flatMap(({ turn, p, stand }) => [
				p.x,
				p.y,
				p.z,
				...stillAt(views, turn, p),
				stand,
			]),
		),
		index: new Uint16Array(index),
		far: farIndex.length,
		stands,
		y1,
		walls,
	};
};

const VERT = `#version 300 es
in vec3 aPos;
in vec3 aAt;
in float aStand;
uniform mat4 uM;
uniform vec3 uUp;
out vec3 vAt;
flat out float vUp;
void main() {
	gl_Position = uM * vec4(aPos, 1.0);
	vAt = aAt;
	vUp = aStand < -0.5 ? 0.0 : aStand < 0.5 ? uUp.x : aStand < 1.5 ? uUp.y : uUp.z;
}`;
// (Which of the two pictures each spot of the crowd is from: a spot about as big
// as a man in the lower seats, up or not by a number of its own.)
const SPOT = [7, 9] as const;
const FRAG = `#version 300 es
precision highp float;
precision mediump sampler2DArray;
in vec3 vAt;
flat in float vUp;
uniform sampler2DArray uStill;
uniform float uLit;
out vec4 o;
float ownOf(vec2 c) {
	vec3 p = fract(vec3(c.xyx) * 0.1031);
	p += dot(p, p.yzx + 33.33);
	return fract((p.x + p.y) * p.z);
}
void main() {
	vec2 at = vAt.xy / vAt.z;
	float up = 0.0;
	if (vUp > 0.0) {
		vec2 spot = floor(at * vec2(${(STILL_W * STILL_TURNS) / SPOT[0]}, ${STILL_H / SPOT[1]}));
		up = step(ownOf(spot), vUp);
	}
	o = vec4(texture(uStill, vec3(at, up)).rgb * uLit, 1.0);
}`;

export type Still = {
	gl: WebGL2RenderingContext;
	tex: WebGLTexture;
	prog: Prog;
	vao: WebGLVertexArrayObject;
	shape: Pick<StillShape, "far" | "stands" | "y1" | "walls">;
	// When it was done: it comes up out of the dark from then.
	at: number;
	drop: () => void;
};
// Room for it on the card: its picture still to be taken.
export const stillOnto = (
	gl: WebGL2RenderingContext,
	shape: StillShape,
): Still | undefined => {
	const prog = compile(gl, VERT, FRAG);
	const tex = gl.createTexture();
	const vao = gl.createVertexArray();
	if (!prog || !tex || !vao) {
		return undefined;
	}
	gl.activeTexture(gl.TEXTURE0);
	gl.bindTexture(gl.TEXTURE_2D_ARRAY, tex);
	gl.texStorage3D(
		gl.TEXTURE_2D_ARRAY,
		1,
		gl.RGB565,
		STILL_W * STILL_TURNS,
		STILL_H,
		2,
	);
	for (const [k, v] of [
		[gl.TEXTURE_MIN_FILTER, gl.LINEAR],
		[gl.TEXTURE_MAG_FILTER, gl.LINEAR],
		[gl.TEXTURE_WRAP_S, gl.REPEAT],
		[gl.TEXTURE_WRAP_T, gl.CLAMP_TO_EDGE],
	] as const) {
		gl.texParameteri(gl.TEXTURE_2D_ARRAY, k, v);
	}
	gl.bindTexture(gl.TEXTURE_2D_ARRAY, null);
	gl.bindVertexArray(vao);
	const points = buffer(gl, shape.points);
	attrib(gl, prog, "aPos", points, 3, NUMBERS * 4, 0);
	attrib(gl, prog, "aAt", points, 3, NUMBERS * 4, 12);
	attrib(gl, prog, "aStand", points, 1, NUMBERS * 4, 24);
	const index = buffer(gl, shape.index, gl.ELEMENT_ARRAY_BUFFER);
	gl.bindVertexArray(null);
	const { far, stands, y1, walls } = shape;
	return {
		gl,
		tex,
		prog,
		vao,
		shape: { far, stands, y1, walls },
		at: Infinity,
		drop: () => {
			gl.deleteTexture(tex);
			gl.deleteVertexArray(vao);
			gl.deleteBuffer(points);
			gl.deleteBuffer(index);
			gl.deleteProgram(prog.p);
		},
	};
};

export type StillLook = {
	// How many of those in the stands are up (0 to 1): the sides', the left
	// end's, the right end's.
	up: readonly [number, number, number];
	// How far up out of the dark it is.
	lit: number;
};
const stillOn = (still: Still, m: Float32Array, look: StillLook) => {
	const { gl, prog } = still;
	gl.useProgram(prog.p);
	gl.uniformMatrix4fv(prog.u("uM"), false, m);
	gl.uniform3fv(prog.u("uUp"), look.up);
	gl.uniform1f(prog.u("uLit"), look.lit);
	gl.uniform1i(prog.u("uStill"), 0);
	gl.activeTexture(gl.TEXTURE0);
	gl.bindTexture(gl.TEXTURE_2D_ARRAY, still.tex);
	gl.bindVertexArray(still.vao);
	gl.disable(gl.BLEND);
	gl.disable(gl.CULL_FACE);
	gl.enable(gl.DEPTH_TEST);
	gl.depthFunc(gl.LEQUAL);
	gl.depthMask(true);
};
const stillOff = ({ gl }: Still) => {
	gl.bindVertexArray(null);
	gl.bindTexture(gl.TEXTURE_2D_ARRAY, null);
};
// THE BUILDING, laid down first (`near`: the near side of it too - see bowlGl.ts
// nearShown).
export const stillDraw = (
	still: Still,
	m: Float32Array,
	look: StillLook,
	near: boolean,
) => {
	const { gl, shape } = still;
	stillOn(still, m, look);
	gl.drawElements(
		gl.TRIANGLES,
		near ? shape.stands : shape.far,
		gl.UNSIGNED_SHORT,
		0,
	);
	stillOff(still);
};
// WHAT STANDS ON THE FLOOR IN FRONT OF IT, over the floor: each of them seen from
// the court's side of it.
export const stillFront = (
	still: Still,
	m: Float32Array,
	look: StillLook,
	eye: Pt3,
) => {
	const { gl, shape } = still;
	stillOn(still, m, look);
	for (const { at, n, nx, ny, d } of shape.walls) {
		if (eye.x * nx + eye.y * ny > d) {
			gl.drawElements(gl.TRIANGLES, n, gl.UNSIGNED_SHORT, at * 2);
		}
	}
	stillOff(still);
};
