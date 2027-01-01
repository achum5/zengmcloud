import {
	canvasHere,
	type PicCanvas,
	type PicPen,
	makeCanvas,
	pen2d,
} from "../canvases.ts";
import {
	BALL_SQUASH_FLAT,
	BALL_SQUASH_WIDE,
	type BallTaker,
	clockBackPicture,
	type ClockTaker,
	INK,
	paintClockDigits,
	paintHungClock,
} from "../arena.ts";
import { BOWL_FAR, BOWL_NEAR } from "../bowlData.ts";
import {
	type Camera,
	depthOf,
	project,
	type Projected,
	projectTo,
} from "../camera.ts";
import { BALL_R } from "../evaluate.ts";
import {
	ballChannel,
	ballLeather,
	ballTurn,
	floorMirror,
	LIGHT,
	type PrintLevel,
	SHINE,
	surfaceFor,
	viewFrame,
} from "../gameBall.ts";
import type { Pt3 } from "../geometry.ts";
import type { Quat } from "../physics.ts";
import type { PlaneTaker, TexturedPlane } from "../planes.ts";
import type { FrameItem } from "../scene.ts";
import { BALL_GLSL } from "../sculptGl.ts";
import { ballMapOn } from "./ballMap.ts";
import { itemRect } from "./floor.ts";
import { compile, css, type Prog } from "./gl.ts";
import { LOOK } from "./look.ts";
import { ByMaker } from "./turns.ts";

// THE PAGE'S OWN DRAWING, DRAWN BY THE CARD: the baskets, the ball where
// nobody has it, the photographers' flashes, the name under whoever has the
// ball - each drawn by today's code (see scene.ts hoopsAndBalls, overlays)
// onto a pen that stands in for the page's canvas, its shapes kept as the
// card's triangles, the pictures it lays on planes as the card's (each sent
// over once), the ball painted on the card a pixel at a time as the page
// paints it (see gameBall.ts paintBall) - and all of it drawn in that
// order, as far off as each is put among the men. Nothing painted by the
// page and sent over each frame: on a phone, each picture sent over took 2
// ms however small (see floor.ts PageSheet).

// Each point: where on the picture (px), its color (as strong as it is),
// where on its picture.
const STRIDE = 8;
type Tris = {
	kind: "tris";
	// The picture it is laid from (none: its color alone).
	pic: PicCanvas | undefined;
	first: number;
	count: number;
	// How far off (see zOf), and the part of the picture it is kept to.
	z: number;
	clip: readonly [number, number, number, number];
	// Over each pixel once, however its pieces overlap (a line not quite
	// solid, as the page strokes one).
	once: boolean;
	// Added to what is under it (the page's "lighter"): a light.
	add: boolean;
};
type Ball = {
	kind: "ball";
	x: number;
	y: number;
	r: number;
	// How far round the quad reaches, px.
	ext: number;
	ink: number;
	alpha: number;
	squash: readonly [number, number];
	turn: readonly (readonly number[])[];
	mirror: readonly (readonly number[])[];
	// Up (the building's) on the picture.
	up: readonly [number, number, number];
	print: PrintLevel | undefined;
	p0: readonly [number, number, number, number];
	p1: readonly [number, number, number, number];
	z: number;
	clip: readonly [number, number, number, number];
};
type Op = Tris | Ball;
const MAPPED: Projected = { x: 0, y: 0, depth: 0, k: 0 };

// A color laid on as the page's canvas lays a radial gradient: the colors
// out from its middle (only one round a single middle is taken).
class Ramp {
	stops: [number, string][] = [];
	readonly x: number;
	readonly y: number;
	readonly r0: number;
	readonly r1: number;
	constructor(x: number, y: number, r0: number, r1: number) {
		this.x = x;
		this.y = y;
		this.r0 = r0;
		this.r1 = r1;
	}
	addColorStop(at: number, color: string) {
		this.stops.push([at, color]);
	}
	// Where a point of the picture is on the ramp's own.
	uv(x: number, y: number): [number, number] {
		const k = 1 / (2 * this.r1);
		return [0.5 + (x - this.x) * k, 0.5 + (y - this.y) * k];
	}
}
// ... and as it lays a linear one: the colors along a line, the same all
// the way across it.
class Slope {
	stops: [number, string][] = [];
	readonly x0: number;
	readonly y0: number;
	readonly dx: number;
	readonly dy: number;
	constructor(x0: number, y0: number, x1: number, y1: number) {
		this.x0 = x0;
		this.y0 = y0;
		const l2 = (x1 - x0) ** 2 + (y1 - y0) ** 2;
		// (One of no length: its last color everywhere, as the page has it.)
		this.dx = l2 > 1e-12 ? (x1 - x0) / l2 : 0;
		this.dy = l2 > 1e-12 ? (y1 - y0) / l2 : 0;
	}
	addColorStop(at: number, color: string) {
		this.stops.push([at, color]);
	}
	uv(x: number, y: number): [number, number] {
		if (this.dx === 0 && this.dy === 0) {
			return [1, 0.5];
		}
		return [(x - this.x0) * this.dx + (y - this.y0) * this.dy, 0.5];
	}
}
type Grad = Ramp | Slope;
type Style = string | Grad;
const isGrad = (s: Style): s is Grad => s instanceof Ramp || s instanceof Slope;
type LineCap = PicPen["lineCap"];
type LineJoin = PicPen["lineJoin"];
type State = {
	fillStyle: Style;
	strokeStyle: Style;
	lineWidth: number;
	lineCap: LineCap;
	lineJoin: LineJoin;
	globalAlpha: number;
	add: boolean;
	imageSmoothingEnabled: boolean;
};
const fresh = (): State => ({
	fillStyle: "#000",
	strokeStyle: "#000",
	lineWidth: 1,
	lineCap: "butt",
	lineJoin: "miter",
	globalAlpha: 1,
	add: false,
	imageSmoothingEnabled: true,
});
type Sub = { pts: number[]; closed: boolean };
// (A line thinner than this each side of its middle, px, has its ends and
// corners squared off, not rounded: as good as the same, and a few pieces
// where a round one takes a dozen.)
const ROUND_FROM = 2;
// (A line weaker than this goes over each pixel once however its pieces
// overlap, as the page's does; stronger, an overlap shows no more than a
// shade.)
const ONCE_BELOW = 0.85;

// The pen: as much of the page's canvas as these draw with. Anything else
// asked of it is not there - the item drawn on the page's sheet instead
// (see penPut).
export class Pen implements BallTaker, ClockTaker, PlaneTaker {
	data = new Float32Array(4096 * STRIDE);
	n = 0;
	ops: Op[] = [];
	// The item being drawn: how far off, and the part of the picture it is
	// kept to.
	z = 0;
	clip: readonly [number, number, number, number] = [0, 0, 0, 0];
	private state = fresh();
	private saved: State[] = [];
	private path: Sub[] = [];
	// (The path as last filled, and in what - see stroke.)
	private filled: { path: Sub[]; style: Style } | undefined;
	// Drawing on a plane (see clockFace): where each point of it comes out.
	// (Where a place on the clock's face is on the picture: told in MAPPED, read
	// before the next is asked.)
	private map: ((x: number, y: number) => Projected) | undefined;
	// Filled or stroked in a gradient: where each point is on its picture.
	private uvFrom: Grad | undefined;

	get fillStyle() {
		return this.state.fillStyle;
	}
	set fillStyle(v: Style) {
		this.state.fillStyle = v;
	}
	get strokeStyle() {
		return this.state.strokeStyle;
	}
	set strokeStyle(v: Style) {
		this.state.strokeStyle = v;
	}
	get lineWidth() {
		return this.state.lineWidth;
	}
	set lineWidth(v: number) {
		this.state.lineWidth = v;
	}
	get lineCap() {
		return this.state.lineCap;
	}
	set lineCap(v: LineCap) {
		this.state.lineCap = v;
	}
	get lineJoin() {
		return this.state.lineJoin;
	}
	set lineJoin(v: LineJoin) {
		this.state.lineJoin = v;
	}
	get globalAlpha() {
		return this.state.globalAlpha;
	}
	set globalAlpha(v: number) {
		this.state.globalAlpha = v;
	}
	// Laid over what is under it, or added to it (a light): nothing else.
	get globalCompositeOperation(): PicPen["globalCompositeOperation"] {
		return this.state.add ? "lighter" : "source-over";
	}
	set globalCompositeOperation(v: PicPen["globalCompositeOperation"]) {
		if (v !== "lighter" && v !== "source-over") {
			throw new Error(`the pen can't draw "${v}"`);
		}
		this.state.add = v === "lighter";
	}
	// (Pictures drawn smoothed, however they are asked for.)
	get imageSmoothingEnabled() {
		return this.state.imageSmoothingEnabled;
	}
	set imageSmoothingEnabled(v: boolean) {
		this.state.imageSmoothingEnabled = v;
	}

	// Each item afresh, as the page's sheet has each (see floor.ts
	// sheetPaint).
	begin(z: number, clip: readonly [number, number, number, number]) {
		this.z = z;
		this.clip = clip;
		this.state = fresh();
		this.saved = [];
		this.path = [];
		this.filled = undefined;
		this.map = undefined;
		this.uvFrom = undefined;
	}
	save() {
		this.saved.push({ ...this.state });
	}
	restore() {
		const s = this.saved.pop();
		if (s) {
			this.state = s;
		}
	}
	beginPath() {
		this.path = [];
	}
	moveTo(x: number, y: number) {
		if (this.map) {
			({ x, y } = this.map(x, y));
		}
		this.path.push({ pts: [x, y], closed: false });
	}
	lineTo(x: number, y: number) {
		const sub = this.path.at(-1);
		if (!sub || sub.closed) {
			this.moveTo(x, y);
			return;
		}
		if (this.map) {
			({ x, y } = this.map(x, y));
		}
		sub.pts.push(x, y);
	}
	closePath() {
		const sub = this.path.at(-1);
		if (sub && !sub.closed) {
			sub.closed = true;
			this.path.push({ pts: sub.pts.slice(0, 2), closed: false });
		}
	}
	arc(x: number, y: number, r: number, a0: number, a1: number, ccw = false) {
		let sweep = a1 - a0;
		if (!ccw && sweep < 0) {
			sweep = sweep <= -Math.PI * 2 ? Math.PI * 2 : sweep + Math.PI * 2;
		} else if (ccw && sweep > 0) {
			sweep = sweep >= Math.PI * 2 ? -Math.PI * 2 : sweep - Math.PI * 2;
		}
		sweep = Math.max(-Math.PI * 2, Math.min(Math.PI * 2, sweep));
		const n = Math.max(
			8,
			Math.min(64, Math.ceil((Math.abs(sweep) * Math.max(r, 1)) / 2)),
		);
		for (let i = 0; i <= n; i++) {
			const a = a0 + (sweep * i) / n;
			this.lineTo(x + Math.cos(a) * r, y + Math.sin(a) * r);
		}
	}
	createRadialGradient(
		_x0: number,
		_y0: number,
		r0: number,
		x1: number,
		y1: number,
		r1: number,
	) {
		return new Ramp(x1, y1, r0, r1);
	}
	createLinearGradient(x0: number, y0: number, x1: number, y1: number) {
		return new Slope(x0, y0, x1, y1);
	}

	// ---- onto the list ----
	private room(n: number) {
		if ((this.n + n) * STRIDE <= this.data.length) {
			return;
		}
		const more = new Float32Array(
			Math.max(this.data.length * 2, (this.n + n) * STRIDE),
		);
		more.set(this.data.subarray(0, this.n * STRIDE));
		this.data = more;
	}
	private run(pic: PicCanvas | undefined, once: boolean, n: number) {
		this.room(n);
		const last = this.ops.at(-1);
		const add = this.state.add;
		if (
			!once &&
			last?.kind === "tris" &&
			!last.once &&
			last.add === add &&
			last.pic === pic &&
			last.z === this.z &&
			last.clip === this.clip &&
			last.first + last.count === this.n
		) {
			last.count += n;
			return;
		}
		this.ops.push({
			kind: "tris",
			pic,
			first: this.n,
			count: n,
			z: this.z,
			clip: this.clip,
			once,
			add,
		});
	}
	private put(x: number, y: number, c: readonly number[], u = 0, v = 0) {
		if (this.uvFrom) {
			[u, v] = this.uvFrom.uv(x, y);
		}
		const o = this.n * STRIDE;
		const d = this.data;
		d[o] = x;
		d[o + 1] = y;
		d[o + 2] = c[0]!;
		d[o + 3] = c[1]!;
		d[o + 4] = c[2]!;
		d[o + 5] = c[3]!;
		d[o + 6] = u;
		d[o + 7] = v;
		this.n += 1;
	}
	// (Its color as the card takes it: as strong as it is, over what is
	// under it.)
	private colorOf(style: string): [number, number, number, number] {
		const [r, g, b, a0] = css(style);
		const a = a0 * this.state.globalAlpha;
		return [r * a, g * a, b * a, a];
	}

	fill() {
		const style = this.state.fillStyle;
		this.filled = { path: this.path, style };
		const grad = isGrad(style) ? style : undefined;
		const pic = grad ? gradPicture(grad) : undefined;
		const a = this.state.globalAlpha;
		const c = grad ? [a, a, a, a] : this.colorOf(style as string);
		if (c[3]! <= 0) {
			return;
		}
		// (Where on its picture: a gradient's, by where on the picture.)
		this.uvFrom = grad;
		for (const { pts } of this.path) {
			const k = pts.length / 2;
			if (k < 3) {
				continue;
			}
			// (A fan from its first point: what is filled here goes round
			// once - a face, a box, a disc.)
			this.run(pic, false, (k - 2) * 3);
			const x0 = pts[0]!;
			const y0 = pts[1]!;
			for (let i = 1; i < k - 1; i++) {
				this.put(x0, y0, c);
				this.put(pts[i * 2]!, pts[i * 2 + 1]!, c);
				this.put(pts[i * 2 + 2]!, pts[i * 2 + 3]!, c);
			}
		}
		this.uvFrom = undefined;
	}
	fillRect(x: number, y: number, w: number, h: number) {
		const style = this.state.fillStyle;
		if (isGrad(style)) {
			this.beginPath();
			this.moveTo(x, y);
			this.lineTo(x + w, y);
			this.lineTo(x + w, y + h);
			this.lineTo(x, y + h);
			this.closePath();
			this.fill();
			return;
		}
		const c = this.colorOf(style);
		if (c[3] <= 0) {
			return;
		}
		this.run(undefined, false, 6);
		if (this.map) {
			const a = this.map(x, y);
			const ax = a.x;
			const ay = a.y;
			const b = this.map(x + w, y);
			const bx = b.x;
			const by = b.y;
			const e = this.map(x + w, y + h);
			const ex = e.x;
			const ey = e.y;
			const d = this.map(x, y + h);
			this.quad(ax, ay, bx, by, ex, ey, d.x, d.y, c);
		} else {
			this.quad(x, y, x + w, y, x + w, y + h, x, y + h, c);
		}
	}
	private quad(
		ax: number,
		ay: number,
		bx: number,
		by: number,
		cx: number,
		cy: number,
		dx: number,
		dy: number,
		c: readonly number[],
	) {
		this.put(ax, ay, c);
		this.put(bx, by, c);
		this.put(cx, cy, c);
		this.put(ax, ay, c);
		this.put(cx, cy, c);
		this.put(dx, dy, c);
	}
	// A disc, `h` round (px), in so many pieces.
	private disc(
		x: number,
		y: number,
		h: number,
		n: number,
		c: readonly number[],
	) {
		let px = x + h;
		let py = y;
		for (let i = 1; i <= n; i++) {
			const a = (i / n) * Math.PI * 2;
			const qx = x + Math.cos(a) * h;
			const qy = y + Math.sin(a) * h;
			this.put(x, y, c);
			this.put(px, py, c);
			this.put(qx, qy, c);
			px = qx;
			py = qy;
		}
	}
	stroke() {
		const style = this.state.strokeStyle;
		const { lineWidth, lineCap, lineJoin } = this.state;
		// (The page's own color round a face just filled, a pixel wide, so
		// no hairline shows between two faces: the card leaves none.)
		if (
			lineWidth <= 1 &&
			this.filled?.path === this.path &&
			this.filled.style === style
		) {
			return;
		}
		if (lineWidth <= 0) {
			return;
		}
		const grad = isGrad(style) ? style : undefined;
		const pic = grad ? gradPicture(grad) : undefined;
		const a = this.state.globalAlpha;
		const c = grad ? [a, a, a, a] : this.colorOf(style as string);
		if (c[3]! <= 0) {
			return;
		}
		const h = lineWidth / 2;
		// (Thin, its round ends and corners as good as square ones and cut
		// corners - see ROUND_FROM.)
		const round = h >= ROUND_FROM;
		const discN = h < 4 ? 8 : h < 8 ? 12 : 16;
		const capped = lineCap !== "butt";
		const joined = lineJoin !== "bevel" || round;
		const once = c[3]! < ONCE_BELOW;
		this.uvFrom = grad;
		for (const { pts, closed } of this.path) {
			const k = pts.length / 2;
			if (k < 2) {
				continue;
			}
			const segs = closed ? k : k - 1;
			const joins = joined ? (closed ? k : k - 2) : 0;
			const ends = !closed && capped && round ? 2 : 0;
			this.run(pic, once, segs * 6 + (joins + ends) * (round ? discN * 3 : 3));
			const out = !closed && capped && !round;
			for (let i = 0; i < segs; i++) {
				const j = i + 1 === k ? 0 : i + 1;
				let x0 = pts[i * 2]!;
				let y0 = pts[i * 2 + 1]!;
				let x1 = pts[j * 2]!;
				let y1 = pts[j * 2 + 1]!;
				const l = Math.hypot(x1 - x0, y1 - y0);
				const ux = l > 1e-6 ? (x1 - x0) / l : 1;
				const uy = l > 1e-6 ? (y1 - y0) / l : 0;
				// (A square end, as a round one this thin.)
				if (out && i === 0) {
					x0 -= ux * h;
					y0 -= uy * h;
				}
				if (out && i === segs - 1) {
					x1 += ux * h;
					y1 += uy * h;
				}
				const nx = -uy * h;
				const ny = ux * h;
				this.quad(
					x0 + nx,
					y0 + ny,
					x1 + nx,
					y1 + ny,
					x1 - nx,
					y1 - ny,
					x0 - nx,
					y0 - ny,
					c,
				);
			}
			for (let n = 0; n < joins; n++) {
				const i = closed ? n : n + 1;
				const x = pts[i * 2]!;
				const y = pts[i * 2 + 1]!;
				if (round) {
					this.disc(x, y, h, discN, c);
					continue;
				}
				// (The gap on the outside of the corner, filled.)
				const a = (i + k - 1) % k;
				const b = (i + 1) % k;
				let ax = x - pts[a * 2]!;
				let ay = y - pts[a * 2 + 1]!;
				let bx = pts[b * 2]! - x;
				let by = pts[b * 2 + 1]! - y;
				const la = Math.hypot(ax, ay) || 1;
				const lb = Math.hypot(bx, by) || 1;
				ax /= la;
				ay /= la;
				bx /= lb;
				by /= lb;
				const side = ax * by - ay * bx > 0 ? -h : h;
				this.put(x, y, c);
				this.put(x - ay * side, y + ax * side, c);
				this.put(x - by * side, y + bx * side, c);
			}
			if (ends) {
				this.disc(pts[0]!, pts[1]!, h, discN, c);
				this.disc(pts[(k - 1) * 2]!, pts[(k - 1) * 2 + 1]!, h, discN, c);
			}
		}
		this.uvFrom = undefined;
	}

	// A picture (or a part of one) laid on the picture, as the page's
	// drawImage lays it.
	drawImage(
		img: PicCanvas,
		...at:
			| [number, number]
			| [number, number, number, number]
			| [number, number, number, number, number, number, number, number]
	) {
		if (this.map) {
			throw new Error("the pen can't lay a picture on a plane that way");
		}
		const iw = img.width;
		const ih = img.height;
		const [sx, sy, sw, sh, dx, dy, dw, dh] =
			at.length === 8
				? at
				: at.length === 4
					? [0, 0, iw, ih, ...at]
					: [0, 0, iw, ih, at[0], at[1], iw, ih];
		const a = this.state.globalAlpha;
		if (a <= 0.004 || iw <= 0 || ih <= 0 || dw === 0 || dh === 0) {
			return;
		}
		const c = [a, a, a, a];
		const u0 = sx / iw;
		const v0 = sy / ih;
		const u1 = (sx + sw) / iw;
		const v1 = (sy + sh) / ih;
		this.run(img, false, 6);
		this.put(dx, dy, c, u0, v0);
		this.put(dx + dw, dy, c, u1, v0);
		this.put(dx + dw, dy + dh, c, u1, v1);
		this.put(dx, dy, c, u0, v0);
		this.put(dx + dw, dy + dh, c, u1, v1);
		this.put(dx, dy + dh, c, u0, v1);
	}

	// A picture on a plane (see planes.ts drawTexturedPlane): in as many
	// pieces as the page cuts it into, each corner where it comes out on
	// the picture.
	texturedPlane(
		cam: Camera,
		plane: TexturedPlane,
		img: PicCanvas,
		cols: number,
		rows: number,
		alpha: number,
	) {
		const a = alpha * this.state.globalAlpha;
		if (a <= 0.004) {
			return;
		}
		const c = [a, a, a, a];
		const pts: ([number, number] | undefined)[] = [];
		for (let j = 0; j <= rows; j++) {
			for (let i = 0; i <= cols; i++) {
				const u = (i / cols) * plane.w;
				const v = (j / rows) * plane.h;
				const world = {
					x: plane.origin.x + plane.alongX.x * u + plane.alongY.x * v,
					y: plane.origin.y + plane.alongX.y * u + plane.alongY.y * v,
					z: plane.origin.z + plane.alongX.z * u + plane.alongY.z * v,
				};
				if (depthOf(cam, world) > 1) {
					const p = project(cam, world);
					pts.push([p.x, p.y]);
				} else {
					pts.push(undefined);
				}
			}
		}
		for (let j = 0; j < rows; j++) {
			for (let i = 0; i < cols; i++) {
				const corners = [
					[i, j],
					[i + 1, j],
					[i + 1, j + 1],
					[i, j + 1],
				] as const;
				const q = corners.map(([ci, cj]) => pts[cj * (cols + 1) + ci]);
				if (q.some((p) => !p)) {
					continue;
				}
				this.run(img, false, 6);
				for (const k of [0, 1, 2, 0, 2, 3]) {
					const [ci, cj] = corners[k]!;
					this.put(q[k]![0], q[k]![1], c, ci / cols, cj / rows);
				}
			}
		}
	}

	// The shot clock's face (see arena.ts drawShotClock): the face itself,
	// painted once, and its digits on it.
	clockFace(
		cam: Camera,
		plane: TexturedPlane,
		game: string,
		shot: string,
		cased = false,
	) {
		if (canvasHere() && !cased) {
			this.texturedPlane(cam, plane, clockBackPicture(), 1, 1, 1);
		}
		// (Its pixels the plane's own: it is counted as many across as the
		// face is painted - see arena.ts shotClockFace.)
		this.map = (x, y) =>
			projectTo(
				cam,
				plane.origin.x + plane.alongX.x * x + plane.alongY.x * y,
				plane.origin.y + plane.alongX.y * x + plane.alongY.y * y,
				plane.origin.z + plane.alongX.z * x + plane.alongY.z * y,
				MAPPED,
			);
		this.save();
		try {
			const pen = this as unknown as PicPen;
			if (cased) {
				paintHungClock(pen, plane.w, plane.h, game, shot);
			} else {
				paintClockDigits(pen, game, shot);
			}
		} finally {
			this.restore();
			this.map = undefined;
		}
	}

	// The ball (see arena.ts drawBall), painted on the card.
	ball(
		cam: Camera,
		ball: Pt3,
		spin: number,
		mirrored: boolean,
		way: number,
		face: number | undefined,
		squash: number,
		turn?: Quat,
	) {
		const c = project(cam, ball);
		const r = Math.max(1.6, BALL_R * c.k);
		if (
			c.x + r < 0 ||
			c.x - r > cam.viewW ||
			c.y + r < 0 ||
			c.y - r > cam.viewH
		) {
			return;
		}
		const frame = viewFrame(cam);
		const turned = ballTurn(frame, spin, way, face, turn);
		const mirror = mirrored
			? floorMirror(frame)
			: [
					[1, 0, 0],
					[0, 1, 0],
					[0, 0, 1],
				];
		const s = surfaceFor(r);
		const ink = LOOK.edge ? Math.max(1, 0.03 * c.k) * 2 : 0;
		const [R, U, T] = frame;
		const ul = Math.hypot(R[2], U[2], T[2]) || 1;
		const sq = squash > 0.01 ? squash : 0;
		this.ops.push({
			kind: "ball",
			x: c.x,
			y: c.y,
			r,
			ext: r + ink / 2 + 1,
			ink,
			alpha: this.state.globalAlpha,
			squash: [1 + BALL_SQUASH_WIDE * sq, 1 - BALL_SQUASH_FLAT * sq],
			turn: turned,
			mirror,
			up: [R[2] / ul, U[2] / ul, T[2] / ul],
			print: s.level,
			p0: [0, 0, s.level ? s.printK : 0, s.grainK],
			p1: [s.grainA, s.half, s.seamK, s.level ? s.level.n : 0],
			z: this.z,
			clip: this.clip,
		});
	}
}

// (A gradient's colors as a picture, painted once for each: a radial one's
// round its middle, a linear one's along it.)
const ramps = new Map<string, PicCanvas>();
const RAMP_PX = 64;
const SLOPE_PX = 256;
const gradPicture = (grad: Grad): PicCanvas | undefined => {
	if (!canvasHere()) {
		return undefined;
	}
	const ramp = grad instanceof Ramp;
	const key = ramp
		? `r${(grad.r0 / grad.r1).toFixed(3)}|${grad.stops.join(";")}`
		: `s|${grad.stops.join(";")}`;
	let cv = ramps.get(key);
	if (!cv) {
		cv = makeCanvas();
		cv.width = ramp ? RAMP_PX : SLOPE_PX;
		cv.height = ramp ? RAMP_PX : 1;
		const g = pen2d(cv)!;
		const m = RAMP_PX / 2;
		const paint = ramp
			? g.createRadialGradient(m, m, (grad.r0 / grad.r1) * m, m, m, m)
			: g.createLinearGradient(0, 0, SLOPE_PX, 0);
		for (const [at, color] of grad.stops) {
			paint.addColorStop(at, color);
		}
		g.fillStyle = paint;
		g.fillRect(0, 0, cv.width, cv.height);
		// (Kept to so many: a light that fades as it goes is a new one each
		// frame.)
		if (ramps.size > 400) {
			ramps.clear();
		}
		ramps.set(key, cv);
	}
	return cv;
};

// (How far off on the card's depth: as floor.ts itemsDraw has it.)
const A = (BOWL_FAR + BOWL_NEAR) / (BOWL_FAR - BOWL_NEAR);
const B = (-2 * BOWL_FAR * BOWL_NEAR) / (BOWL_FAR - BOWL_NEAR);
const zOf = (depth: number) => A + B / Math.max(BOWL_NEAR, depth);

// This frame's: the list begun again.
export const penBegin = (pen: Pen) => {
	pen.n = 0;
	pen.ops = [];
};
// Each of these the pen can draw, onto its list (kept to the part of the
// picture the page's sheet would have it in); the rest, for the sheet.
export const penPut = (
	pen: Pen,
	cam: Camera,
	items: readonly FrameItem[],
): FrameItem[] => {
	const rest: FrameItem[] = [];
	for (const it of items) {
		if (!it.pen) {
			rest.push(it);
			continue;
		}
		const clip = itemRect(cam, it);
		if (clip[2] <= clip[0] || clip[3] <= clip[1]) {
			continue;
		}
		const n = pen.n;
		const ops = pen.ops.length;
		pen.begin(zOf(it.depth), clip);
		try {
			it.draw(pen as unknown as PicPen);
		} catch {
			// (Something the pen can't: all of it on the sheet instead.)
			pen.n = n;
			pen.ops.length = ops;
			rest.push(it);
		}
	}
	return rest;
};

// ---- on the card ----

const VERT = `#version 300 es
in vec2 aPos;
in vec4 aCol;
in vec2 aUv;
uniform vec2 uSize;
uniform float uZ;
out vec4 vCol;
out vec2 vUv;
void main() {
	gl_Position = vec4(aPos.x / uSize.x * 2.0 - 1.0, 1.0 - aPos.y / uSize.y * 2.0, uZ, 1.0);
	vCol = aCol;
	vUv = aUv;
}`;
const FRAG = `#version 300 es
precision highp float;
in vec4 vCol;
in vec2 vUv;
uniform sampler2D uPic;
out vec4 o;
void main() {
	vec4 c = vCol * texture(uPic, vUv);
	if (c.a < 0.004) {
		discard;
	}
	o = c;
}`;

export const BALL_VERT = `#version 300 es
uniform vec2 uSize;
uniform float uZ;
uniform vec3 uBall;
uniform float uExt;
uniform vec2 uSquash;
out vec2 vPx;
void main() {
	vec2 k = vec2(float(gl_VertexID & 1), float(gl_VertexID >> 1)) * 2.0 - 1.0;
	vec2 pivot = vec2(uBall.x, uBall.y + uBall.z);
	vec2 p = pivot + (uBall.xy + k * uExt - pivot) * uSquash;
	vPx = p;
	gl_Position = vec4(p.x / uSize.x * 2.0 - 1.0, 1.0 - p.y / uSize.y * 2.0, uZ, 1.0);
}`;
const f1 = (x: number) => (Number.isInteger(x) ? `${x}.0` : `${x}`);
const v3 = (c: readonly number[]) => `vec3(${c.map(f1).join(", ")})`;
export const BALL_FRAG = (() => {
	const ink = css(INK);
	return `#version 300 es
precision highp float;
precision highp int;
precision highp sampler2D;
#define HELD0 0
#define HELD1 1
#define BALL_MAP 1
uniform vec4 uP[2];
uniform sampler2D uPrint;
uniform vec3 uBall;
uniform vec2 uSquash;
uniform vec3 uX;
uniform vec3 uY;
uniform vec3 uZr;
uniform vec3 uM0;
uniform vec3 uM1;
uniform vec3 uM2;
// Up (the building's) on the picture: right, up, toward the camera.
uniform vec3 uUp;
uniform float uInk;
uniform float uAlpha;
// Lit as the building's lights light it (see look.ts): 1.
uniform int uReal;
in vec2 vPx;
out vec4 o;
float atan2s(float y, float x) {
	return (x == 0.0 && y == 0.0) ? 0.0 : atan(y, x);
}
${BALL_GLSL}
void main() {
	vec2 pivot = vec2(uBall.x, uBall.y + uBall.z);
	vec2 q = pivot + (vPx - pivot) / uSquash;
	float r = uBall.z;
	float sx = (q.x - uBall.x) / r;
	float sy = (uBall.y - q.y) / r;
	float qq = sx * sx + sy * sy;
	float dist = sqrt(qq);
	float cover = clamp((1.0 - dist) * r + 0.5, 0.0, 1.0);
	// (Its ink round it, under it: half of it shows - in the look of the
	// game with an edge drawn round each man: see look.ts.)
	float inkC = clamp(uInk * 0.5 - abs(dist - 1.0) * r + 0.5, 0.0, 1.0) * step(0.001, uInk);
	vec4 ink = vec4(${v3(ink.slice(0, 3).map((x) => x * ink[3]))}, ${f1(ink[3])}) * inkC;
	if (cover <= 0.0) {
		if (ink.a < 0.004) {
			discard;
		}
		o = ink * uAlpha;
		return;
	}
	vec3 n = qq < 1.0 ? vec3(sx, sy, sqrt(1.0 - qq)) : vec3(sx / dist, sy / dist, 0.0);
	vec3 m = vec3(dot(uM0, n), dot(uM1, n), dot(uM2, n));
	vec3 b = vec3(dot(uX, m), dot(uY, m), dot(uZr, m));
	float pixel = 1.0 / (r * max(0.3, sqrt(n.z)));
	vec3 rgb;
	if (uReal == 1) {
		// (As built in Blender: which way it faces there, back from its
		// frame to the picture's; and as the ball itself sees the camera,
		// in the floor.)
		vec3 nb;
		float leather;
		float pebbled;
		vec3 c = ballLook(b, pixel, 1.0 / r, nb, leather, pebbled);
		vec3 nm = nb.x * uX + nb.y * uY + nb.z * uZr;
		vec3 v = vec3(uM0.z, uM1.z, uM2.z);
		rgb = ballLit(c, nm, v, vec3(1.0, 0.0, 0.0), uUp, leather, pebbled) / 255.0;
	} else {
		vec3 c = ballSurface(b, pixel);
		float lam = max(0.0, dot(m, ${v3(LIGHT)}));
		float k = (0.55 + 0.55 * lam) * (0.8 + 0.2 * n.z);
		float h = max(0.0, dot(m, ${v3(SHINE)}));
		float h2 = h * h;
		float h4 = h2 * h2;
		float shine = h4 * h4 * h4 * 0.22 * 255.0;
		rgb = clamp((c * k + shine * vec3(1.0, 0.92, 0.82)) / 255.0, 0.0, 1.0);
	}
	o = (vec4(rgb * cover, cover) + ink * (1.0 - cover)) * uAlpha;
}`;
})();

export type PenGl = {
	prog: Prog;
	ballProg: Prog;
	vao: WebGLVertexArrayObject;
	none: WebGLVertexArrayObject;
	buf: WebGLBuffer;
	room: number;
	white: WebGLTexture;
	pics: ByMaker<PicCanvas, WebGLTexture>;
	prints: ByMaker<PrintLevel, WebGLTexture>;
	// (The stencil's mark for the next line drawn over each pixel once.)
	ref: number;
};
export const penOnto = (gl: WebGL2RenderingContext): PenGl | undefined => {
	const prog = compile(gl, VERT, FRAG, ["aPos", "aCol", "aUv"]);
	const ballProg = compile(gl, BALL_VERT, BALL_FRAG);
	if (!prog || !ballProg) {
		return undefined;
	}
	gl.bindVertexArray(null);
	const vao = gl.createVertexArray();
	gl.bindVertexArray(vao);
	const room = 4096;
	const buf = gl.createBuffer();
	gl.bindBuffer(gl.ARRAY_BUFFER, buf);
	gl.bufferData(gl.ARRAY_BUFFER, room * STRIDE * 4, gl.DYNAMIC_DRAW);
	for (const [i, size, at] of [
		[0, 2, 0],
		[1, 4, 8],
		[2, 2, 24],
	] as const) {
		gl.enableVertexAttribArray(i);
		gl.vertexAttribPointer(i, size, gl.FLOAT, false, STRIDE * 4, at);
	}
	gl.bindVertexArray(null);
	const none = gl.createVertexArray();
	const white = gl.createTexture();
	gl.bindTexture(gl.TEXTURE_2D, white);
	gl.texImage2D(
		gl.TEXTURE_2D,
		0,
		gl.RGBA,
		1,
		1,
		0,
		gl.RGBA,
		gl.UNSIGNED_BYTE,
		new Uint8Array([255, 255, 255, 255]),
	);
	return {
		prog,
		ballProg,
		vao,
		none,
		buf,
		room,
		white,
		pics: new ByMaker(),
		prints: new ByMaker(),
		ref: 0,
	};
};

// A picture on the card - once, the first time it is wanted.
const picOf = (
	gl: WebGL2RenderingContext,
	pg: PenGl,
	img: PicCanvas,
): WebGLTexture => {
	let t = pg.pics.get(gl, img);
	if (!t) {
		const made = gl.createTexture();
		t = pg.pics.put(gl, img, made, () => gl.deleteTexture(made));
		gl.bindTexture(gl.TEXTURE_2D, t);
		gl.pixelStorei(gl.UNPACK_PREMULTIPLY_ALPHA_WEBGL, true);
		gl.texImage2D(gl.TEXTURE_2D, 0, gl.RGBA, gl.RGBA, gl.UNSIGNED_BYTE, img);
		gl.pixelStorei(gl.UNPACK_PREMULTIPLY_ALPHA_WEBGL, false);
		gl.texParameteri(
			gl.TEXTURE_2D,
			gl.TEXTURE_MIN_FILTER,
			gl.LINEAR_MIPMAP_LINEAR,
		);
		gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_MAG_FILTER, gl.LINEAR);
		gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_WRAP_S, gl.CLAMP_TO_EDGE);
		gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_WRAP_T, gl.CLAMP_TO_EDGE);
		gl.generateMipmap(gl.TEXTURE_2D);
	}
	return t;
};
// The ball's print (see gameBall.ts printLevels), as men.ts has it.
const printOf = (
	gl: WebGL2RenderingContext,
	pg: PenGl,
	print: PrintLevel,
): WebGLTexture => {
	let t = pg.prints.get(gl, print);
	if (!t) {
		const made = gl.createTexture();
		t = pg.prints.put(gl, print, made, () => gl.deleteTexture(made));
		gl.bindTexture(gl.TEXTURE_2D, t);
		gl.texImage2D(
			gl.TEXTURE_2D,
			0,
			gl.RGBA8,
			print.n,
			print.n,
			0,
			gl.RGBA,
			gl.UNSIGNED_BYTE,
			print.rgba,
		);
		gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_MIN_FILTER, gl.NEAREST);
		gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_MAG_FILTER, gl.NEAREST);
	}
	return t;
};

// The list sent over (once a frame, before any of it is drawn).
export const penSend = (gl: WebGL2RenderingContext, pg: PenGl, pen: Pen) => {
	if (pen.n === 0) {
		return;
	}
	gl.bindVertexArray(null);
	gl.bindBuffer(gl.ARRAY_BUFFER, pg.buf);
	if (pen.n > pg.room) {
		pg.room = Math.max(pg.room * 2, pen.n);
		gl.bufferData(gl.ARRAY_BUFFER, pg.room * STRIDE * 4, gl.DYNAMIC_DRAW);
	}
	gl.bufferSubData(gl.ARRAY_BUFFER, 0, pen.data, 0, pen.n * STRIDE);
};

// What is on the list from `from` to `to`, in order, each behind what is
// nearer already drawn - `W` x `H` the card's picture, the camera's own
// `cam.viewW` x `cam.viewH`.
export const penDraw = (
	gl: WebGL2RenderingContext,
	pg: PenGl,
	pen: Pen,
	cam: Camera,
	W: number,
	H: number,
	from = 0,
	to = pen.ops.length,
	// Laid down in order, as the page would, whatever is already drawn: the
	// floor and all at the back of it, under everybody (see scene.ts Venue).
	flat = false,
) => {
	if (from >= to) {
		return;
	}
	const sx = W / cam.viewW;
	const sy = H / cam.viewH;
	gl.enable(gl.BLEND);
	gl.blendFunc(gl.ONE, gl.ONE_MINUS_SRC_ALPHA);
	let added = false;
	gl.enable(gl.DEPTH_TEST);
	gl.depthFunc(flat ? gl.ALWAYS : gl.LEQUAL);
	gl.depthMask(!flat);
	gl.enable(gl.SCISSOR_TEST);
	gl.activeTexture(gl.TEXTURE0);
	// (The stencil afresh, if any line is to go over each pixel once.)
	let stencil = false;
	for (let i = from; i < to; i++) {
		const op = pen.ops[i]!;
		if (op.kind === "tris" && op.once) {
			stencil = true;
		}
	}
	if (stencil) {
		gl.clearStencil(0);
		gl.clear(gl.STENCIL_BUFFER_BIT);
		pg.ref = 0;
		gl.stencilOp(gl.KEEP, gl.KEEP, gl.REPLACE);
	}
	let prog: Prog | undefined;
	let clip: Op["clip"] | undefined;
	let pic: WebGLTexture | undefined;
	for (let i = from; i < to; i++) {
		const op = pen.ops[i]!;
		if (op.clip !== clip) {
			clip = op.clip;
			const [x0, y0, x1, y1] = clip;
			gl.scissor(
				Math.floor(x0 * sx),
				Math.floor(H - y1 * sy),
				Math.ceil((x1 - x0) * sx),
				Math.ceil((y1 - y0) * sy),
			);
		}
		if (op.kind === "tris") {
			if (prog !== pg.prog) {
				prog = pg.prog;
				gl.useProgram(prog.p);
				gl.bindVertexArray(pg.vao);
				gl.uniform2f(prog.u("uSize"), cam.viewW, cam.viewH);
				gl.uniform1i(prog.u("uPic"), 0);
				pic = undefined;
			}
			const t = op.pic ? picOf(gl, pg, op.pic) : pg.white;
			if (t !== pic) {
				gl.bindTexture(gl.TEXTURE_2D, t);
				pic = t;
			}
			gl.uniform1f(prog.u("uZ"), op.z);
			if (op.add !== added) {
				added = op.add;
				gl.blendFunc(gl.ONE, added ? gl.ONE : gl.ONE_MINUS_SRC_ALPHA);
			}
			if (op.once) {
				pg.ref += 1;
				if (pg.ref > 255) {
					gl.clear(gl.STENCIL_BUFFER_BIT);
					pg.ref = 1;
				}
				gl.enable(gl.STENCIL_TEST);
				gl.stencilFunc(gl.NOTEQUAL, pg.ref, 0xff);
			}
			gl.drawArrays(gl.TRIANGLES, op.first, op.count);
			if (op.once) {
				gl.disable(gl.STENCIL_TEST);
			}
			continue;
		}
		const bp = pg.ballProg;
		if (added) {
			added = false;
			gl.blendFunc(gl.ONE, gl.ONE_MINUS_SRC_ALPHA);
		}
		if (prog !== bp) {
			prog = bp;
			gl.useProgram(bp.p);
			gl.bindVertexArray(pg.none);
			gl.uniform2f(bp.u("uSize"), cam.viewW, cam.viewH);
			gl.uniform1i(bp.u("uPrint"), 1);
			gl.uniform1i(bp.u("uBallMap"), 2);
			gl.uniform1i(bp.u("uReal"), LOOK.light ? 1 : 0);
			// (The ball as built in Blender - till it is on the card, its
			// channels worked out as it is drawn.)
			gl.activeTexture(gl.TEXTURE2);
			const map = ballMapOn(gl);
			gl.bindTexture(gl.TEXTURE_CUBE_MAP, map.tex);
			const leather = ballLeather();
			gl.uniform4f(
				bp.u("uBallLeather"),
				leather[0],
				leather[1],
				leather[2],
				map.ready ? 1 : 0,
			);
			const channel = ballChannel();
			gl.uniform3f(bp.u("uBallChannel"), channel[0], channel[1], channel[2]);
		}
		gl.activeTexture(gl.TEXTURE1);
		gl.bindTexture(
			gl.TEXTURE_2D,
			op.print ? printOf(gl, pg, op.print) : pg.white,
		);
		gl.activeTexture(gl.TEXTURE0);
		gl.uniform1f(bp.u("uZ"), op.z);
		gl.uniform3f(bp.u("uBall"), op.x, op.y, op.r);
		gl.uniform1f(bp.u("uExt"), op.ext);
		gl.uniform2f(bp.u("uSquash"), op.squash[0], op.squash[1]);
		for (const [name, row] of [
			["uX", op.turn[0]!],
			["uY", op.turn[1]!],
			["uZr", op.turn[2]!],
			["uM0", op.mirror[0]!],
			["uM1", op.mirror[1]!],
			["uM2", op.mirror[2]!],
		] as const) {
			gl.uniform3f(bp.u(name), row[0]!, row[1]!, row[2]!);
		}
		gl.uniform3f(bp.u("uUp"), op.up[0], op.up[1], op.up[2]);
		gl.uniform4fv(bp.u("uP"), [...op.p0, ...op.p1]);
		gl.uniform1f(bp.u("uInk"), op.ink);
		gl.uniform1f(bp.u("uAlpha"), op.alpha);
		gl.drawArrays(gl.TRIANGLE_STRIP, 0, 4);
	}
	gl.disable(gl.SCISSOR_TEST);
	gl.disable(gl.BLEND);
	gl.blendFunc(gl.ONE, gl.ONE_MINUS_SRC_ALPHA);
	gl.depthFunc(gl.LEQUAL);
	gl.depthMask(true);
	gl.bindVertexArray(null);
};
