import {
	type Affine,
	type El,
	NUM,
	parse,
	times,
	transformOf,
} from "./faceSvg.ts";

// A FACE'S DRAWING MADE A PICTURE WITHOUT A PAGE. Only the page can load an
// SVG as an image: each man's drawings some 9 ms of it on a computer, more on
// a phone, between the game's frames, and a canvas of its own to read them
// back off - as much of the page as painting the whole face flat. What
// faces.js draws with is little of what an SVG can be, though: shapes filled
// one color or a run of two, their outlines, a few laid on as a shade. So a
// light head's (see faceLayers.ts) are painted here instead, in its worker, a
// millisecond or two for all of them (a whole head's, four times as fine, some
// five). (Every drawing of faces.js's, and every one made of them: see
// svgPaint.test.ts.)

// ---- Its outlines: each shape as short straight lines, its own units.
type Lines = {
	// (x, y after x, y; where each run of them begins, and the end of the
	// last; whether each closes.)
	xy: Float64Array;
	at: number[];
	closed: boolean[];
};
// (How far a line may be off the curve it stands for - faces.js units: a
// twentieth of a light head's pixel or so.)
const OFF = 0.18;
const makeLines = () => {
	const xy: number[] = [];
	const at: number[] = [];
	const closed: boolean[] = [];
	return {
		start: (x: number, y: number) => {
			if (at.length > 0 && xy.length / 2 - at.at(-1)! < 2) {
				// (A place moved to and nothing drawn from it.)
				xy.length = at.pop()! * 2;
				closed.pop();
			}
			at.push(xy.length / 2);
			closed.push(false);
			xy.push(x, y);
		},
		to: (x: number, y: number) => {
			xy.push(x, y);
		},
		close: () => {
			if (closed.length > 0) {
				closed[closed.length - 1] = true;
			}
		},
		curve: (
			x0: number,
			y0: number,
			x1: number,
			y1: number,
			x2: number,
			y2: number,
			x3: number,
			y3: number,
		) => {
			// (As many as leave none of it further off than OFF: from how much
			// it bends.)
			const bend = Math.max(
				Math.hypot(x0 - 2 * x1 + x2, y0 - 2 * y1 + y2),
				Math.hypot(x1 - 2 * x2 + x3, y1 - 2 * y2 + y3),
			);
			const n = Math.max(1, Math.ceil(Math.sqrt((0.75 * bend) / OFF)));
			for (let i = 1; i < n; i++) {
				const t = i / n;
				const s = 1 - t;
				const a = s * s * s;
				const b = 3 * s * s * t;
				const c = 3 * s * t * t;
				const d = t * t * t;
				xy.push(
					a * x0 + b * x1 + c * x2 + d * x3,
					a * y0 + b * y1 + c * y2 + d * y3,
				);
			}
			xy.push(x3, y3);
		},
		done: (): Lines => {
			at.push(xy.length / 2);
			return { xy: Float64Array.from(xy), at, closed };
		},
	};
};

const PATH =
	/([AaCcHhLlMmQqSsTtVvZz])|([+-]?(?:\d+\.?\d*|\.\d+)(?:e[+-]?\d+)?)/gi;
const TAKES: Record<string, number> = {
	a: 7,
	c: 6,
	h: 1,
	l: 2,
	m: 2,
	q: 4,
	s: 4,
	t: 2,
	v: 1,
	z: 0,
};
const arc = (
	put: ReturnType<typeof makeLines>,
	x0: number,
	y0: number,
	n: readonly number[],
	x1: number,
	y1: number,
) => {
	let rx = Math.abs(n[0]!);
	let ry = Math.abs(n[1]!);
	if (rx === 0 || ry === 0) {
		put.to(x1, y1);
		return;
	}
	const turn = (n[2]! * Math.PI) / 180;
	const cos = Math.cos(turn);
	const sin = Math.sin(turn);
	const hx = (x0 - x1) / 2;
	const hy = (y0 - y1) / 2;
	const px = cos * hx + sin * hy;
	const py = cos * hy - sin * hx;
	const over = (px / rx) ** 2 + (py / ry) ** 2;
	if (over > 1) {
		rx *= Math.sqrt(over);
		ry *= Math.sqrt(over);
	}
	const q = (rx * py) ** 2 + (ry * px) ** 2;
	const k =
		Math.sqrt(Math.max(0, ((rx * ry) ** 2 - q) / (q || 1))) *
		(n[3] === n[4] ? -1 : 1);
	const cx = (k * rx * py) / ry;
	const cy = (-k * ry * px) / rx;
	const mx = cos * cx - sin * cy + (x0 + x1) / 2;
	const my = sin * cx + cos * cy + (y0 + y1) / 2;
	const from = Math.atan2((py - cy) / ry, (px - cx) / rx);
	let go = Math.atan2((-py - cy) / ry, (-px - cx) / rx) - from;
	if (n[4] && go < 0) {
		go += 2 * Math.PI;
	} else if (!n[4] && go > 0) {
		go -= 2 * Math.PI;
	}
	const steps = stepsRound(Math.max(rx, ry), Math.abs(go));
	for (let i = 1; i < steps; i++) {
		const a = from + (go * i) / steps;
		const ex = rx * Math.cos(a);
		const ey = ry * Math.sin(a);
		put.to(mx + cos * ex - sin * ey, my + sin * ex + cos * ey);
	}
	put.to(x1, y1);
};
// (How many lines so far round so big a circle.)
const stepsRound = (r: number, go: number) =>
	Math.max(2, Math.ceil(go / (2 * Math.acos(Math.max(0, 1 - OFF / r)))));

const pathLines = (d: string): Lines | undefined => {
	const put = makeLines();
	const parts = [...d.matchAll(PATH)];
	let i = 0;
	let how = "";
	let x = 0;
	let y = 0;
	let sx = 0;
	let sy = 0;
	// (The last curve's handle, for one that goes on smoothly from it.)
	let hx = 0;
	let hy = 0;
	let was = "";
	let open = false;
	const n: number[] = [];
	while (i < parts.length) {
		if (parts[i]![1]) {
			how = parts[i]![1]!;
			i += 1;
		} else if (how === "" || how === "z" || how === "Z") {
			return;
		} else if (how === "m" || how === "M") {
			how = how === "m" ? "l" : "L";
		}
		const kind = how.toLowerCase();
		const takes = TAKES[kind]!;
		n.length = 0;
		for (let k = 0; k < takes; k++) {
			let s = parts[i]?.[2];
			if (s === undefined) {
				return;
			}
			// (An arc's two flags may run into what follows them.)
			if (kind === "a" && (k === 3 || k === 4) && s.length > 1) {
				const [, a, rest] = /^([01])(.*)$/.exec(s) ?? [];
				if (a === undefined) {
					return;
				}
				parts[i] = Object.assign([rest!, undefined, rest!], {
					index: 0,
				}) as unknown as RegExpExecArray;
				s = a;
			} else {
				i += 1;
			}
			n.push(Number(s));
		}
		const by = how === kind ? 1 : 0;
		const ox = x * by;
		const oy = y * by;
		if (kind !== "m" && kind !== "z" && !open) {
			put.start(x, y);
			open = true;
		}
		switch (kind) {
			case "m":
				x = n[0]! + ox;
				y = n[1]! + oy;
				sx = x;
				sy = y;
				put.start(x, y);
				open = true;
				break;
			case "l":
				x = n[0]! + ox;
				y = n[1]! + oy;
				put.to(x, y);
				break;
			case "h":
				x = n[0]! + ox;
				put.to(x, y);
				break;
			case "v":
				y = n[0]! + oy;
				put.to(x, y);
				break;
			case "z":
				put.close();
				x = sx;
				y = sy;
				open = false;
				break;
			case "a": {
				const x1 = n[5]! + ox;
				const y1 = n[6]! + oy;
				arc(put, x, y, n, x1, y1);
				x = x1;
				y = y1;
				break;
			}
			case "c":
			case "s": {
				const from = kind === "c" ? 2 : 0;
				const smooth = was === "c" || was === "s";
				const ax = kind === "c" ? n[0]! + ox : smooth ? 2 * x - hx : x;
				const ay = kind === "c" ? n[1]! + oy : smooth ? 2 * y - hy : y;
				hx = n[from]! + ox;
				hy = n[from + 1]! + oy;
				const x1 = n[from + 2]! + ox;
				const y1 = n[from + 3]! + oy;
				put.curve(x, y, ax, ay, hx, hy, x1, y1);
				x = x1;
				y = y1;
				break;
			}
			default: {
				// (One handle: as the curve of two it is.)
				const smooth = was === "q" || was === "t";
				hx = kind === "q" ? n[0]! + ox : smooth ? 2 * x - hx : x;
				hy = kind === "q" ? n[1]! + oy : smooth ? 2 * y - hy : y;
				const x1 = n[takes - 2]! + ox;
				const y1 = n[takes - 1]! + oy;
				put.curve(
					x,
					y,
					x + ((hx - x) * 2) / 3,
					y + ((hy - y) * 2) / 3,
					x1 + ((hx - x1) * 2) / 3,
					y1 + ((hy - y1) * 2) / 3,
					x1,
					y1,
				);
				x = x1;
				y = y1;
			}
		}
		was = kind;
	}
	return put.done();
};
// (Each path's lines worked out once: the same shapes in every face.)
const kept = new Map<string, Lines | undefined>();
const linesOf = (d: string) => {
	let got = kept.get(d);
	if (!got && !kept.has(d)) {
		got = pathLines(d);
		kept.set(d, got);
	}
	return got;
};
const num = (el: El, k: string) =>
	Number.parseFloat(el.attrs.get(k) ?? "0") || 0;
const shapeLines = (el: El): Lines | undefined => {
	if (el.tag === "path") {
		return linesOf(el.attrs.get("d") ?? "");
	}
	const put = makeLines();
	if (el.tag === "rect") {
		const x = num(el, "x");
		const y = num(el, "y");
		const w = num(el, "width");
		const h = num(el, "height");
		put.start(x, y);
		put.to(x + w, y);
		put.to(x + w, y + h);
		put.to(x, y + h);
	} else {
		const rx = num(el, el.tag === "circle" ? "r" : "rx");
		const ry = num(el, el.tag === "circle" ? "r" : "ry");
		const steps = stepsRound(Math.max(rx, ry, OFF), 2 * Math.PI);
		for (let i = 0; i < steps; i++) {
			const a = (2 * Math.PI * i) / steps;
			(i === 0 ? put.start : put.to)(
				num(el, "cx") + rx * Math.cos(a),
				num(el, "cy") + ry * Math.sin(a),
			);
		}
	}
	put.close();
	return put.done();
};

// ---- Its colors: red, green, blue, 0 - 1, and how much of it.
type Color = readonly [number, number, number, number];
const NAMED: Record<string, Color> = {
	black: [0, 0, 0, 1],
	white: [1, 1, 1, 1],
	transparent: [0, 0, 0, 0],
};
const colors = new Map<string, Color>();
const readColor = (s: string): Color | undefined => {
	const hex = /^#([\da-f]{3,4}|[\da-f]{6}|[\da-f]{8})$/i.exec(s)?.[1];
	if (hex) {
		const wide = hex.length > 4 ? 2 : 1;
		const at = (i: number) => {
			const p = hex.slice(i * wide, i * wide + wide);
			return p === "" ? 1 : Number.parseInt(wide === 1 ? p + p : p, 16) / 255;
		};
		return [at(0), at(1), at(2), at(3)];
	}
	const rgb = /^rgba?\(([^)]*)\)$/i.exec(s)?.[1];
	if (rgb && !rgb.includes("%")) {
		const n = (rgb.match(NUM) ?? []).map(Number);
		if (n.length === 3 || n.length === 4) {
			return [n[0]! / 255, n[1]! / 255, n[2]! / 255, n[3] ?? 1];
		}
	}
	return NAMED[s.toLowerCase()];
};
// (A color written some other way - by its name, say, in a face somebody made
// by hand: as the browser reads it - or not one at all: black, as it draws it.)
const asCanvas = (s: string): string => {
	const pen =
		typeof OffscreenCanvas === "undefined"
			? null
			: new OffscreenCanvas(1, 1).getContext("2d");
	if (!pen) {
		return "";
	}
	pen.fillStyle = s;
	return String(pen.fillStyle);
};
const unknown = (what: string) =>
	new Error(`a drawing with something not known in it: ${what}`);
const colorOf = (s: string): Color => {
	let c = colors.get(s);
	if (!c) {
		c = readColor(s) ?? readColor(asCanvas(s)) ?? NAMED.black!;
		colors.set(s, c);
	}
	return c;
};

// ---- How it is painted, handed down from what it is in.
type Pen = {
	fill: string;
	stroke: string;
	wide: number;
	join: string;
	cap: string;
	miter: number;
	evenOdd: boolean;
	fillMuch: number;
	strokeMuch: number;
};
const PEN: Pen = {
	fill: "#000",
	stroke: "none",
	wide: 1,
	join: "miter",
	cap: "butt",
	miter: 4,
	evenOdd: false,
	fillMuch: 1,
	strokeMuch: 1,
};
// (Its attributes, and those in its style: over them.)
const styled = (el: El) => {
	const style = el.attrs.get("style");
	if (!style) {
		return el.attrs;
	}
	const all = new Map(el.attrs);
	for (const one of style.split(";")) {
		const at = one.indexOf(":");
		if (at > 0) {
			all.set(one.slice(0, at).trim(), one.slice(at + 1).trim());
		}
	}
	return all;
};
const penOf = (pen: Pen, a: Map<string, string>): Pen => {
	const f = (k: string, or: number) => {
		const v = Number.parseFloat(a.get(k) ?? "");
		return Number.isFinite(v) ? v : or;
	};
	return {
		fill: a.get("fill") ?? pen.fill,
		stroke: a.get("stroke") ?? pen.stroke,
		wide: f("stroke-width", pen.wide),
		join: a.get("stroke-linejoin") ?? pen.join,
		cap: a.get("stroke-linecap") ?? pen.cap,
		miter: f("stroke-miterlimit", pen.miter),
		evenOdd:
			(a.get("fill-rule") ?? (pen.evenOdd ? "evenodd" : "")) === "evenodd",
		fillMuch: f("fill-opacity", pen.fillMuch),
		strokeMuch: f("stroke-opacity", pen.strokeMuch),
	};
};

// ---- The picture: each pixel's color as much as there is of it.
type Sheet = {
	px: Float32Array;
	// (What of it is painted: rows and columns, from, up to.)
	x0: number;
	y0: number;
	x1: number;
	y1: number;
};

export const svgPainter = (w: number, h: number) => {
	// (How much further each pixel is into a shape than the one to its left:
	// each edge's own share of it - summed along a row, how much of each is
	// covered.)
	const wide = w + 2;
	const edge = new Float32Array(wide * h);
	let ex0 = w;
	let ey0 = h;
	let ex1 = 0;
	let ey1 = 0;
	const sheets: Sheet[] = [];
	const free: Sheet[] = [];
	const sheet = (): Sheet => {
		const s = free.pop() ?? {
			px: new Float32Array(w * h * 4),
			x0: 0,
			y0: 0,
			x1: 0,
			y1: 0,
		};
		s.x0 = w;
		s.y0 = h;
		s.x1 = 0;
		s.y1 = 0;
		return s;
	};
	const letGo = (s: Sheet) => {
		for (let y = s.y0; y < s.y1; y++) {
			s.px.fill(0, (y * w + s.x0) * 4, (y * w + s.x1) * 4);
		}
		free.push(s);
	};
	const line = (ax: number, ay: number, bx: number, by: number) => {
		if (ay === by) {
			return;
		}
		const dir = ay < by ? 1 : -1;
		const x0 = dir > 0 ? ax : bx;
		const y0 = dir > 0 ? ay : by;
		const x1 = dir > 0 ? bx : ax;
		const y1 = dir > 0 ? by : ay;
		if (y1 <= 0 || y0 >= h) {
			return;
		}
		const slope = (x1 - x0) / (y1 - y0);
		const from = Math.max(0, Math.floor(y0));
		const to = Math.min(h, Math.ceil(y1));
		let x = y0 < 0 ? x0 - y0 * slope : x0;
		ey0 = Math.min(ey0, from);
		ey1 = Math.max(ey1, to);
		for (let y = from; y < to; y++) {
			const dy = Math.min(y + 1, y1) - Math.max(y, y0);
			const next = x + slope * dy;
			const d = dy * dir;
			let l = Math.min(x, next);
			let r = Math.max(x, next);
			x = next;
			// (Off either side of the picture: at its edge.)
			l = l < 0 ? 0 : l > w ? w : l;
			r = r < 0 ? 0 : r > w ? w : r;
			const li = Math.floor(l);
			const ri = Math.ceil(r);
			ex0 = Math.min(ex0, li);
			ex1 = Math.max(ex1, ri + 1);
			const o = y * wide + li;
			if (ri <= li + 1) {
				const m = d * ((l + r) / 2 - li);
				edge[o] = edge[o]! + d - m;
				edge[o + 1] = edge[o + 1]! + m;
			} else {
				const s = 1 / (r - l);
				const lf = l - li;
				const rf = r - ri + 1;
				const a0 = 0.5 * s * (1 - lf) * (1 - lf);
				const am = 0.5 * s * rf * rf;
				edge[o] = edge[o]! + d * a0;
				if (ri === li + 2) {
					edge[o + 1] = edge[o + 1]! + d * (1 - a0 - am);
				} else {
					const a1 = s * (1.5 - lf);
					edge[o + 1] = edge[o + 1]! + d * (a1 - a0);
					for (let i = 2; i < ri - li - 1; i++) {
						edge[o + i] = edge[o + i]! + d * s;
					}
					const a2 = a1 + (ri - li - 3) * s;
					edge[o + ri - li - 1] = edge[o + ri - li - 1]! + d * (1 - a2 - am);
				}
				edge[o + ri - li] = edge[o + ri - li]! + d * am;
			}
		}
	};
	const fill = (L: Lines, m: Affine) => {
		const { xy, at } = L;
		for (let r = 0; r + 1 < at.length; r++) {
			const from = at[r]!;
			const to = at[r + 1]!;
			const lx = xy[to * 2 - 2]!;
			const ly = xy[to * 2 - 1]!;
			let px = m[0] * lx + m[2] * ly + m[4];
			let py = m[1] * lx + m[3] * ly + m[5];
			for (let i = from; i < to; i++) {
				const x = xy[i * 2]!;
				const y = xy[i * 2 + 1]!;
				const qx = m[0] * x + m[2] * y + m[4];
				const qy = m[1] * x + m[3] * y + m[5];
				line(px, py, qx, qy);
				px = qx;
				py = qy;
			}
		}
	};
	// (One piece of an outline, the same way round as all the rest of them:
	// where two lie over each other there is no more of it than one.)
	const Q = new Float64Array(16);
	const piece = (n: number, m: Affine) => {
		let area = 0;
		for (let i = 0; i < n; i++) {
			const x = Q[i * 2]!;
			const y = Q[i * 2 + 1]!;
			Q[i * 2] = m[0] * x + m[2] * y + m[4];
			Q[i * 2 + 1] = m[1] * x + m[3] * y + m[5];
		}
		for (let i = 0; i < n; i++) {
			const j = (i + 1) % n;
			area += Q[i * 2]! * Q[j * 2 + 1]! - Q[j * 2]! * Q[i * 2 + 1]!;
		}
		for (let i = 0; i < n; i++) {
			const j = (i + 1) % n;
			if (area > 0) {
				line(Q[i * 2]!, Q[i * 2 + 1]!, Q[j * 2]!, Q[j * 2 + 1]!);
			} else {
				line(Q[j * 2]!, Q[j * 2 + 1]!, Q[i * 2]!, Q[i * 2 + 1]!);
			}
		}
	};
	const quad = (
		ax: number,
		ay: number,
		bx: number,
		by: number,
		cx: number,
		cy: number,
		dx: number,
		dy: number,
	) => {
		Q[0] = ax;
		Q[1] = ay;
		Q[2] = bx;
		Q[3] = by;
		Q[4] = cx;
		Q[5] = cy;
		Q[6] = dx;
		Q[7] = dy;
	};
	const outline = (L: Lines, pen: Pen, m: Affine) => {
		const r = pen.wide / 2;
		const { xy, at, closed } = L;
		const xs: number[] = [];
		const ys: number[] = [];
		for (let run = 0; run + 1 < at.length; run++) {
			xs.length = 0;
			ys.length = 0;
			for (let i = at[run]!; i < at[run + 1]!; i++) {
				const x = xy[i * 2]!;
				const y = xy[i * 2 + 1]!;
				if (
					xs.length === 0 ||
					Math.abs(x - xs.at(-1)!) + Math.abs(y - ys.at(-1)!) > 1e-4
				) {
					xs.push(x);
					ys.push(y);
				}
			}
			const shut = closed[run]!;
			if (
				shut &&
				xs.length > 1 &&
				Math.abs(xs[0]! - xs.at(-1)!) + Math.abs(ys[0]! - ys.at(-1)!) <= 1e-4
			) {
				xs.pop();
				ys.pop();
			}
			const n = xs.length;
			if (n < 2) {
				continue;
			}
			const legs = shut ? n : n - 1;
			let wasX = 0;
			let wasY = 0;
			// (From the leg into where a closed one starts, its first corner.)
			for (let i = shut ? -1 : 0; i < legs; i++) {
				const a = (i + n) % n;
				const b = (a + 1) % n;
				const x = xs[a]!;
				const y = ys[a]!;
				let dx = xs[b]! - x;
				let dy = ys[b]! - y;
				const l = Math.hypot(dx, dy);
				dx /= l;
				dy /= l;
				if (i >= 0) {
					const cap = !shut && pen.cap !== "butt";
					const s = cap && pen.cap === "square" ? r : 0;
					const x0 = x - (i === 0 ? dx * s : 0);
					const y0 = y - (i === 0 ? dy * s : 0);
					const x1 = xs[b]! + (i === legs - 1 ? dx * s : 0);
					const y1 = ys[b]! + (i === legs - 1 ? dy * s : 0);
					quad(
						x0 - dy * r,
						y0 + dx * r,
						x1 - dy * r,
						y1 + dx * r,
						x1 + dy * r,
						y1 - dx * r,
						x0 + dy * r,
						y0 - dx * r,
					);
					piece(4, m);
					if (cap && s === 0) {
						if (i === 0) {
							half(x, y, -dx, -dy, r, m);
						}
						if (i === legs - 1) {
							half(xs[b]!, ys[b]!, dx, dy, r, m);
						}
					}
					if (i > 0 || shut) {
						// (The corner, on the outside of it.)
						const turn = wasX * dy - wasY * dx;
						const with0 = wasX * dx + wasY * dy;
						const o = turn > 0 ? -r : r;
						const ax = x - wasY * o;
						const ay = y + wasX * o;
						const bx = x - dy * o;
						const by = y + dx * o;
						if (Math.abs(turn) > 1e-3 || with0 < 0) {
							const mid = Math.sqrt(Math.max(0, (1 + with0) / 2));
							if (pen.join === "round" && with0 < 0.9) {
								fan(x, y, ax, ay, bx, by, r, m);
							} else if (
								pen.join !== "bevel" &&
								mid > 1e-3 &&
								(pen.join === "round" || 1 / mid <= pen.miter)
							) {
								const k = 1 / (2 * mid * mid);
								quad(
									x,
									y,
									ax,
									ay,
									x + (ax + bx - 2 * x) * k,
									y + (ay + by - 2 * y) * k,
									bx,
									by,
								);
								piece(4, m);
							} else {
								quad(x, y, ax, ay, bx, by, 0, 0);
								piece(3, m);
							}
						}
					}
				}
				wasX = dx;
				wasY = dy;
			}
		}
	};
	// (Round from a to b, about x, y.)
	const fan = (
		x: number,
		y: number,
		ax: number,
		ay: number,
		bx: number,
		by: number,
		r: number,
		m: Affine,
	) => {
		const from = Math.atan2(ay - y, ax - x);
		let go = Math.atan2(by - y, bx - x) - from;
		go += go > Math.PI ? -2 * Math.PI : go < -Math.PI ? 2 * Math.PI : 0;
		const n = Math.min(6, stepsRound(Math.max(r, OFF), Math.abs(go)));
		Q[0] = x;
		Q[1] = y;
		for (let i = 0; i <= n; i++) {
			const a = from + (go * i) / n;
			Q[i * 2 + 2] = x + r * Math.cos(a);
			Q[i * 2 + 3] = y + r * Math.sin(a);
		}
		piece(n + 2, m);
	};
	const half = (
		x: number,
		y: number,
		dx: number,
		dy: number,
		r: number,
		m: Affine,
	) => {
		fan(x, y, x - dy * r, y + dx * r, x + dx * r, y + dy * r, r, m);
		fan(x, y, x + dx * r, y + dy * r, x + dy * r, y - dx * r, r, m);
	};
	// WHAT IS COVERED PAINTED, one color or a run of two; laid over what is
	// there, or as a shade on it.
	type Run = {
		// (How far along it a pixel is: by its x, its y, and from.)
		by: readonly [number, number, number];
		stops: { at: number; c: Color }[];
	};
	const paint = (
		s: Sheet,
		c: Color | Run,
		much: number,
		evenOdd: boolean,
		shade: boolean,
	) => {
		const x0 = Math.max(0, ex0);
		const x1 = Math.min(w, ex1);
		const run = "stops" in c ? c : undefined;
		const own = run ? undefined : (c as Color);
		let [r, g, b, a] = own ?? [0, 0, 0, 0];
		a *= much;
		const { px } = s;
		for (let y = ey0; y < ey1; y++) {
			let sum = 0;
			for (let x = x0; x < x1; x++) {
				const e = y * wide + x;
				sum += edge[e]!;
				let k = sum < 0 ? -sum : sum;
				if (evenOdd) {
					k %= 2;
					k = k > 1 ? 2 - k : k;
				} else if (k > 1) {
					k = 1;
				}
				if (k < 0.002) {
					continue;
				}
				if (run) {
					const t = run.by[0] * (x + 0.5) + run.by[1] * (y + 0.5) + run.by[2];
					const [p, q] = run.stops as [
						(typeof run.stops)[0],
						(typeof run.stops)[0],
					];
					const f = Math.max(0, Math.min(1, (t - p.at) / (q.at - p.at || 1)));
					const pa = p.c[3] * (1 - f);
					const qa = q.c[3] * f;
					a = pa + qa;
					// (Mixed as they are, not by how much there is of each.)
					r = p.c[0] + (q.c[0] - p.c[0]) * f;
					g = p.c[1] + (q.c[1] - p.c[1]) * f;
					b = p.c[2] + (q.c[2] - p.c[2]) * f;
					a *= much;
				}
				const al = a * k;
				const o = (y * w + x) * 4;
				const left = 1 - al;
				if (shade) {
					const ab = px[o + 3]!;
					const bare = al * (1 - ab);
					px[o] = r * (bare + al * px[o]!) + px[o]! * left;
					px[o + 1] = g * (bare + al * px[o + 1]!) + px[o + 1]! * left;
					px[o + 2] = b * (bare + al * px[o + 2]!) + px[o + 2]! * left;
				} else {
					px[o] = r * al + px[o]! * left;
					px[o + 1] = g * al + px[o + 1]! * left;
					px[o + 2] = b * al + px[o + 2]! * left;
				}
				px[o + 3] = al + px[o + 3]! * left;
			}
			edge.fill(
				0,
				y * wide + Math.max(0, ex0),
				y * wide + Math.min(wide, ex1 + 1),
			);
		}
		s.x0 = Math.min(s.x0, x0);
		s.x1 = Math.max(s.x1, x1);
		s.y0 = Math.min(s.y0, ey0);
		s.y1 = Math.max(s.y1, ey1);
		ex0 = w;
		ey0 = h;
		ex1 = 0;
		ey1 = 0;
	};
	// (Soft: three plain means in a row, as browsers do it.)
	const blur = (s: Sheet, sigma: number) => {
		const d = Math.floor(sigma * ((3 * Math.sqrt(2 * Math.PI)) / 4) + 0.5);
		if (d < 2 || s.x1 <= s.x0) {
			return;
		}
		const lead = d >> 1;
		const x0 = Math.max(0, s.x0 - 2 * d);
		const x1 = Math.min(w, s.x1 + 2 * d);
		const y0 = Math.max(0, s.y0 - 2 * d);
		const y1 = Math.min(h, s.y1 + 2 * d);
		const row = new Float32Array(Math.max(w, h));
		const pass = (from: number, n: number, step: number, back: number) => {
			let sum = 0;
			for (let i = 0; i < n; i++) {
				row[i] = s.px[from + i * step]!;
			}
			for (let i = -back; i < d - back; i++) {
				sum += i >= 0 && i < n ? row[i]! : 0;
			}
			for (let i = 0; i < n; i++) {
				s.px[from + i * step] = sum / d;
				const out = i - back;
				const into = i + d - back;
				sum += (into < n ? row[into]! : 0) - (out >= 0 ? row[out]! : 0);
			}
		};
		for (let k = 0; k < 4; k++) {
			for (const back of d % 2 === 1
				? [lead, lead, lead]
				: [lead, lead - 1, lead]) {
				for (let y = y0; y < y1; y++) {
					pass((y * w + x0) * 4 + k, x1 - x0, 4, back);
				}
				for (let x = x0; x < x1; x++) {
					pass((y0 * w + x) * 4 + k, y1 - y0, w * 4, back);
				}
			}
		}
		s.x0 = x0;
		s.x1 = x1;
		s.y0 = y0;
		s.y1 = y1;
	};
	const lay = (
		to: Sheet,
		s: Sheet,
		much: number,
		shade: boolean,
		// (Only so much of it as this one is light.)
		mask: Sheet | undefined,
	) => {
		const a = to.px;
		const b = s.px;
		for (let y = s.y0; y < s.y1; y++) {
			for (let x = s.x0; x < s.x1; x++) {
				const o = (y * w + x) * 4;
				if (b[o + 3]! <= 0) {
					continue;
				}
				let k = much;
				if (mask) {
					const p = mask.px;
					k *= 0.2126 * p[o]! + 0.7152 * p[o + 1]! + 0.0722 * p[o + 2]!;
				}
				const al = b[o + 3]! * k;
				const ab = a[o + 3]!;
				for (let i = 0; i < 3; i++) {
					const c = b[o + i]! * k;
					const under = a[o + i]!;
					a[o + i] = shade
						? c * (1 - ab) + under * (1 - al) + c * under
						: c + under * (1 - al);
				}
				a[o + 3] = al + ab * (1 - al);
			}
		}
		to.x0 = Math.min(to.x0, s.x0);
		to.x1 = Math.max(to.x1, s.x1);
		to.y0 = Math.min(to.y0, s.y0);
		to.y1 = Math.max(to.y1, s.y1);
	};

	// (What a drawing names: its color runs, its masks, what makes it soft.)
	type Names = Map<string, El>;
	const named = (n: El, into: Names) => {
		const id = n.attrs.get("id");
		if (id) {
			into.set(id, n);
		}
		for (const k of n.kids) {
			if (typeof k !== "string") {
				named(k, into);
			}
		}
	};
	const refOf = (s: string | undefined, all: Names) => {
		const id = s && /^url\(["']?#([^)"']+)["']?\)$/.exec(s)?.[1];
		return id ? all.get(id) : undefined;
	};
	const runOf = (g: El, m: Affine): Run => {
		if (
			g.tag !== "linearGradient" ||
			g.attrs.get("gradientUnits") !== "userSpaceOnUse"
		) {
			throw unknown(g.tag);
		}
		const n = times(m, transformOf(g.attrs.get("gradientTransform")));
		const x1 = num(g, "x1");
		const y1 = num(g, "y1");
		const dx = num(g, "x2") - x1;
		const dy = num(g, "y2") - y1;
		const det = n[0] * n[3] - n[1] * n[2];
		const dd = dx * dx + dy * dy;
		if (!det || !dd) {
			throw unknown("a run of no length");
		}
		// (A pixel back to the drawing's units, then along it.)
		const ux = dx / dd;
		const uy = dy / dd;
		const px = (n[3] * ux - n[1] * uy) / det;
		const py = (n[0] * uy - n[2] * ux) / det;
		const stops = g.kids.flatMap((k) => {
			if (typeof k === "string" || k.tag !== "stop") {
				return [];
			}
			const a = styled(k);
			const c = colorOf(a.get("stop-color") ?? "#000");
			const o = a.get("offset") ?? "0";
			const much = Number(a.get("stop-opacity") ?? "1");
			return [
				{
					at: Number.parseFloat(o) / (o.endsWith("%") ? 100 : 1),
					c: [c[0], c[1], c[2], c[3] * much] as const,
				},
			];
		});
		if (stops.length !== 2) {
			throw unknown("a run of more than two colors");
		}
		return {
			by: [px, py, -(px * n[4] + py * n[5]) - (x1 * ux + y1 * uy)],
			stops,
		};
	};

	const draw = (el: El, pen: Pen, m: Affine, all: Names) => {
		if (el.tag === "defs" || el.tag === "title" || el.tag === "desc") {
			return;
		}
		const a = styled(el);
		if (a.get("display") === "none") {
			return;
		}
		if (a.has("clip-path")) {
			throw unknown("clip-path");
		}
		const own = penOf(pen, a);
		const t = el.attrs.get("transform");
		const at = t ? times(m, transformOf(t)) : m;
		const much = Number(a.get("opacity") ?? "1");
		const mix = a.get("mix-blend-mode") ?? "normal";
		if (mix !== "normal" && mix !== "multiply") {
			throw unknown(mix);
		}
		const shade = mix === "multiply";
		const soft = refOf(a.get("filter"), all);
		const mask = refOf(a.get("mask"), all);
		if ((a.has("filter") && !soft) || (a.has("mask") && !mask)) {
			throw unknown("a filter or a mask not there");
		}
		if (el.tag === "g" || el.tag === "svg") {
			const alone = !!soft || !!mask || shade || much < 1;
			if (alone) {
				sheets.push(sheet());
			}
			for (const k of el.kids) {
				if (typeof k !== "string") {
					draw(k, own, at, all);
				}
			}
			if (alone) {
				const s = sheets.pop()!;
				finish(s, much, shade, soft, mask, at, all);
			}
			return;
		}
		if (!["path", "circle", "ellipse", "rect"].includes(el.tag)) {
			throw unknown(el.tag);
		}
		const L = shapeLines(el);
		if (!L) {
			throw unknown(el.attrs.get("d") ?? el.tag);
		}
		const dash = a.get("stroke-dasharray");
		const filled = own.fill !== "none" && own.fillMuch > 0;
		const lined = own.stroke !== "none" && own.strokeMuch > 0 && own.wide > 0;
		if (lined && dash && dash !== "none") {
			throw unknown("dashes");
		}
		// (Both of them, and not solid: as one, then so much of it.)
		const alone = !!soft || !!mask || ((shade || much < 1) && filled && lined);
		if (alone) {
			sheets.push(sheet());
		}
		const to = sheets.at(-1)!;
		const k = alone ? 1 : much;
		const how = shade && !alone;
		if (filled) {
			const ref = refOf(own.fill, all);
			const c = ref ? runOf(ref, at) : colorOf(own.fill);
			fill(L, at);
			paint(to, c, k * own.fillMuch, own.evenOdd, how);
		}
		if (lined) {
			const c = colorOf(own.stroke);
			outline(L, own, at);
			paint(to, c, k * own.strokeMuch, false, how);
		}
		if (alone) {
			finish(sheets.pop()!, much, shade, soft, mask, at, all);
		}
	};
	const finish = (
		s: Sheet,
		much: number,
		shade: boolean,
		soft: El | undefined,
		mask: El | undefined,
		m: Affine,
		all: Names,
	) => {
		if (soft) {
			const how = soft.kids.filter((k): k is El => typeof k !== "string");
			if (how.length !== 1 || how[0]!.tag !== "feGaussianBlur") {
				throw unknown(how[0]?.tag ?? "a filter of nothing");
			}
			blur(
				s,
				num(how[0]!, "stdDeviation") *
					Math.sqrt(Math.abs(m[0] * m[3] - m[1] * m[2])),
			);
		}
		let light: Sheet | undefined;
		if (mask) {
			light = sheet();
			sheets.push(light);
			for (const k of mask.kids) {
				if (typeof k !== "string") {
					draw(k, PEN, m, all);
				}
			}
			sheets.pop();
		}
		lay(sheets.at(-1)!, s, much, shade, light);
		letGo(s);
		if (light) {
			letGo(light);
		}
	};

	// ITS PIXELS, as a page's canvas gives them back (RGBA).
	return (svg: string): Uint8ClampedArray<ArrayBuffer> => {
		const top = parse(svg).find(
			(n): n is El => typeof n !== "string" && n.tag === "svg",
		);
		const box = (top?.attrs.get("viewBox")?.match(NUM) ?? []).map(Number);
		if (!top || box.length !== 4) {
			throw unknown("no drawing");
		}
		const all: Names = new Map();
		named(top, all);
		const s = sheet();
		sheets.push(s);
		const k = Math.min(w / box[2]!, h / box[3]!);
		const out = new Uint8ClampedArray(w * h * 4);
		try {
			draw(top, PEN, [k, 0, 0, k, -box[0]! * k, -box[1]! * k], all);
			for (let y = s.y0; y < s.y1; y++) {
				for (let x = s.x0; x < s.x1; x++) {
					const o = (y * w + x) * 4;
					const a = s.px[o + 3]!;
					if (a > 0) {
						out[o] = (s.px[o]! / a) * 255;
						out[o + 1] = (s.px[o + 1]! / a) * 255;
						out[o + 2] = (s.px[o + 2]! / a) * 255;
						out[o + 3] = a * 255;
					}
				}
			}
		} finally {
			// (Clean for the next, whatever happened.)
			edge.fill(0, ey0 * wide, ey1 * wide);
			ex0 = w;
			ey0 = h;
			ex1 = 0;
			ey1 = 0;
			for (const left of sheets) {
				letGo(left);
			}
			sheets.length = 0;
		}
		return out;
	};
};
