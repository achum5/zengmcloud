import type { Camera } from "../camera.ts";
import { bodyPoint, type PlayerState, poseOf } from "../evaluate.ts";
import type { Look } from "../figure.ts";
import type { Pt3 } from "../geometry.ts";
import { coarseHere } from "../here.ts";
import { type Body, skeleton } from "../poses.ts";
import { compileSoon, type ProgSoon } from "./gl.ts";

// MEN FAR OFF, EACH A PICTURE OF HIMSELF. A football sideline is a hundred men
// and more: every one of them posed, bent and painted each frame would be four
// games' worth of work for men a finger tall. So a man small on the screen is
// drawn as the engine draws any other - his own body, uniform, number, helmet,
// head, in the light he stands in, from right where the camera is - once, onto
// a place of his own on one sheet, and that is stood up where he is, frame
// after frame, till he is at something else, has turned, or the camera has gone
// round him: then he is drawn again. A few are, each frame, those longest
// overdue and biggest first; the rest cost two faces each.
//
// Nobody can tell: it IS him, as many pixels as he has on the screen. Closer
// than his picture is sharp he is himself (`near`), the biggest first, so many
// at most.
//
// (The people in a building's seats are made otherwise - see bowlFans.ts,
// courtsidePeople.ts, baked in Blender, a few of them worn by everybody. These
// are the game's own men.)

// ONE OF THEM: where he is now, as the page has him every frame - and `st`, how
// he holds himself, worked out only when he is to be drawn.
export type FarMan = {
	pid: number;
	x: number;
	y: number;
	z: number;
	yaw: number;
	// As high as the top of him, stood or sat (feet over where he is).
	tall: number;
	// What he is at: as long as it is the same his picture is of it, good for so
	// long (ms of the game's; Infinity, holding still).
	at: string;
	good: number;
	// Those his own picture could be taken for, till he has one (his team's
	// players sat down, say: after a cut, for a frame or three).
	like: string;
	body: Body;
	look: Look;
	st: () => PlayerState;
};

// THE SHEET: rows of small places down it, enough for everybody on both
// sidelines, and at its foot two rows of places twice as big each way, for the
// biggest of them.
type Sheet = {
	size: number;
	w: number;
	h: number;
	// So many men made ready a frame between all there are - those on the floor,
	// and of these the near ones and those drawn anew: as many of the last as
	// are left over, and never fewer than `least`.
	men: number;
	least: number;
};
const PHONE: Sheet = { size: 1024, w: 64, h: 85, men: 28, least: 2 };
const COMPUTER: Sheet = { size: 2048, w: 128, h: 170, men: 56, least: 6 };
export const sheetHere = (): Sheet => (coarseHere() ? PHONE : COMPUTER);
const ACROSS = 16;
const SMALL = ACROSS * 8;
const BIG = (ACROSS / 2) * 2;
const PLACES = SMALL + BIG;
type Rect = { x: number; y: number; w: number; h: number };
export const placeAt = ({ w, h }: Sheet, place: number): Rect => {
	const big = place >= SMALL;
	const k = big ? place - SMALL : place;
	const across = big ? ACROSS / 2 : ACROSS;
	const by = big ? 2 : 1;
	return {
		x: (k % across) * w * by,
		y: Math.floor(k / across) * h * by + (big ? 8 * h : 0),
		w: w * by,
		h: h * by,
	};
};
// (A big one for him from this much bigger than a small one holds on, till he
// is this much of it.)
const BIG_FROM = 1.15;
const BIG_TILL = 0.85;

// Drawn so many times as big across as he is kept, and smoothed down - on a
// strip of its own, so many small places across and two down: a frame's worth.
export const FAR_FINER = 2;
const STRIP = 8;
class Strip {
	private col = 0;
	private half = -1;
	// (Where on it the next is drawn - in small places; none left, undefined.)
	put(big: boolean): readonly [number, number] | undefined {
		if (!big && this.half >= 0) {
			const at = [this.half, 1] as const;
			this.half = -1;
			return at;
		}
		if (this.col + (big ? 2 : 1) > STRIP) {
			return undefined;
		}
		const at = [this.col, 0] as const;
		this.col += big ? 2 : 1;
		if (!big) {
			this.half = at[0];
		}
		return at;
	}
}
// (Clear of the edges of his place, px.)
const EDGE = 1;
// A little finer than he is on the screen: laid down between its pixels.
const SHARP = 1.25;
// Himself from this much bigger than his place can hold him on - and back to a
// picture only once he is this much of that.
const NEAR_FROM = 1.2;
const NEAR_HOLD = 0.88;
// What of him there is round his joints (feet): his helmet, his shoulder
// pads, his shoes, a hand and what is in it.
const ROUND_HIM = 0.72;
// Due again: the camera round him, or he turned, by this much (radians); so
// much bigger or smaller on the screen (times over).
const TURNED = 0.13;
const SIZED = 1.45;
// (How thick he is in front of the nearest of his joints, feet: his picture is
// as near the camera as the front of him - his knees, sat on a bench, over it.)
const THICK = 0.45;

type Kept = {
	pid: number;
	like: string;
	at: string;
	look: Look;
	place: number;
	// The time it was taken at (the game's), and how he was seen: round him, up,
	// so many px a foot.
	t: number;
	round: number;
	up: number;
	k: number;
	// His picture, off where he is: its middle and half its size, across the
	// picture and up it (feet), and what of his place it fills.
	box: [number, number, number, number];
	front: number;
	uv: [number, number, number, number];
	seen: number;
};
const wrap = (a: number) => Math.atan2(Math.sin(a), Math.cos(a));

export type FarTake = {
	st: PlayerState;
	body: Body;
	look: Look;
	cam: Camera;
	kept: Kept;
	// Where on the strip he is drawn (see Strip), px.
	on: Rect;
};
export type FarFrame = {
	near: FarMan[];
	takes: FarTake[];
	// Those shown by their pictures, the farthest first.
	n: number;
};

const FLOATS = 12;

// WHO IS WHERE ON THE SHEET: all of it the page's own work, no card in it.
export class FarMen {
	readonly sheet: Sheet;
	readonly data: Float32Array;
	private readonly kept = new Map<number, Kept>();
	private readonly of: (Kept | undefined)[] = Array.from(
		{ length: PLACES },
		() => undefined,
	);
	private near = new Set<number>();
	private frame = 0;
	constructor(sheet: Sheet) {
		this.sheet = sheet;
		this.data = new Float32Array(PLACES * FLOATS);
	}

	// (Not all of him could be drawn - his head not on the card yet: none of him
	// then, till it is.)
	drop({ pid, place }: Kept) {
		this.kept.delete(pid);
		this.of[place] = undefined;
	}

	// A place for him, big or small: his own, an empty one, or that of whoever
	// has been longest out of sight - of none in sight now (-1: none to be had).
	private placeFor(pid: number, big: boolean): number {
		const own = this.kept.get(pid);
		if (own && own.place >= SMALL === big) {
			return own.place;
		}
		let best = -1;
		let last = this.frame;
		for (let i = big ? SMALL : 0; i < (big ? PLACES : SMALL); i++) {
			const k = this.of[i];
			if (!k) {
				return i;
			}
			if (k.seen < last) {
				last = k.seen;
				best = i;
			}
		}
		return best;
	}

	// THE FRAME: who is near enough to be himself, whose picture is to be taken,
	// and everybody else's laid out for the card. (`others`: how many men are made
	// ready this frame besides, `room` how many more there is room for;
	// `unseen`: under black, as many as can be.)
	next(
		men: readonly FarMan[],
		cam: Camera,
		t: number,
		others: number,
		room: number,
		unseen = false,
	): FarFrame {
		this.frame += 1;
		const { pos, right, up, fwd, f, cx, cy, viewW, viewH } = cam;
		type Seen = {
			man: FarMan;
			depth: number;
			k: number;
			px: number;
			round: number;
			up: number;
			kept?: Kept;
			due: number;
		};
		const seen: Seen[] = [];
		for (const man of men) {
			const dx = man.x - pos.x;
			const dy = man.y - pos.y;
			const dz = man.z + man.tall / 2 - pos.z;
			const depth = dx * fwd.x + dy * fwd.y + dz * fwd.z;
			if (depth < 3) {
				continue;
			}
			const k = f / depth;
			const x = cx + k * (dx * right.x + dy * right.y + dz * right.z);
			const y = cy - k * (dx * up.x + dy * up.y + dz * up.z);
			const half = (man.tall / 2 + 1) * k;
			if (
				x + half < 0 ||
				x - half > viewW ||
				y + half < 0 ||
				y - half > viewH
			) {
				continue;
			}
			const flat = Math.hypot(dx, dy);
			seen.push({
				man,
				depth,
				k,
				px: k * man.tall,
				round: wrap(Math.atan2(-dy, -dx) - man.yaw),
				up: Math.atan2(-dz, flat),
				due: 0,
			});
		}
		seen.sort((a, b) => b.k - a.k);
		// The near ones.
		const { least } = this.sheet;
		const spare = Math.max(least, this.sheet.men - others);
		const was = this.near;
		const near = new Set<number>();
		const close: FarMan[] = [];
		const most = Math.min(spare, room) - least;
		const { h } = this.sheet;
		for (const { man, px } of seen) {
			if (
				close.length < most &&
				px > h * NEAR_FROM * (was.has(man.pid) ? NEAR_HOLD : 1)
			) {
				near.add(man.pid);
				close.push(man);
			}
		}
		this.near = near;
		const far = seen.filter(({ man }) => !near.has(man.pid));
		// Whose picture is how far out of date.
		let none = 0;
		for (const s of far) {
			const had = this.kept.get(s.man.pid);
			if (!had) {
				s.due = 1000 + s.px;
				none += 1;
				continue;
			}
			had.seen = this.frame;
			s.kept = had;
			const size =
				this.scaleFor(s.k, s.man.tall, this.bigFor(s.px, had)) / had.k;
			s.due =
				(had.at === s.man.at && had.look === s.man.look ? 0 : 2) +
				(Math.abs(wrap(s.round - had.round)) + Math.abs(s.up - had.up)) /
					TURNED +
				Math.abs(Math.log(size)) / Math.log(SIZED) +
				(s.man.good === Infinity ? 0 : Math.abs(t - had.t) / s.man.good);
		}
		const many = Math.min(
			unseen ? Infinity : spare - close.length,
			room - close.length,
		);
		const takes: FarTake[] = [];
		if (many > 0) {
			const due = far
				.filter((s) => s.due >= 1)
				.sort((a, b) => b.due * b.px - a.due * a.px)
				.slice(0, many);
			const strip = new Strip();
			for (const s of due) {
				const take = this.take(s.man, cam, t, s, strip);
				if (take) {
					takes.push(take);
					s.kept = take.kept;
				}
			}
		}
		// Everybody laid out, the farthest first: each his own - or, till he has
		// one, as another like him is.
		far.sort((a, b) => b.depth - a.depth);
		let n = 0;
		const D = this.data;
		const alike = none > takes.length ? new Map<string, Kept[]>() : undefined;
		if (alike) {
			for (const k of this.kept.values()) {
				const all = alike.get(k.like);
				if (all) {
					all.push(k);
				} else {
					alike.set(k.like, [k]);
				}
			}
		}
		for (const { man, kept, round } of far) {
			const pic = kept ?? closest(alike?.get(man.like), man.pid, round);
			if (!pic || n * FLOATS >= D.length) {
				continue;
			}
			const o = n * FLOATS;
			D[o] = man.x;
			D[o + 1] = man.y;
			D[o + 2] = man.z;
			D[o + 3] = pic.front;
			D.set(pic.box, o + 4);
			D.set(pic.uv, o + 8);
			n += 1;
		}
		return { near: close, takes, n };
	}

	// Whether he is to have one of the big places.
	private bigFor(px: number, had?: Kept) {
		return (
			px > this.sheet.h * (had && had.place >= SMALL ? BIG_TILL : BIG_FROM)
		);
	}
	// So many px a foot his picture is taken at: as he is on the screen, and no
	// more than his place has room for.
	private scaleFor(k: number, tall: number, big: boolean) {
		return Math.min(
			k * SHARP,
			(this.sheet.h * (big ? 2 : 1) - 2 * EDGE) / (tall + 0.6),
		);
	}

	// HIS PICTURE, ASKED FOR: he as he is, and the camera - the frame's own, from
	// where it is, looking the way it looks, but at him alone, he filling his
	// place on the sheet.
	private take(
		man: FarMan,
		cam: Camera,
		t: number,
		s: { k: number; px: number; round: number; up: number },
		strip: Strip,
	): FarTake | undefined {
		const had = this.kept.get(man.pid);
		let place = -1;
		let on: readonly [number, number] | undefined;
		if (this.bigFor(s.px, had)) {
			place = this.placeFor(man.pid, true);
			on = place < 0 ? undefined : strip.put(true);
			if (place >= 0 && !on) {
				// (Next frame.)
				return undefined;
			}
		}
		if (place < 0) {
			place = this.placeFor(man.pid, false);
			on = place < 0 ? undefined : strip.put(false);
		}
		if (!on) {
			return undefined;
		}
		const { body, look } = man;
		const st = man.st();
		const { pos, right, up, fwd } = cam;
		// Where he is on the picture and how far round it he comes (as seen from a
		// foot off: over how far off he is).
		const sk = skeleton(body, poseOf(st));
		const put = (p: Pt3) => {
			const x = p.x - pos.x;
			const y = p.y - pos.y;
			const z = p.z - pos.z;
			const d = x * fwd.x + y * fwd.y + z * fwd.z;
			return [
				(x * right.x + y * right.y + z * right.z) / d,
				(x * up.x + y * up.y + z * up.z) / d,
				d,
			] as const;
		};
		let x0 = Infinity;
		let x1 = -Infinity;
		let y0 = Infinity;
		let y1 = -Infinity;
		let nearest = Infinity;
		for (const v of [
			sk.head,
			sk.chest,
			sk.pelvis,
			...[sk.armR, sk.armL, sk.legR, sk.legL].flatMap((l) => [
				l.root,
				l.mid,
				l.end,
				...(l.tip ? [l.tip] : []),
			]),
		]) {
			const [x, y, d] = put(bodyPoint(st, v));
			const by = ROUND_HIM / d;
			nearest = Math.min(nearest, d);
			x0 = Math.min(x0, x - by);
			x1 = Math.max(x1, x + by);
			y0 = Math.min(y0, y - by);
			y1 = Math.max(y1, y + by);
		}
		const { size } = this.sheet;
		const { x: left, y: top, w, h } = placeAt(this.sheet, place);
		const wide = w - 2 * EDGE;
		const high = h - 2 * EDGE;
		// (The camera's f, so that he is as big as he is to be.)
		const f = Math.min(cam.f * SHARP, wide / (x1 - x0), high / (y1 - y0));
		const mx = (x0 + x1) / 2;
		const my = (y0 + y1) / 2;
		const F = FAR_FINER;
		const pic: Camera = {
			pos,
			right,
			up,
			fwd,
			f: f * F,
			cx: (w / 2 - mx * f) * F,
			cy: (h / 2 + my * f) * F,
			viewW: w * F,
			viewH: h * F,
			upright: false,
		};
		// Where that is, off where he is: on the flat across the picture that his
		// feet are on (the card's drawn on: see CARD_VERT).
		const [ax, ay, d] = put({ x: man.x, y: man.y, z: man.z });
		const kept: Kept = {
			pid: man.pid,
			like: man.like,
			at: man.at,
			look,
			place,
			t,
			round: s.round,
			up: s.up,
			k: this.scaleFor(s.k, man.tall, place >= SMALL),
			box: [(mx - ax) * d, (my - ay) * d, (w / 2 / f) * d, (h / 2 / f) * d],
			front: d - nearest + THICK,
			uv: [left / size, top / size, w / size, h / size],
			seen: this.frame,
		};
		// (Whoever had it let go of, and the one he had before.)
		const gone = this.of[place];
		if (gone) {
			this.kept.delete(gone.pid);
		}
		if (had) {
			this.of[had.place] = undefined;
		}
		this.kept.set(man.pid, kept);
		this.of[place] = kept;
		return {
			st,
			body,
			look,
			cam: pic,
			kept,
			on: {
				x: on[0] * this.sheet.w * F,
				y: on[1] * this.sheet.h * F,
				w: w * F,
				h: h * F,
			},
		};
	}
}
// (Of those like him, one seen from about where he is - one or another of the
// nearest few, by who he is: not all of them the one man.)
const closest = (
	all: readonly Kept[] | undefined,
	pid: number,
	round: number,
): Kept | undefined => {
	if (!all) {
		return undefined;
	}
	const off = (k: Kept) => Math.abs(wrap(k.round - round));
	const near = all
		.filter((k) => off(k) < 0.8)
		.sort((a, b) => off(a) - off(b))
		.slice(0, 6);
	return near[Math.abs(pid) % Math.max(1, near.length)];
};

// ---- on the card -----------------------------------------------------------

const CARD_VERT = `#version 300 es
precision highp float;
// Where he is and how much nearer the front of him; his picture off that, its
// middle and half its size; where on the sheet.
layout(location = 0) in vec4 aAt;
layout(location = 1) in vec4 aBox;
layout(location = 2) in vec4 aUv;
uniform mat4 uView;
uniform vec3 uRight;
uniform vec3 uUp;
uniform vec3 uFwd;
out vec2 vUv;
void main() {
	vec2 c = vec2(gl_VertexID & 1, gl_VertexID >> 1);
	vUv = aUv.xy + aUv.zw * c;
	vec2 on = aBox.xy + aBox.zw * (c * 2.0 - 1.0);
	vec3 at = aAt.xyz + uRight * on.x + uUp * on.y;
	vec4 p = uView * vec4(at, 1.0);
	vec4 front = uView * vec4(at - uFwd * aAt.w, 1.0);
	gl_Position = vec4(p.xy, front.z / front.w * p.w, p.w);
}`;
const CARD_FRAG = `#version 300 es
precision mediump float;
in vec2 vUv;
uniform sampler2D uSheet;
out vec4 o;
void main() {
	o = texture(uSheet, vUv);
	if (o.a < 0.04) {
		discard;
	}
}`;
// WHAT HE THROWS ON THE GROUND: his picture laid down on it from his feet, the
// way each of the lights has it (see scene.ts Venue.casts) - as long as he is
// tall there -, and the dark right under him.
const CAST_VERT = `#version 300 es
precision highp float;
layout(location = 0) in vec4 aAt;
layout(location = 1) in vec4 aBox;
layout(location = 2) in vec4 aUv;
uniform mat4 uView;
uniform vec3 uRight;
uniform float uUpZ;
uniform vec4 uWays;
out vec2 vUv;
out vec2 vOff;
flat out int vPool;
void main() {
	vec2 c = vec2(gl_VertexID & 1, gl_VertexID >> 1);
	int which = gl_InstanceID % 3;
	vUv = aUv.xy + aUv.zw * c;
	vOff = c * 2.0 - 1.0;
	vPool = which == 2 ? 1 : 0;
	vec2 at = aAt.xy;
	if (which == 2) {
		at += vOff * 1.5;
	} else {
		vec2 on = aBox.xy + aBox.zw * vOff;
		at += uRight.xy * on.x + (which == 0 ? uWays.xy : uWays.zw) * (on.y / uUpZ + aAt.z);
	}
	gl_Position = uView * vec4(at, 0.02, 1.0);
}`;
const CAST_FRAG = `#version 300 es
precision mediump float;
in vec2 vUv;
in vec2 vOff;
flat in int vPool;
uniform sampler2D uSheet;
uniform float uDark;
uniform vec2 uSoft;
out vec4 o;
void main() {
	float a;
	if (vPool == 1) {
		a = 0.42 * pow(max(0.0, 1.0 - length(vOff)), 0.8);
	} else {
		a = 0.25 * (texture(uSheet, vUv + uSoft).a + texture(uSheet, vUv - uSoft).a +
			texture(uSheet, vUv + vec2(uSoft.x, -uSoft.y)).a + texture(uSheet, vUv - vec2(uSoft.x, -uSoft.y)).a) * uDark;
	}
	o = vec4(0.0, 0.0, 0.0, a);
}`;

type Gl = WebGL2RenderingContext;
export type FarGl = {
	men: FarMen;
	card: ProgSoon;
	cast: ProgSoon;
	tex: WebGLTexture;
	into: WebGLFramebuffer;
	// What they are drawn on, a frame's worth beside each other, before they are
	// smoothed down into their places.
	big: WebGLTexture;
	depth: WebGLRenderbuffer;
	on: WebGLFramebuffer;
	buf: WebGLBuffer;
	vaos: [WebGLVertexArrayObject, WebGLVertexArrayObject];
	n: number;
};

export const farOnto = (gl: Gl): FarGl => {
	const s = sheetHere();
	const picture = (w: number, h: number) => {
		const t = gl.createTexture();
		gl.bindTexture(gl.TEXTURE_2D, t);
		gl.texStorage2D(gl.TEXTURE_2D, 1, gl.RGBA8, w, h);
		for (const [k, v] of [
			[gl.TEXTURE_MIN_FILTER, gl.LINEAR],
			[gl.TEXTURE_MAG_FILTER, gl.LINEAR],
			[gl.TEXTURE_WRAP_S, gl.CLAMP_TO_EDGE],
			[gl.TEXTURE_WRAP_T, gl.CLAMP_TO_EDGE],
		] as const) {
			gl.texParameteri(gl.TEXTURE_2D, k, v);
		}
		return t;
	};
	const hung = (t: WebGLTexture, depth?: WebGLRenderbuffer) => {
		const fb = gl.createFramebuffer();
		gl.bindFramebuffer(gl.FRAMEBUFFER, fb);
		gl.framebufferTexture2D(
			gl.FRAMEBUFFER,
			gl.COLOR_ATTACHMENT0,
			gl.TEXTURE_2D,
			t,
			0,
		);
		if (depth) {
			gl.framebufferRenderbuffer(
				gl.FRAMEBUFFER,
				gl.DEPTH_ATTACHMENT,
				gl.RENDERBUFFER,
				depth,
			);
		}
		return fb;
	};
	gl.activeTexture(gl.TEXTURE0);
	const W = s.w * FAR_FINER * STRIP;
	const H = s.h * FAR_FINER * 2;
	const tex = picture(s.size, s.size);
	const big = picture(W, H);
	const depth = gl.createRenderbuffer();
	gl.bindRenderbuffer(gl.RENDERBUFFER, depth);
	gl.renderbufferStorage(gl.RENDERBUFFER, gl.DEPTH_COMPONENT24, W, H);
	const men = new FarMen(s);
	const buf = gl.createBuffer();
	gl.bindBuffer(gl.ARRAY_BUFFER, buf);
	gl.bufferData(gl.ARRAY_BUFFER, men.data.byteLength, gl.DYNAMIC_DRAW);
	const vao = (each: number) => {
		const v = gl.createVertexArray();
		gl.bindVertexArray(v);
		gl.bindBuffer(gl.ARRAY_BUFFER, buf);
		for (let k = 0; k < 3; k++) {
			gl.enableVertexAttribArray(k);
			gl.vertexAttribPointer(k, 4, gl.FLOAT, false, FLOATS * 4, k * 16);
			gl.vertexAttribDivisor(k, each);
		}
		return v;
	};
	const vaos: FarGl["vaos"] = [vao(1), vao(3)];
	gl.bindVertexArray(null);
	const into = hung(tex);
	const on = hung(big, depth);
	return {
		men,
		card: compileSoon(gl, CARD_VERT, CARD_FRAG),
		cast: compileSoon(gl, CAST_VERT, CAST_FRAG),
		tex,
		into,
		big,
		depth,
		on,
		buf,
		vaos,
		n: 0,
	};
};
export const farDrop = (gl: Gl, g: FarGl) => {
	gl.deleteFramebuffer(g.into);
	gl.deleteFramebuffer(g.on);
	gl.deleteTexture(g.tex);
	gl.deleteTexture(g.big);
	gl.deleteRenderbuffer(g.depth);
	gl.deleteBuffer(g.buf);
	for (const v of g.vaos) {
		gl.deleteVertexArray(v);
	}
};
// THE FRAME'S TAKEN: each drawn (`draw`, the men's own drawing, onto what is
// bound, his place on it the viewport) and put in his place. What was bound is
// not bound again.
export const farTaken = (
	gl: Gl,
	g: FarGl,
	takes: readonly FarTake[],
	draw: (i: number) => void,
) => {
	if (takes.length === 0) {
		return;
	}
	gl.bindFramebuffer(gl.FRAMEBUFFER, g.on);
	gl.disable(gl.SCISSOR_TEST);
	gl.disable(gl.BLEND);
	gl.enable(gl.DEPTH_TEST);
	gl.depthFunc(gl.LEQUAL);
	gl.depthMask(true);
	gl.clearColor(0, 0, 0, 0);
	gl.clearDepth(1);
	gl.clear(gl.COLOR_BUFFER_BIT | gl.DEPTH_BUFFER_BIT);
	for (const [i, { on }] of takes.entries()) {
		gl.viewport(on.x, on.y, on.w, on.h);
		draw(i);
	}
	gl.bindFramebuffer(gl.READ_FRAMEBUFFER, g.on);
	gl.bindFramebuffer(gl.DRAW_FRAMEBUFFER, g.into);
	for (const { on, kept } of takes) {
		const to = placeAt(g.men.sheet, kept.place);
		gl.blitFramebuffer(
			on.x,
			on.y,
			on.x + on.w,
			on.y + on.h,
			to.x,
			to.y,
			to.x + to.w,
			to.y + to.h,
			gl.COLOR_BUFFER_BIT,
			gl.LINEAR,
		);
	}
};
// (Where they all are, sent.)
export const farSend = (gl: Gl, g: FarGl, n: number) => {
	g.n = n;
	if (n > 0) {
		gl.bindBuffer(gl.ARRAY_BUFFER, g.buf);
		gl.bufferSubData(gl.ARRAY_BUFFER, 0, g.men.data, 0, n * FLOATS);
	}
};
// Their shadows, onto the sheet the men's are drawn on (see scene.ts softOf):
// each place on the ground as dark as the darkest there - a crowd's no darker
// than one man's.
export const farCasts = (
	gl: Gl,
	g: FarGl,
	view: Float32Array,
	cam: Camera,
	casts: {
		ways: readonly [readonly [number, number], readonly [number, number]];
		alpha: number;
	},
) => {
	const pr = g.n > 0 ? g.cast() : undefined;
	if (!pr) {
		return;
	}
	const { u } = pr;
	gl.useProgram(pr.p);
	gl.uniformMatrix4fv(u("uView"), false, view);
	gl.uniform3f(u("uRight"), cam.right.x, cam.right.y, cam.right.z);
	gl.uniform1f(u("uUpZ"), Math.max(0.3, cam.up.z));
	gl.uniform4f(u("uWays"), ...casts.ways[0], ...casts.ways[1]);
	gl.uniform1f(u("uDark"), casts.alpha);
	const { size } = g.men.sheet;
	gl.uniform2f(u("uSoft"), 1.5 / size, 1.5 / size);
	gl.uniform1i(u("uSheet"), 0);
	gl.activeTexture(gl.TEXTURE0);
	gl.bindTexture(gl.TEXTURE_2D, g.tex);
	gl.disable(gl.CULL_FACE);
	gl.disable(gl.DEPTH_TEST);
	gl.enable(gl.BLEND);
	gl.blendEquation(gl.MAX);
	gl.bindVertexArray(g.vaos[1]);
	gl.drawArraysInstanced(gl.TRIANGLE_STRIP, 0, 4, g.n * 3);
	gl.bindVertexArray(null);
	gl.blendEquation(gl.FUNC_ADD);
	gl.enable(gl.DEPTH_TEST);
};
// THEM, among everybody and everything already drawn: in front of what is
// behind them, behind what is in front.
export const farDraw = (gl: Gl, g: FarGl, view: Float32Array, cam: Camera) => {
	const pr = g.n > 0 ? g.card() : undefined;
	if (!pr) {
		return;
	}
	const { u } = pr;
	gl.useProgram(pr.p);
	gl.uniformMatrix4fv(u("uView"), false, view);
	gl.uniform3f(u("uRight"), cam.right.x, cam.right.y, cam.right.z);
	gl.uniform3f(u("uUp"), cam.up.x, cam.up.y, cam.up.z);
	gl.uniform3f(u("uFwd"), cam.fwd.x, cam.fwd.y, cam.fwd.z);
	gl.uniform1i(u("uSheet"), 0);
	gl.activeTexture(gl.TEXTURE0);
	gl.bindTexture(gl.TEXTURE_2D, g.tex);
	gl.disable(gl.CULL_FACE);
	gl.enable(gl.DEPTH_TEST);
	gl.depthFunc(gl.LEQUAL);
	gl.depthMask(true);
	gl.enable(gl.BLEND);
	gl.blendFunc(gl.ONE, gl.ONE_MINUS_SRC_ALPHA);
	gl.bindVertexArray(g.vaos[0]);
	gl.drawArraysInstanced(gl.TRIANGLE_STRIP, 0, 4, g.n);
	gl.bindVertexArray(null);
	gl.disable(gl.BLEND);
};
