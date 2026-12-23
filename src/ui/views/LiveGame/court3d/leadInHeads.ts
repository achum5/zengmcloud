import { type PicCanvas, makeCanvas, pen2d } from "./canvases.ts";
import { makeCamera, project, type Camera } from "./camera.ts";
import { COURT_H, COURT_W, type Side } from "./geometry.ts";
import { readFrom } from "./gpu/gl.ts";
import type { Frame } from "./scene.ts";
import { studioFrame, studioRoom } from "./studio.ts";

// THE STARTERS' HEADSHOTS FOR THE LEAD-IN'S BARS (see LeadIn.tsx), taken off
// the game's own 3D men - their 3D heads, their hair, their jerseys - not
// drawn faces: a side's five stood in a row in a room of nothing, square
// to a long lens at head height, drawn by the game's own card once over
// black and once over white, each man cut out of the two (how much of
// the white shows through him is how much of him isn't there) and framed
// as the broadcasts frame theirs: every man's head the same size, whatever
// his height, his chin at the same place and his neck down the middle,
// however much hair he has over it. Drawn into a picture of its own on the
// card, never seen (see Court3D.tsx shootHeads).

// Feet: between the men; the lens's look across all five; how far off it
// stands.
const APART = 2.7;
const ACROSS = APART * 5.2;
const OFF = 70;
// The pictures (px a side) - and the picture they are taken from, whatever
// the screen's (each man some 200 px across in it).
export const HEAD_PX = 400;
export const SHOT_W = 1280;
export const SHOT_H = 720;
// HOW HE IS FRAMED IN HIS PICTURE: its side this many times his head's
// radius, the foot of his chin (where his jaw meets his neck) halfway down
// it, his neck down its middle - room over him for all the hair a man has.
// His head is a sixth of him, so his height alone would have had a
// 7-footer's twice the size of a 6-footer's.
const PIC_SPAN = 8.4;
const PIC_CHIN = 0.5;
// (His head's radius, feet, when nothing says: a typical man's.)
const TYPICAL_R = 0.55;
// HOW A BOX SHOWS HIM (a bar's head piece - see LeadInBar.tsx): the box
// `span` of his head's radii across (its side, square) and the foot of his
// chin `chin` of the way down it - ESPN's starters frame in the School Info
// file says its own; these when a piece says none (his head as big as
// broadcasts have it in a box over his column, his chin a little over the
// bar). Where his picture goes in a box `w` by `h` (px), and his drawn face
// instead (faces.js's crown to chin is 400 of its 400 by 600, as his
// head's 2.45 radii).
export const HEAD_SPAN = 6.8;
export const HEAD_CHIN = 0.47;
export const headBox = (
	w: number,
	h: number,
	span = HEAD_SPAN,
	chin = HEAD_CHIN,
): { left: number; top: number; width: number; height: number } => {
	const size = (Math.min(w, h) * PIC_SPAN) / span;
	return {
		left: (w - size) / 2,
		top: chin * h - PIC_CHIN * size,
		width: size,
		height: size,
	};
};
export const faceBox = (
	w: number,
	h: number,
	span = HEAD_SPAN,
	chin = HEAD_CHIN,
): { left: number; top: number; width: number; height: number } => {
	const fw = (Math.min(w, h) * 2.45) / span;
	return {
		left: (w - fw) / 2,
		top: chin * h - 1.25 * fw,
		width: fw,
		height: 1.5 * fw,
	};
};

// The drawn face as a broadcast's own graphic frames it: cut off at the
// shoulders, where a headshot goes on down to the foot of its box - so stood
// on the foot of it (of what its `clip` leaves of it) instead of hung over
// it, up to a quarter bigger to stay as high in it as it can.
const STOOD_MOST = 1.25;
export const faceStood = (
	w: number,
	h: number,
	span?: number,
	chin?: number,
	clip?: string,
): { left: number; top: number; width: number; height: number } => {
	const at = faceBox(w, h, span, chin);
	const cut = /^inset\(\S+ \S+ ([\d.]+)px/.exec(clip ?? "");
	const foot = h - Number(cut?.[1] ?? 0);
	if (at.top + at.height >= foot) {
		return at;
	}
	const by = Math.min(STOOD_MOST, w / at.width, (foot - at.top) / at.height);
	const width = at.width * Math.max(1, by);
	const height = at.height * Math.max(1, by);
	return { left: (w - width) / 2, top: foot - height, width, height };
};

const ROW_Y = COURT_H / 2;
const xOf = (k: number, n: number) => COURT_W / 2 + (k - (n - 1) / 2) * APART;
// (Eye height, near enough, for all of them: the lens level with them.)
const LENS_Z = 6.2;

// Nothing round them: the card's picture cleared to black, or to white,
// all of it behind them (see studio.ts).
const BLACK = studioRoom([0, 0, 0]);
const WHITE = studioRoom([1, 1, 1]);

export const headshotCamera = (fw: number, fh: number): Camera =>
	makeCamera({ x: COURT_W / 2, y: ROW_Y, z: LENS_Z, width: ACROSS }, fw, fh, {
		back: 0,
		high: 0,
		slide: 0,
		upright: false,
		at: { x: COURT_W / 2, y: ROW_Y + OFF, z: LENS_Z },
	});

// The frame for one side's men, over black or over white, off the game's
// own frame (its looks, its bodies, its arena's pictures - none of which
// is drawn).
export const headshotFrame = (
	base: Frame,
	pids: readonly number[],
	team: Side,
	cam: Camera,
	white: boolean,
): Frame =>
	studioFrame(
		cam,
		pids.map((pid, k) => ({
			st: {
				pid,
				team,
				shown: true,
				x: xOf(k, pids.length),
				y: ROW_Y,
				z: 0,
				// Facing the lens.
				yaw: Math.PI / 2,
				anim: "easy",
				phase: 0,
				moving: false,
			},
			body: base.bodyFor(pid),
			look: base.lookFor(pid),
		})),
		white ? WHITE : BLACK,
		base,
	);

// A PICTURE OF ITS OWN ON THE CARD, the canvas's size, for the frames to be
// drawn into instead of the canvas (see gpu/scene.ts Scene.target): never
// seen, so taken whenever the men are ready, whatever is on the picture.
export type Target = {
	fb: WebGLFramebuffer;
	bufs: WebGLRenderbuffer[];
	w: number;
	h: number;
};
export const targetOf = (
	gl: WebGL2RenderingContext,
	w: number,
	h: number,
): Target | undefined => {
	const fb = gl.createFramebuffer();
	const color = gl.createRenderbuffer();
	const depth = gl.createRenderbuffer();
	if (!fb || !color || !depth) {
		return undefined;
	}
	gl.bindRenderbuffer(gl.RENDERBUFFER, color);
	gl.renderbufferStorage(gl.RENDERBUFFER, gl.RGBA8, w, h);
	gl.bindRenderbuffer(gl.RENDERBUFFER, depth);
	gl.renderbufferStorage(gl.RENDERBUFFER, gl.DEPTH24_STENCIL8, w, h);
	gl.bindRenderbuffer(gl.RENDERBUFFER, null);
	gl.bindFramebuffer(gl.FRAMEBUFFER, fb);
	gl.framebufferRenderbuffer(
		gl.FRAMEBUFFER,
		gl.COLOR_ATTACHMENT0,
		gl.RENDERBUFFER,
		color,
	);
	gl.framebufferRenderbuffer(
		gl.FRAMEBUFFER,
		gl.DEPTH_STENCIL_ATTACHMENT,
		gl.RENDERBUFFER,
		depth,
	);
	const ok =
		gl.checkFramebufferStatus(gl.FRAMEBUFFER) === gl.FRAMEBUFFER_COMPLETE;
	gl.bindFramebuffer(gl.FRAMEBUFFER, null);
	const t = { fb, bufs: [color, depth], w, h };
	if (!ok) {
		targetDrop(gl, t);
		return undefined;
	}
	return t;
};
export const targetDrop = (gl: WebGL2RenderingContext, t: Target) => {
	gl.deleteFramebuffer(t.fb);
	for (const b of t.bufs) {
		gl.deleteRenderbuffer(b);
	}
};

// The rows of it round the men's heads, read back off the card (top row
// first).
export type Band = { y0: number; h: number; w: number; data: Uint8Array };
export const bandRows = (
	cam: Camera,
	t: Target,
): { y0: number; y1: number } => {
	const top = project(cam, { x: COURT_W / 2, y: ROW_Y, z: 9 });
	const low = project(cam, { x: COURT_W / 2, y: ROW_Y, z: 2.6 });
	return {
		y0: Math.max(0, Math.floor(top.y)),
		y1: Math.min(t.h, Math.ceil(low.y)),
	};
};
// Read back off the card, never waited for: the rows copied on the card
// into a buffer of their own, read once the card says it is through with
// them (see bandIfDone) - read there and then, the page's thread stood
// still till the card had drawn all it was sent, a frame's worth and more
// on a phone.
export type BandSoon = {
	buf: WebGLBuffer;
	sync: WebGLSync;
	y0: number;
	h: number;
	w: number;
};
export const readBandSoon = (
	gl: WebGL2RenderingContext,
	t: Target,
	rows: { y0: number; y1: number },
): BandSoon | undefined => {
	const { w } = t;
	const h = rows.y1 - rows.y0;
	if (w <= 0 || h <= 0) {
		return undefined;
	}
	const buf = gl.createBuffer();
	if (!buf) {
		return undefined;
	}
	gl.bindBuffer(gl.PIXEL_PACK_BUFFER, buf);
	gl.bufferData(gl.PIXEL_PACK_BUFFER, w * h * 4, gl.STREAM_READ);
	// (The card's rows run up from the bottom.)
	readFrom(gl, t.fb, () =>
		gl.readPixels(0, t.h - rows.y1, w, h, gl.RGBA, gl.UNSIGNED_BYTE, 0),
	);
	gl.bindBuffer(gl.PIXEL_PACK_BUFFER, null);
	const sync = gl.fenceSync(gl.SYNC_GPU_COMMANDS_COMPLETE, 0);
	if (!sync) {
		gl.deleteBuffer(buf);
		return undefined;
	}
	gl.flush();
	return { buf, sync, y0: rows.y0, h, w };
};
// Its rows, if the card is through with them (undefined if not yet) - the
// buffer let go of then.
export const bandIfDone = (
	gl: WebGL2RenderingContext,
	b: BandSoon,
): Band | undefined => {
	if (gl.getSyncParameter(b.sync, gl.SYNC_STATUS) !== gl.SIGNALED) {
		return undefined;
	}
	const { w, h } = b;
	const up = new Uint8Array(w * h * 4);
	gl.bindBuffer(gl.PIXEL_PACK_BUFFER, b.buf);
	gl.getBufferSubData(gl.PIXEL_PACK_BUFFER, 0, up);
	gl.bindBuffer(gl.PIXEL_PACK_BUFFER, null);
	bandDrop(gl, b);
	const data = new Uint8Array(w * h * 4);
	const row = w * 4;
	for (let y = 0; y < h; y++) {
		data.set(up.subarray((h - 1 - y) * row, (h - y) * row), y * row);
	}
	return { y0: b.y0, h, w, data };
};
export const bandDrop = (gl: WebGL2RenderingContext, b: BandSoon) => {
	gl.deleteSync(b.sync);
	gl.deleteBuffer(b.buf);
};

// How much of him is in a pixel of the two (0 to 1): how much of the white
// shows through him is how much of him isn't there.
const there = (black: Uint8Array, white: Uint8Array, o: number): number =>
	Math.min(
		1,
		Math.max(
			0,
			1 -
				(white[o]! -
					black[o]! +
					white[o + 1]! -
					black[o + 1]! +
					white[o + 2]! -
					black[o + 2]!) /
					(3 * 255),
		),
	);

// WHERE HIS HEAD IS IN THE TWO (band px): the foot of his chin and the
// middle of his neck, off how wide he is row by row down his own stretch of
// the row - his head widest at his ears, narrowest where his jaw meets his
// neck, before his shoulders. `r`: his head's radius (px).
const headAt = (
	black: Band,
	white: Band,
	x0: number,
	x1: number,
	r: number,
): { chin: number; mid: number } | undefined => {
	const { w, h } = black;
	const across = new Int32Array(h);
	const left = new Int32Array(h);
	const right = new Int32Array(h);
	let top = -1;
	for (let y = 0; y < h; y++) {
		let n = 0;
		let l = -1;
		let rt = -1;
		for (let x = x0; x <= x1; x++) {
			if (there(black.data, white.data, (y * w + x) * 4) > 0.5) {
				n += 1;
				if (l < 0) {
					l = x;
				}
				rt = x;
			}
		}
		across[y] = n;
		left[y] = l;
		right[y] = rt;
		// (The top of his hair: the first row with more than a stray pixel
		// of him.)
		if (top < 0 && n > 2) {
			top = y;
		}
	}
	if (top < 0) {
		return undefined;
	}
	// His head at its widest, then down to his shoulders (half as wide
	// again): the narrowest row between.
	let widest = top;
	for (let y = top; y < Math.min(h, top + 2.2 * r); y++) {
		if (across[y]! > across[widest]!) {
			widest = y;
		}
	}
	let chin = widest;
	for (
		let y = widest;
		y < Math.min(h, top + 3.8 * r) && across[y]! <= 1.5 * across[widest]!;
		y++
	) {
		if (across[y]! < across[chin]!) {
			chin = y;
		}
	}
	if (chin === widest) {
		// (None to be found: where a head is, under that hair.)
		chin = Math.min(h - 1, Math.round(top + 2.45 * r));
	}
	// The middle of his neck, just over it.
	let sum = 0;
	let k = 0;
	for (let y = Math.max(0, Math.round(chin - 0.3 * r)); y <= chin; y++) {
		if (across[y]! > 0) {
			sum += (left[y]! + right[y]!) / 2;
			k += 1;
		}
	}
	return { chin, mid: k > 0 ? sum / k : (x0 + x1) / 2 };
};

// A man cut out of the two and framed, by his place in the row (of `n`): a
// picture of his own (none, if nothing of him is in them). `headR`: his
// head's radius (feet - see poses.ts Body).
export const cutHead = (
	black: Band,
	white: Band,
	cam: Camera,
	i: number,
	n: number,
	headR = TYPICAL_R,
): PicCanvas | undefined => {
	const { w, h } = black;
	// (Feet to picture px, at the row.)
	const a = project(cam, { x: COURT_W / 2, y: ROW_Y, z: 5 });
	const b = project(cam, { x: COURT_W / 2, y: ROW_Y, z: 6 });
	const ppf = Math.abs(b.y - a.y);
	const cx = project(cam, { x: xOf(i, n), y: ROW_Y, z: LENS_Z }).x;
	// (His own stretch of the row, halfway to the men either side: nothing
	// of theirs in his picture.)
	const x0 = Math.max(0, Math.round(cx - (APART / 2) * ppf));
	const x1 = Math.min(w - 1, Math.round(cx + (APART / 2) * ppf));
	const r = headR * ppf;
	const at = headAt(black, white, x0, x1, r);
	if (!at) {
		return undefined;
	}
	const side = PIC_SPAN * r;
	const sx = at.mid - side / 2;
	// (The band's rows from its own top.)
	const sy = at.chin - PIC_CHIN * side;
	const pic = makeCanvas();
	pic.width = HEAD_PX;
	pic.height = HEAD_PX;
	const g = pen2d(pic);
	if (!g) {
		return undefined;
	}
	const img = g.createImageData(HEAD_PX, HEAD_PX);
	const d = img.data;
	const step = side / HEAD_PX;
	const m = Math.max(1, Math.round(step));
	for (let y = 0; y < HEAD_PX; y++) {
		for (let x = 0; x < HEAD_PX; x++) {
			// (Each picture pixel the average of those under it.)
			let rr = 0;
			let gg = 0;
			let bb = 0;
			let al = 0;
			let cnt = 0;
			const fx0 = sx + x * step;
			const fy0 = sy + y * step;
			for (let j = 0; j < m; j++) {
				const yy = Math.floor(fy0 + (j + 0.5) * (step / m));
				for (let q = 0; q < m; q++) {
					cnt++;
					const xx = Math.floor(fx0 + (q + 0.5) * (step / m));
					if (yy < 0 || yy >= h || xx < x0 || xx > x1) {
						continue;
					}
					const o = (yy * w + xx) * 4;
					rr += black.data[o]!;
					gg += black.data[o + 1]!;
					bb += black.data[o + 2]!;
					al += there(black.data, white.data, o);
				}
			}
			const o = (y * HEAD_PX + x) * 4;
			// (Over black, he is his color times how much of him is there.)
			const un = al > 1e-3 ? 1 / al : 0;
			d[o] = Math.min(255, rr * un);
			d[o + 1] = Math.min(255, gg * un);
			d[o + 2] = Math.min(255, bb * un);
			d[o + 3] = Math.round((al / cnt) * 255);
		}
	}
	g.putImageData(img, 0, 0);
	return pic;
};

// A STAR'S PICTURE FOR HIS CARD (see LeadInFeature.tsx), taken the same way
// on his own: from the hips up, his hands on his hips or his arms folded,
// turned a little off the lens, cut out of the two whole.
//
// (How big, px, for a picture so tall: he stands nearly its height; and how
// much of him is in it, shares of his height.)
const PORTRAIT = { least: 560, most: 1200, wide: 0.8 };
const HIM = { low: 0.49, high: 1.05 };
const PORTRAIT_OFF = 26;
const TYPICAL_H = 6.5;
export const portraitSize = (pictureH: number): [number, number] => {
	const h =
		4 *
		Math.round(Math.min(PORTRAIT.most, Math.max(PORTRAIT.least, pictureH)) / 4);
	return [Math.round(h * PORTRAIT.wide), h];
};
export const portraitCamera = (w: number, h: number, H = TYPICAL_H): Camera => {
	const z = (H * (HIM.low + HIM.high)) / 2;
	const width = (H * (HIM.high - HIM.low) * w) / h;
	return makeCamera({ x: COURT_W / 2, y: ROW_Y, z, width }, w, h, {
		back: 0,
		high: 0,
		slide: 0,
		upright: false,
		at: { x: COURT_W / 2, y: ROW_Y + PORTRAIT_OFF, z },
	});
};
export const portraitFrame = (
	base: Frame,
	pid: number,
	team: Side,
	cam: Camera,
	white: boolean,
): Frame =>
	studioFrame(
		cam,
		[
			{
				st: {
					pid,
					team,
					shown: true,
					x: COURT_W / 2,
					y: ROW_Y,
					z: 0,
					yaw: Math.PI / 2 + (team === 0 ? 0.3 : -0.3),
					look: team === 0 ? -17 : 17,
					anim: pid % 2 === 0 ? "hips" : "crossed",
					phase: 0,
					moving: false,
				},
				body: base.bodyFor(pid),
				look: base.lookFor(pid),
			},
		],
		white ? WHITE : BLACK,
		base,
	);
export const cutPortrait = (
	black: Band,
	white: Band,
): PicCanvas | undefined => {
	const { w, h } = black;
	const pic = makeCanvas();
	pic.width = w;
	pic.height = h;
	const g = pen2d(pic);
	if (!g) {
		return undefined;
	}
	const img = g.createImageData(w, h);
	const d = img.data;
	for (let o = 0; o < d.length; o += 4) {
		const al = there(black.data, white.data, o);
		// (Over black, he is his color times how much of him is there.)
		const un = al > 1e-3 ? 1 / al : 0;
		d[o] = Math.min(255, black.data[o]! * un);
		d[o + 1] = Math.min(255, black.data[o + 1]! * un);
		d[o + 2] = Math.min(255, black.data[o + 2]! * un);
		d[o + 3] = Math.round(al * 255);
	}
	g.putImageData(img, 0, 0);
	return pic;
};
