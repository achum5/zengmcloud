import { makeCamera, project, type Camera } from "./camera.ts";
import type { PlayerState } from "./evaluate.ts";
import { COURT_H, COURT_W, type Side } from "./geometry.ts";
import type { Frame, Venue } from "./scene.ts";

// THE STARTERS' HEADSHOTS FOR THE LEAD-IN'S BARS (see LeadIn.tsx), taken off
// the game's own 3D men - their 3D heads, their hair, their jerseys - not
// drawn faces: a side's five stood in a row in a room of nothing, square
// to a long lens at head height, drawn by the game's own card once over
// black and once over white, each man cut out of the two (how much of
// the white shows through him is how much of him isn't there) and framed
// as the broadcasts frame theirs - the top of his hair near the top, his
// head and shoulders under it. Drawn into a picture of its own on the card,
// never seen (see Court3D.tsx shootHeads).

// Feet: between the men; the lens's look across all five; how far off it
// stands.
const APART = 2.7;
const ACROSS = APART * 5.2;
const OFF = 70;
// The frame round each man (feet): from just over his hair down to his
// chest; its top this far over the top of him.
const FRAME = 2.5;
const OVER = 0.2;
// The pictures (px a side) - and the picture they are taken from, whatever
// the screen's (each man some 200 px across in it).
export const HEAD_PX = 192;
export const SHOT_W = 1280;
export const SHOT_H = 720;

const ROW_Y = COURT_H / 2;
const xOf = (k: number, n: number) => COURT_W / 2 + (k - (n - 1) / 2) * APART;
// (Eye height, near enough, for all of them: the lens level with them.)
const LENS_Z = 6.2;

// Nothing round them: the card's picture cleared to `bg`, all of it behind
// them.
const roomOf = (bg: number): Venue => ({
	floor: () => {},
	items: () => [],
	room: (gl, _cam, W, H) => {
		gl.viewport(0, 0, W, H);
		gl.clearColor(bg, bg, bg, 1);
		gl.clear(gl.COLOR_BUFFER_BIT | gl.DEPTH_BUFFER_BIT);
		return true;
	},
	// (The game's lights on them, a little warmer, as a studio's.)
	tint: [1.04, 1.0, 0.96],
});
const BLACK = roomOf(0);
const WHITE = roomOf(1);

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
): Frame => {
	const players: PlayerState[] = pids.map((pid, k) => ({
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
	}));
	const f: Frame = {
		...base,
		cam,
		moment: {
			t: base.moment.t,
			players,
			ball: { x: 5000, y: 20, z: 0.39 },
		},
		crew: [],
		flashes: [],
		away: true,
		tagClear: [],
		venue: white ? WHITE : BLACK,
		black: false,
	};
	// (Its men made ready apart from the game's: see Frame.shot.)
	f.shot = true;
	delete f.soft;
	delete f.warm;
	delete f.score;
	return f;
};

// How far up the picture the top of his hair is (canvas px), worked out
// from the picture over black: the first row down his middle with
// anything of him in it.
const topOf = (
	px: Uint8Array,
	w: number,
	h: number,
	cx: number,
	half: number,
): number | undefined => {
	const x0 = Math.max(0, Math.round(cx - half));
	const x1 = Math.min(w - 1, Math.round(cx + half));
	for (let y = 0; y < h; y++) {
		for (let x = x0; x <= x1; x++) {
			const o = (y * w + x) * 4;
			if (px[o]! + px[o + 1]! + px[o + 2]! > 40) {
				return y;
			}
		}
	}
	return undefined;
};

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
	const low = project(cam, { x: COURT_W / 2, y: ROW_Y, z: 3.2 });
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
	gl.bindFramebuffer(gl.READ_FRAMEBUFFER, t.fb);
	// (The card's rows run up from the bottom.)
	gl.readPixels(0, t.h - rows.y1, w, h, gl.RGBA, gl.UNSIGNED_BYTE, 0);
	gl.bindFramebuffer(gl.READ_FRAMEBUFFER, null);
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

// A man cut out of the two and framed, by his place in the row (of `n`): a
// picture of his own (none, if nothing of him is in them).
export const cutHead = (
	black: Band,
	white: Band,
	cam: Camera,
	i: number,
	n: number,
): HTMLCanvasElement | undefined => {
	const { w, h } = black;
	// (Feet to picture px, at the row.)
	const a = project(cam, { x: COURT_W / 2, y: ROW_Y, z: 5 });
	const b = project(cam, { x: COURT_W / 2, y: ROW_Y, z: 6 });
	const ppf = Math.abs(b.y - a.y);
	const cx = project(cam, { x: xOf(i, n), y: ROW_Y, z: LENS_Z }).x;
	const top = topOf(black.data, w, h, cx, ppf * 0.35);
	if (top === undefined) {
		return undefined;
	}
	const side = FRAME * ppf;
	const sx = Math.round(cx - side / 2);
	// (The band's rows from its own top.)
	const sy = Math.round(top - OVER * ppf);
	const pic = document.createElement("canvas");
	pic.width = HEAD_PX;
	pic.height = HEAD_PX;
	const g = pic.getContext("2d");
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
			let r = 0;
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
					if (yy < 0 || yy >= h || xx < 0 || xx >= w) {
						continue;
					}
					const o = (yy * w + xx) * 4;
					const br = black.data[o]!;
					const bgn = black.data[o + 1]!;
					const bbl = black.data[o + 2]!;
					// (How much of the white shows through: what of him isn't
					// there.)
					const through =
						(white.data[o]! -
							br +
							white.data[o + 1]! -
							bgn +
							white.data[o + 2]! -
							bbl) /
						(3 * 255);
					r += br;
					gg += bgn;
					bb += bbl;
					al += Math.min(1, Math.max(0, 1 - through));
				}
			}
			const o = (y * HEAD_PX + x) * 4;
			// (Over black, he is his color times how much of him is there.)
			const un = al > 1e-3 ? 1 / al : 0;
			d[o] = Math.min(255, r * un);
			d[o + 1] = Math.min(255, gg * un);
			d[o + 2] = Math.min(255, bb * un);
			d[o + 3] = Math.round((al / cnt) * 255);
		}
	}
	g.putImageData(img, 0, 0);
	return pic;
};
