import { coarseHere } from "./here.ts";
import {
	canvasHere,
	type PicCanvas,
	type PicPen,
	makeCanvas,
	pen2d,
} from "./canvases.ts";
import {
	depthOf,
	makeCamera,
	MAIN_RIG,
	project,
	type Camera,
	type Projected,
} from "./camera.ts";
import {
	aloftAt,
	bodyPoint,
	legTurnFrom,
	poseOf,
	type Blend,
	type PlayerState,
	type Stride,
} from "./evaluate.ts";
import { drawHeadAt, headOf } from "./figure.ts";
import type { Look } from "./dress.ts";
import {
	ANIMS,
	bodyOf,
	skeleton,
	type AnimName,
	type Body,
	type V3,
	type HandOn,
	type HoldOn,
} from "./poses.ts";
import { sculpt } from "./sculpt.ts";
import { glForced } from "./cardAsked.ts";
import { glCard, glOff, glSculpt, glTook } from "./sculptGl.ts";
import { MESH_KINDS, meshReady } from "./meshBody.ts";
import { meshGlOk } from "./meshGl.ts";

// THE PLAYERS, DRAWN.
//
// Each player is drawn on a canvas of his own at the picture's resolution -
// shaded round, edges smooth - with a soft dark rim round the outside so he
// reads against the floor. His face is his BBGM face, shrunk to his size.
// Then he is stamped into the picture, and kept for the next time the same
// pose comes round.

type RGB = [number, number, number];

export const OUTLINE: RGB = [22, 15, 13];

export type Scratch = {
	canvas: PicCanvas;
	ctx: PicPen;
	// A second sheet, for what goes over his head.
	top?: Scratch;
};
export const makeScratch = (): Scratch => {
	// (Off the page - a hand's, see farm.ts - a canvas of its own kind, kept
	// in plain memory as the page's is: so what is drawn on it is drawn
	// exactly as on the page.)
	const canvas = makeCanvas(1, 1);
	return {
		canvas,
		ctx: pen2d(canvas, { willReadFrequently: true })!,
	};
};
// A dark rim, soft and a pixel wide, round the outside of what is there -
// laid under the edge's own soft pixels, so the edge stays smooth. Only
// round what `isNew` says was just drawn, when asked.
const RIM_ALPHA = 1;
export const SOLID = 140;
let solid = new Uint8Array(0);
export const rim = (
	d: Uint8ClampedArray,
	w: number,
	h: number,
	isNew?: (i: number) => boolean,
	// (Only round what is in this box: nothing is drawn outside it.)
	box?: Box,
) => {
	if (solid.length < w * h) {
		solid = new Uint8Array(w * h * 2);
	}
	const bx0 = box ? Math.max(0, box.x0 - 1) : 0;
	const by0 = box ? Math.max(0, box.y0 - 1) : 0;
	const bx1 = box ? Math.min(w - 1, box.x1 + 1) : w - 1;
	const by1 = box ? Math.min(h - 1, box.y1 + 1) : h - 1;
	// (What is solid a pixel further out too: the rim's edge asks.)
	for (let y = Math.max(0, by0 - 1); y <= Math.min(h - 1, by1 + 1); y++) {
		for (let x = Math.max(0, bx0 - 1); x <= Math.min(w - 1, bx1 + 1); x++) {
			const i = y * w + x;
			solid[i] = d[i * 4 + 3]! >= SOLID && (!isNew || isNew(i)) ? 1 : 0;
		}
	}
	for (let y = by0; y <= by1; y++) {
		for (let x = bx0; x <= bx1; x++) {
			const i = y * w + x;
			const a = d[i * 4 + 3]! / 255;
			if (a * 255 >= SOLID) {
				continue;
			}
			if (
				(x > 0 && solid[i - 1]) ||
				(x < w - 1 && solid[i + 1]) ||
				(y > 0 && solid[i - w]) ||
				(y < h - 1 && solid[i + w])
			) {
				// What is there, over the rim.
				const b = RIM_ALPHA * (1 - a);
				const out = a + b;
				for (let c = 0; c < 3; c++) {
					d[i * 4 + c] = (d[i * 4 + c]! * a + OUTLINE[c]! * b) / out;
				}
				d[i * 4 + 3] = out * 255;
			}
		}
	}
};

// SPRITES ARE DRAWN ONCE AND KEPT.
//
// Like a sprite game's, his animation runs in frames - a dozen to a stride
// or a loop, twenty across a jump shot - and he turns in 24 directions, so
// the same few pictures come round again and again. Each is made the first
// time it is needed and kept; after that a player costs one image copy. He
// still glides across the floor smoothly - only his pose steps, the way
// pixel art does.
//
// Each is kept trimmed to what is drawn of him, not the whole box he might
// reach into - and only so many of them, let go of the moment they are done
// with: they are pictures on the graphics card. (Thousands there, each its
// own picture - and thrown away by the thousand each time the picture
// changed size - took the whole browser down: every window black. Kept in
// plain memory instead, every one drawn has to be copied over to the card
// again and again, and the game slows to a crawl.)
type Box = { x0: number; y0: number; x1: number; y1: number };
// A picture kept: a canvas made on the page, or one made ready by a hand
// off the page's thread (see farm.ts) - handed over as is, nothing of it
// for the page to do.
export type Picture = PicCanvas | ImageBitmap;
// Its memory let go of now.
export const letGo = (p: Picture) => {
	if ("close" in p) {
		p.close();
	} else {
		p.width = 0;
		p.height = 0;
	}
};
export type Kept = {
	canvas: Picture;
	w: number;
	h: number;
	// From where he stands, on the picture.
	dx: number;
	dy: number;
	// His shadow's shape, in the canvas under his picture (see keepPixels):
	// how big.
	dark?: { w: number; h: number };
};
export type SpriteCache = {
	kept: Map<string, Kept>;
	// All of them together, in pixels.
	area: number;
	// Each look's number in the keys (a court player's, or a football
	// player's - see field3d/sprite.ts).
	ids: WeakMap<object, number>;
	next: number;
	// With time to spare on the device, his poses in finer steps - twice as
	// many frames, turns and steps of a blend - so he moves the more smoothly
	// (Court3D decides, by how long a frame takes to draw).
	fine?: boolean;
	// SO MUCH A FRAME. The frame being drawn (see startFrame), and the time
	// spent on new pictures in it (ms). Once that is more than `budget`, a
	// man with no picture yet for his new pose is drawn one more frame in
	// the one he had - a few frames behind at most - and gets his new one
	// as soon as there is time: a frame that would have taken too long,
	// taken in several.
	frame: number;
	spent: number;
	budget?: number;
	// The picture as good as black (dipped between clips): more time a
	// frame, and once that is spent a man with no picture yet at all is
	// left out of the frame rather than all of them made in one - and how
	// many were (see Court3D, which holds the black till none are). All
	// black, nothing of the frame is drawn (see drawFrame): all its time
	// goes on new pictures, more still.
	dark?: boolean;
	black?: boolean;
	skipped: number;
	// How fast the moment drawn moves on, to the wall clock's (1 at real
	// speed; a slow-motion replay less): poses come round that much more
	// slowly, and a man may be drawn as he was for that many more frames.
	pace?: number;
	// Each man's picture last drawn (by who he is - see Plan.who): the
	// frame, how many frames behind his pose it was then, his size in it and
	// whether the ball was in his hands in it.
	last: Map<
		number,
		{ kept: Kept; frame: number; behind: number; scale: number; held?: boolean }
	>;
	// This frame's plan for each man made ready (see prepareSprites).
	plans: Map<PlayerState, Plan>;
	// Hands off the page's own thread to make new pictures on (see farm.ts),
	// if there are any to be had - and whether the cache is done with (let
	// go of: nothing more to be kept in it).
	farm?: Farm;
	done?: boolean;
	// IN CLOSE ON ONE MAN ALONE (the gear preview): never made coarser in
	// close (see pxForScale) - his box cut down to the picture, and a little
	// round it, instead: what is off it is never made.
	close?: boolean;
	// How many pixels of pictures it may keep, if not KEEP_AREA: a turn of
	// him in close, every one of its steps (see GearPreview.tsx).
	most?: number;
};

// HOW HE IS MADE, in plain numbers - the camera, his pose stepped to the
// sprite's frames, his build, the box on the picture he is drawn in and
// where he stands - so a worker can sculpt him as readily as the page can.
export type Job = {
	cam: Camera;
	st: PlayerState;
	body: Body;
	px: number;
	left: number;
	right: number;
	upper: number;
	lower: number;
	lift: number;
	baseX: number;
	baseY: number;
};
// A man sculpted off the page's thread (see shape), for the page to
// finish: the job and look it was for, and whose it is (see Plan.who), the
// frame it was asked for in and his size then.
export type Made = {
	key: string;
	shaped: Done;
	job: Job;
	look: Look;
	id: number;
	frame: number;
	scale: number;
	held: boolean;
};
// Workers that sculpt men for the page (see farm.ts).
export type Farm = {
	// Takes on sculpting this picture for the cache, if it can now (false:
	// it can't - it is made here or not at all).
	ask: (
		cache: SpriteCache,
		key: string,
		job: Job,
		look: Look,
		whose: { id: number; frame: number; scale: number; held: boolean },
	) => boolean;
	// Whether it is still being made.
	busy: (cache: SpriteCache, key: string) => boolean;
	// The pictures made for the cache since last asked.
	take: (cache: SpriteCache) => Made[];
};
// How many frames in a row a man may be drawn as he was; and how much
// more time a frame may take on new pictures while the picture is black.
const MAX_BEHIND = 3;
const DARK_BUDGET = 8;
const BLACK_BUDGET = 16;
export const makeSpriteCache = (): SpriteCache => ({
	kept: new Map(),
	area: 0,
	ids: new WeakMap(),
	next: 0,
	frame: 0,
	spent: 0,
	skipped: 0,
	last: new Map(),
	plans: new Map(),
});
// A new frame: none of its time spent yet.
export const startFrame = (cache: SpriteCache) => {
	cache.frame += 1;
	cache.spent = 0;
	cache.skipped = 0;
	cache.plans.clear();
};
const KEEP = 2400;
// And no more than this many pixels of them (four bytes each): beyond about
// this, more kept hardly saves drawing any.
const KEEP_AREA = 8_000_000;
// Done with: its memory let go of now, not whenever the page next tidies up
// - and nothing still to be drawn from it as the last picture of a man.
const drop = (cache: SpriteCache, k: Kept) => {
	cache.area -= k.w * k.h;
	for (const [id, was] of cache.last) {
		if (was.kept === k) {
			cache.last.delete(id);
		}
	}
	letGo(k.canvas);
};
// Every one of them let go of: the cache is done with (a new size, the game
// off the screen).
export const releaseSprites = (cache: SpriteCache) => {
	for (const k of cache.kept.values()) {
		letGo(k.canvas);
	}
	cache.kept.clear();
	cache.last.clear();
	cache.area = 0;
	cache.done = true;
};
export const keep = (
	cache: SpriteCache,
	key: string,
	from: PicCanvas,
	fx: number,
	fy: number,
	w: number,
	h: number,
	dx: number,
	dy: number,
): Kept => {
	// Copied over as pixels, not drawn: a sheet drawn from is held on to as
	// it was until the picture it was drawn into is next painted, so the
	// next man sculpted on it waited while all of it was copied - and it is
	// as big as the biggest man ever drawn on it (a close-up replay's: a
	// couple of million pixels, every new pose after it). (A sheet with a
	// picture on it we may not read - a face from another site - can only
	// be drawn from.)
	const canvas = makeCanvas();
	canvas.width = w;
	canvas.height = h;
	const into = pen2d(canvas)!;
	let pixels: ImageData | undefined;
	try {
		pixels = pen2d(from)!.getImageData(fx, fy, w, h);
	} catch {
		pixels = undefined;
	}
	if (pixels) {
		into.putImageData(pixels, 0, 0);
	} else {
		into.drawImage(from, fx, fy, w, h, 0, 0, w, h);
	}
	return remember(cache, key, { canvas, w, h, dx, dy });
};
// A picture kept as the pixels it was finished in (see finishPixels - and
// field3d/sprite.ts).
export const keepPixels = (
	cache: SpriteCache,
	key: string,
	pixels: ImageData,
	dx: number,
	dy: number,
): Kept => {
	const { all, dark } = withDark(pixels);
	return remember(cache, key, {
		canvas: canvasOf(all, pixels.height, dark),
		w: pixels.width,
		h: pixels.height,
		dx,
		dy,
		dark,
	});
};
// A picture's pixels made a canvas - just his own pixels, and his shadow's
// shape's under them (the rest of the rows under him is clear).
const canvasOf = (
	all: ImageData,
	h: number,
	dark?: { w: number; h: number },
): PicCanvas => {
	const canvas = makeCanvas();
	canvas.width = all.width;
	canvas.height = all.height;
	const g = pen2d(canvas)!;
	g.putImageData(all, 0, 0, 0, 0, all.width, h);
	if (dark) {
		g.putImageData(all, 0, 0, 0, h, dark.w, dark.h);
	}
	return canvas;
};
// His picture's pixels and under them his shadow's shape, a third the size -
// black, as solid as he is over each patch of him - as one picture: one
// canvas made a new picture, not two (see darkOf).
export const withDark = (
	pixels: ImageData,
): { all: ImageData; dark: { w: number; h: number } } => {
	const w = pixels.width;
	const h = pixels.height;
	const dw = Math.max(1, Math.ceil(w / DARK_SCALE));
	const dh = Math.max(1, Math.ceil(h / DARK_SCALE));
	const all = new ImageData(w, h + dh);
	const src = pixels.data;
	const dst = all.data;
	dst.set(src);
	const at = w * h * 4;
	for (let j = 0; j < dh; j++) {
		const y1 = Math.min(h, (j + 1) * DARK_SCALE);
		for (let i = 0; i < dw; i++) {
			const x1 = Math.min(w, (i + 1) * DARK_SCALE);
			let a = 0;
			let n = 0;
			for (let y = j * DARK_SCALE; y < y1; y++) {
				for (let x = i * DARK_SCALE; x < x1; x++) {
					a += src[(y * w + x) * 4 + 3]!;
					n++;
				}
			}
			dst[at + (j * w + i) * 4 + 3] = n ? a / n : 0;
		}
	}
	return { all, dark: { w: dw, h: dh } };
};
const remember = (cache: SpriteCache, key: string, k: Kept): Kept => {
	cache.kept.set(key, k);
	cache.area += k.w * k.h;
	// The oldest go first.
	for (const [old, o] of cache.kept) {
		if (
			o === k ||
			(cache.kept.size <= KEEP && cache.area <= (cache.most ?? KEEP_AREA))
		) {
			break;
		}
		cache.kept.delete(old);
		drop(cache, o);
	}
	return k;
};
// A reflection's bands, from the floor up: how much of his height each
// takes, and how strongly it shows (the rest, too faint to be worth
// drawing).
export const SHINE_BANDS: [number, number][] = [
	[0.3, 1],
	[0.35, 0.45],
];
// HIS SHADOWS ON THE FLOOR, cast toward the camera by the banks of lights
// over the far stands: his own shape laid down from his feet, faint - one
// each way, so many lights as there are (lean across, and how much of his
// height it runs out over the floor). Off the floor, they come away from
// his feet and fade.
export const CASTS: [number, number][] = [
	[-0.55, 0.2],
	[0.55, 0.2],
];
export const CAST_ALPHA = 0.13;
// Any one shadow: its lean, its run and how dark it is - the lights' (see
// CASTS), or a low sun's (see field3d's sunCasts).
export type Cast = { lean: number; run: number; alpha: number };
export const LIGHT_CASTS: Cast[] = CASTS.map(([lean, run]) => ({
	lean,
	run,
	alpha: CAST_ALPHA,
}));
// His shape all in black, for his shadows - a third the size of his
// picture (a ninth of the memory), and drawn back up soft-edged, as a
// shadow is: made the first time it is wanted, let go with his picture.
const DARK_SCALE = 3;
const darks = new WeakMap<Picture, PicCanvas>();
const darkOf = (
	k: Kept,
):
	| { img: Picture; sx: number; sy: number; sw: number; sh: number }
	| undefined => {
	if (k.dark) {
		return { img: k.canvas, sx: 0, sy: k.h, sw: k.dark.w, sh: k.dark.h };
	}
	const old = darkCanvasOf(k);
	return old
		? { img: old, sx: 0, sy: 0, sw: old.width, sh: old.height }
		: undefined;
};
const darkCanvasOf = (k: Kept): PicCanvas | undefined => {
	let d = darks.get(k.canvas);
	if (d) {
		return d;
	}
	if (!canvasHere()) {
		return undefined;
	}
	d = makeCanvas();
	d.width = Math.max(1, Math.ceil(k.canvas.width / DARK_SCALE));
	d.height = Math.max(1, Math.ceil(k.canvas.height / DARK_SCALE));
	const g = pen2d(d);
	if (!g) {
		return undefined;
	}
	g.drawImage(k.canvas, 0, 0, d.width, d.height);
	g.globalCompositeOperation = "source-in";
	g.fillStyle = "#000";
	g.fillRect(0, 0, d.width, d.height);
	darks.set(k.canvas, d);
	return d;
};
// His shadows (see Cast), stood where he is drawn at (x, y) with the floor
// under him at floorY on the picture: his shape laid down from his feet,
// faint - and, up off the floor, coming away from his feet and fading, gone
// by his own height up.
export const castShadows = (
	ctx: PicPen,
	k: Kept,
	x: number,
	y: number,
	px: number,
	floorY: number,
	casts: Cast[],
) => {
	const dark = k.canvas.width > 0 ? darkOf(k) : undefined;
	if (!dark) {
		return;
	}
	const alpha = ctx.globalAlpha;
	const smoothing = ctx.imageSmoothingEnabled;
	const m = ctx.getTransform();
	const floor = Math.round(floorY);
	const X = Math.round(x + k.dx);
	const Y = Math.round(y + k.dy);
	const up = Math.max(0, floor - (Y + k.h * px));
	const fade = Math.max(0, 1 - up / (k.h * px));
	if (fade <= 0) {
		return;
	}
	ctx.imageSmoothingEnabled = true;
	for (const { lean, run, alpha: dark0 } of casts) {
		ctx.globalAlpha = alpha * dark0 * fade;
		// From where he is drawn, upright, to where it falls: as far out over
		// the floor below his feet as he is up over them, by `run`.
		ctx.transform(1, 0, -lean, -run, lean * floor, floor * (1 + run));
		ctx.drawImage(
			dark.img,
			dark.sx,
			dark.sy,
			dark.sw,
			dark.sh,
			X,
			Y,
			k.w * px,
			k.h * px,
		);
		ctx.setTransform(m);
	}
	ctx.imageSmoothingEnabled = smoothing;
	ctx.globalAlpha = alpha;
};

export const stamp = (
	ctx: PicPen,
	k: Kept,
	x: number,
	y: number,
	px: number,
	// His shadows and his reflection in the floor first: how strong, and
	// where the floor under him is on the picture.
	shine?: { alpha: number; floorY: number },
) => {
	if (k.canvas.width === 0) {
		return;
	}
	const smoothing = ctx.imageSmoothingEnabled;
	ctx.imageSmoothingEnabled = false;
	if (shine) {
		castShadows(ctx, k, x, y, px, shine.floorY, LIGHT_CASTS);
	}
	if (shine) {
		// Upside down from the floor under him - as far under it as he is
		// over it - and fading away from it in steps: his feet plain in it,
		// his head hardly.
		const alpha = ctx.globalAlpha;
		const m = ctx.getTransform();
		ctx.transform(1, 0, 0, -1, 0, 2 * Math.round(shine.floorY));
		const X = Math.round(x + k.dx);
		const Y = Math.round(y + k.dy);
		let below = k.h;
		for (const [share, fade] of SHINE_BANDS) {
			const rows = Math.min(below, Math.ceil(k.h * share));
			if (rows <= 0) {
				break;
			}
			below -= rows;
			ctx.globalAlpha = alpha * shine.alpha * fade;
			ctx.drawImage(
				k.canvas,
				0,
				below,
				k.w,
				rows,
				X,
				Y + below * px,
				k.w * px,
				rows * px,
			);
		}
		ctx.setTransform(m);
		ctx.globalAlpha = alpha;
	}
	ctx.drawImage(
		k.canvas,
		0,
		0,
		k.w,
		k.h,
		Math.round(x + k.dx),
		Math.round(y + k.dy),
		k.w * px,
		k.h * px,
	);
	ctx.imageSmoothingEnabled = smoothing;
};
const CYCLE_FRAMES = 12;
// Steps through a bounce for the dribbling hand.
const DRIBBLE_FRAMES = 8;
const ACT_FRAMES = 20;
const TURNS = 24;
// The ball's turn in his hands (see stepped).
const FACE_STEP = (Math.PI * 2) / 48;
// How many times finer, with time to spare.
const FINE = 2;

type Steps = {
	cycle: number;
	dribble: number;
	act: number;
	turns: number;
	// A blend (or the hands closing on the ball) in so many steps, an arm
	// saying something in so many, and his hips' turn to so many degrees.
	blend: number;
	arm: number;
	legs: number;
};
// (Coarse steps only where a picture is drawn again and again: a man
// sat on the bench, stood at the table. On the floor, a man's picture is
// made anew nearly every frame whatever the steps - something of his pose
// changes every frame - so stepping his moves coarsely saved next to no
// time, and showed: limbs moving in ticks, a blend in four jumps, a turn in
// fifteen-degree snaps. See SMOOTH_STEPS.)
const COARSE_STEPS: Steps = {
	cycle: CYCLE_FRAMES,
	dribble: DRIBBLE_FRAMES,
	act: ACT_FRAMES,
	turns: TURNS,
	blend: 4,
	arm: 3,
	legs: 8,
};
const FINE_STEPS: Steps = {
	cycle: CYCLE_FRAMES * FINE,
	dribble: DRIBBLE_FRAMES * FINE,
	act: ACT_FRAMES * FINE,
	turns: TURNS * FINE,
	blend: 4 * FINE,
	arm: 3 * FINE,
	legs: 8 / FINE,
};

// Out on the floor (feet; a step or two past its lines counts) - not sat on
// the bench or stood at the table along its sides.
const onFloor = (st: PlayerState): boolean =>
	st.x > -3 && st.x < 97 && st.y > -1.5 && st.y < 51.5;

// A move's frame: an act stepped through its frames (a long one - a dunk -
// gets more, so its quickest part, the slam, still shows), a cycle or a loop
// through its dozen.
// An idle loop slower than this (times round a second) - a man sat on the
// bench breathing, stood shifting his weight, a photographer crouched at the
// baseline - moves so little and so slowly that it is drawn in two frames to
// each of its poses rather than a stride's dozen to the loop: it looks the
// same, and each frame of it is one more picture of him to make at every
// turn and size he is seen at (sat on the bench, about one picture in six).
const SLOW_LOOP = 0.35;
const frameOf = (anim: AnimName, phase: number, k: Steps): number => {
	const a = ANIMS[anim];
	const frames = Math.max(k.act, a.n * 2 * (k.act / ACT_FRAMES));
	if (a.kind === "act") {
		return (
			Math.round(Math.min(1, Math.max(0, phase)) * (frames - 1)) / (frames - 1)
		);
	}
	const cycle =
		a.kind === "loop" && a.fps / a.n < SLOW_LOOP
			? Math.min(k.cycle, Math.max(4, 2 * a.n) * (k.cycle / CYCLE_FRAMES))
			: k.cycle;
	return Math.floor((((phase % 1) + 1) % 1) * cycle) / cycle;
};
const dribbleFrame = (d: number | undefined, k: Steps) =>
	d === undefined ? undefined : Math.floor(d * k.dribble) / k.dribble;
// Hands coming up for a pass, in a few steps.
const targetFrame = (t: number | undefined, k: Steps) =>
	t ? Math.ceil(t * k.arm) / k.arm : undefined;

// An arm saying something, in steps: its angles to a few degrees, how far
// into it in thirds (or finer).
const armSteps = (a: PlayerState["arm"], k: Steps): PlayerState["arm"] => {
	if (!a) {
		return undefined;
	}
	const w = a.w > 0.12 ? Math.max(1, Math.round(a.w * k.arm)) / k.arm : 0;
	const f = k.arm / 3;
	const by = (v: number, step: number) =>
		Math.round(v / (step / f)) * (step / f);
	return w > 0
		? {
				hand: a.hand,
				sh: by(a.sh, 6),
				el: by(a.el, 8),
				ab: by(a.ab, 10),
				wr: by(a.wr, 10),
				w,
				...(a.point ? { point: true } : {}),
				...(a.tuck ? { tuck: Math.round(a.tuck * 4) / 4 } : {}),
				...(a.grip ? { grip: a.grip } : {}),
				...(a.both ? { both: true } : {}),
				...(a.hips ? { hips: true } : {}),
				...(a.as
					? { as: { ...a.as, phase: Math.round(a.as.phase * 12) / 12 } }
					: {}),
				...(a.other
					? {
							other: {
								...a.other,
								sh: by(a.other.sh, 6),
								el: by(a.other.el, 8),
								ab: by(a.other.ab, 10),
								wr: by(a.other.wr, 10),
								w: Math.round(a.other.w * 4) / 4,
							},
						}
					: {}),
				...(a.yell ? { yell: Math.round(a.yell * 4) / 4 } : {}),
			}
		: undefined;
};

// Shuffling, the way he goes, in steps.
const wayStep = (w: [number, number], k: Steps): [number, number] => {
	const n = 40 / k.legs;
	return [Math.round(w[0] * n) / n, Math.round(w[1] * n) / n];
};
// A move he is easing out of, in steps (and the one it was easing out of).
const blendStep = (v: number, k: Steps) =>
	v > 0.12
		? Math.min(k.blend - 1, Math.max(1, Math.round(v * k.blend))) / k.blend
		: 0;
// Short steps, getting going or pulling up (see shortSteps): each leg's
// stride in sixths of a full one.
const LEN_STEPS = 4;
const lenStep = (
	len: [number, number] | undefined,
): [number, number] | undefined => {
	if (!len) {
		return undefined;
	}
	const by = (x: number) => Math.max(1, Math.round(x * LEN_STEPS)) / LEN_STEPS;
	const r = by(len[0]);
	const l = by(len[1]);
	return r >= 1 && l >= 1 ? undefined : [r, l];
};
// His legs on a stride, in the stride's frames and the blend's steps.
const stepStride = (s: Stride, k: Steps): Stride => {
	const len = lenStep(s.len);
	return {
		anim: s.anim,
		phase: frameOf(s.anim, s.phase, k),
		w: Math.round(s.w * k.blend) / k.blend,
		...(len ? { len } : {}),
	};
};
const pushKey = (p: { f: number; s: number; u: number } | undefined): string =>
	p
		? `${Math.round(p.f * 10)},${Math.round(p.s * 10)},${Math.round(p.u * 10)}`
		: "";
const strideKey = (s: Stride | undefined): string =>
	s ? `s${s.anim}${s.phase}~${s.w}${s.len ? `~${s.len}` : ""}` : "";
const stepBlend = (f: Blend, w: number, k: Steps): Blend => {
	const g = f.from;
	const gw = g ? blendStep(g.w, k) : 0;
	const len = lenStep(f.stepLen);
	return {
		anim: f.anim,
		phase: frameOf(f.anim, f.phase, k),
		...(f.step ? { step: true as const } : {}),
		...(f.paced ? { paced: true as const } : {}),
		...(len ? { stepLen: len } : {}),
		dribble: dribbleFrame(f.dribble, k),
		dribbleHand: f.dribbleHand,
		...(f.dribbleFrom ? { dribbleFrom: f.dribbleFrom } : {}),
		...(f.dribbleBy ? { dribbleBy: f.dribbleBy } : {}),
		...(f.tight ? { tight: Math.round(f.tight * k.blend) / k.blend } : {}),
		...(f.low ? { low: Math.round(f.low * 4) / 4 } : {}),
		...(f.calm ? { calm: Math.round(f.calm * 4) / 4 } : {}),
		...(f.stride ? { stride: stepStride(f.stride, k) } : {}),
		...(f.held ? { held: true } : {}),
		target: targetFrame(f.target, k),
		...(f.mirror ? { mirror: true } : {}),
		w,
		...(f.arms === undefined ? {} : { arms: blendStep(f.arms, k) }),
		...(f.down ? { down: Math.round(f.down * k.blend) / k.blend } : {}),
		...(f.way === undefined ? {} : { way: wayStep(f.way, k) }),
		...(footSteps(f.feet, k) ? { feet: footSteps(f.feet, k) } : {}),
		...(driveStep(f.drive, k) ? { drive: driveStep(f.drive, k) } : {}),
		...(f.pivot === undefined
			? {}
			: {
					pivot: [
						Math.round(f.pivot[0] / k.legs) * k.legs,
						Math.round(f.pivot[1] / k.legs) * k.legs,
						Math.round(f.pivot[2] * k.blend) / k.blend,
						Math.round(f.pivot[3] * k.blend) / k.blend,
					] as [number, number, number, number],
				}),
		...(g && gw > 0 ? { from: stepBlend(g, gw, k) } : {}),
		...(g && gw > 0 && slipStep(f.slip) ? { slip: slipStep(f.slip) } : {}),
	};
};
// Each foot's own turn on top of his legs' (see lock), to as many degrees as
// his hips' - none, if neither turns that far.
const footSteps = (
	feet: [number, number] | undefined,
	k: Steps,
): [number, number] | undefined => {
	if (!feet) {
		return undefined;
	}
	const out = feet.map((d) => Math.round(d / k.legs) * k.legs || 0) as [
		number,
		number,
	];
	return out[0] === 0 && out[1] === 0 ? undefined : out;
};
// A foot left behind stepping over (see slipOf), to a few hundredths of a
// foot.
const SLIP_STEP = 0.05;
const slipStep = (
	sl: [number, number] | undefined,
): [number, number] | undefined => {
	if (!sl) {
		return undefined;
	}
	const out = sl.map((d) => Math.round(d / SLIP_STEP) * SLIP_STEP || 0) as [
		number,
		number,
	];
	return out[0] || out[1] ? out : undefined;
};
const lookStep = (d: number | undefined, k: Steps) =>
	d
		? Math.round(d / (360 / k.turns)) * (360 / k.turns) || undefined
		: undefined;
// How hard he is going at it, in steps.
const driveStep = (d: number | undefined, k: Steps) =>
	d ? Math.round(d * k.arm) / k.arm || undefined : undefined;
// (His arms on another man, near enough: see embrace.ts.)
const handKey = (h: HandOn | undefined): string =>
	h
		? [h.at.f, h.at.s, h.at.u, h.elbow.s, h.elbow.u, h.w]
				.map((v) => Math.round(v * 20))
				.join()
		: "";
const holdKey = (h: HoldOn): string =>
	`G${Math.round(h.lean)},${Math.round(h.knee)},${Math.round(h.nod)};${handKey(h.R)};${handKey(h.L)}`;
const blendKey = (f: Blend): string =>
	`${f.anim}${f.mirror ? "m" : ""}${f.phase}${f.stepLen ? `l${f.stepLen}` : ""}${f.dribble ?? ""}${f.dribbleHand ?? ""}${f.dribbleFrom ?? ""}${f.dribbleBy ?? ""}${f.tight ? `t${f.tight}` : ""}${f.low ? `o${f.low}` : ""}${f.calm ? `e${f.calm}` : ""}${strideKey(f.stride)}${f.held ? "h" : ""}${f.target ?? ""}~${f.w}~${f.arms ?? ""}~${f.turns ?? ""}~${f.pivot ?? ""}~${f.down ?? ""}~${f.way ?? ""}~${f.feet ?? ""}~${f.drive ?? ""}${f.step ? "~st" : ""}${f.paced ? "~pc" : ""}${f.slip ? `~s${f.slip}` : ""}${f.from ? `<${blendKey(f.from)}` : ""}`;

// The pose he is drawn in: his own, stepped to the sprite's frames and turns
// - and, easing out of his last move, a few steps of that.
const stepped = (st: PlayerState, k: Steps) => {
	const turn = Math.round(st.yaw / ((Math.PI * 2) / k.turns));
	const f = st.from;
	const w = f ? blendStep(f.w, k) : 0;
	return {
		arm: armSteps(st.arm, k),
		// His hips' turn to a few degrees; his hands closing on the ball in
		// steps.
		legs:
			st.legs === undefined ? undefined : Math.round(st.legs / k.legs) * k.legs,
		// Shuffling, the way he goes, the same.
		way: st.way === undefined ? undefined : wayStep(st.way, k),
		// Each leg turned on its own, and a foot up stepping round, the same.
		pivot:
			st.pivot === undefined
				? undefined
				: ([
						Math.round(st.pivot[0] / k.legs) * k.legs,
						Math.round(st.pivot[1] / k.legs) * k.legs,
						Math.round(st.pivot[2] * k.blend) / k.blend,
						Math.round(st.pivot[3] * k.blend) / k.blend,
					] as [number, number, number, number]),
		grip:
			st.grip === undefined
				? undefined
				: Math.floor(st.grip * k.blend) / k.blend,
		phase: frameOf(st.anim, st.phase, k),
		stepLen: lenStep(st.stepLen),
		drive: driveStep(st.drive, k),
		// All of him tipped over his feet, to a degree and a half.
		over: st.over
			? ([
					Math.round(st.over[0] / 1.5) * 1.5,
					Math.round(st.over[1] / 1.5) * 1.5,
				] as [number, number])
			: undefined,
		// And his chest on past it.
		chest: st.chest
			? ([
					Math.round(st.chest[0] / 1.5) * 1.5,
					Math.round(st.chest[1] / 1.5) * 1.5,
					Math.round(st.chest[2] * 4) / 4,
				] as [number, number, number])
			: undefined,
		// His lean into a turn, the same.
		bank: st.bank
			? Math.round(st.bank * k.arm * 2) / (k.arm * 2) || undefined
			: undefined,
		// How far up off the floor he is, for his legs hanging under him: on
		// it, just off it, or up. (Stood up on a stage: on it - see
		// PlayerState.aloft.)
		aloft: Math.ceil((st.aloft ?? aloftAt(st.z)) * 2) / 2,
		// Each foot down pointing where it came down, the same.
		lock: footSteps(st.lock, k),
		slip: f && w > 0 ? slipStep(st.slip) : undefined,
		// His head turned to the ball, in the turns he is drawn in.
		look: lookStep(st.look, k),
		turn: ((turn % k.turns) + k.turns) % k.turns,
		yaw: (turn * Math.PI * 2) / k.turns,
		dribble: dribbleFrame(st.dribble, k),
		// His dribble kept in by his hip, in steps.
		tight: st.tight ? Math.round(st.tight * k.blend) / k.blend : undefined,
		low: st.low ? Math.round(st.low * 4) / 4 : undefined,
		// How easy he is about his dribble, the same.
		calm: st.calm ? Math.round(st.calm * 4) / 4 || undefined : undefined,
		// The room in front of him to lean into, to a quarter of a foot.
		room: st.room === undefined ? undefined : Math.round(st.room * 4) / 4,
		// And to his left and right, the same.
		roomSide: st.roomSide
			? ([
					Math.round(st.roomSide[0] * 4) / 4,
					Math.round(st.roomSide[1] * 4) / 4,
				] as const)
			: undefined,
		// Each arm drawn in off a man next to him, in quarters.
		armsIn: st.armsIn
			? ([
					Math.round(st.armsIn[0] * 4) / 4,
					Math.round(st.armsIn[1] * 4) / 4,
				] as [number, number])
			: undefined,
		stride: st.stride ? stepStride(st.stride, k) : undefined,
		target: targetFrame(st.target, k),
		down: st.down ? Math.round(st.down * k.blend) / k.blend : undefined,
		// The way the ball in his hands faces round from him, in steps.
		face:
			st.holding && st.ballFace !== undefined
				? (Math.round(st.ballFace / FACE_STEP) * FACE_STEP) % (Math.PI * 2)
				: undefined,
		from:
			f && (w > 0 || (f.arms ?? 0) > 0)
				? {
						...stepBlend(f, w, k),
						// Each leg's turn as the move he is easing out of has it,
						// the way he faces now, to a few degrees.
						turns: ([0, 1] as const).map(
							(i) =>
								Math.round(legTurnFrom(f, i, st.yaw, st.anim) / k.legs) *
								k.legs,
						) as [number, number],
					}
				: undefined,
	};
};

// Where he is drawn this frame and in which picture: worked out once a
// frame (see prepareSprites), used again when he is drawn.
// What drawing a man takes this frame, any sport's (see each sport's
// planOf): where he stands on the picture and how high off it he is drawn,
// his size on it in steps of 4%, whether the ball is drawn with him, who he
// is, and his picture's key in the cache (with one). And how it went: his
// new picture being made off the page's thread (drawn as he was
// meanwhile), or him left out of a black frame. Off where the eye is (on a
// bench, a sideline): made after the men in the play - and, `patience`,
// drawn as he was for so many frames at the most (MAX_BEHIND if not said).
export type SpritePlan = {
	base: Projected;
	lift: number;
	scale: number;
	held: boolean;
	who: number;
	key?: string;
	farmed?: boolean;
	leftOut?: boolean;
	off?: boolean;
	patience?: number;
};
type Plan = SpritePlan & {
	// Screen pixels to each of his picture's (see pxForScale).
	px: number;
	left: number;
	right: number;
	upper: number;
	lower: number;
	pose: ReturnType<typeof stepped>;
	// His look's number in the cache (in his pictures' keys). (Who he is -
	// `who`, his pid - is what the picture he was last drawn in is kept by,
	// whatever he looked like in it: so a new look - his face come in, the
	// warm-up top off - is made as any new pose of his is, not all at once
	// on the page.)
	id: number;
};

// Whether any of him as posed - his joints, with room round them for his
// head, hands, feet and clothes (feet) - is on the picture.
const POSED_ROOM = 0.7;
const posedOnScreen = (
	cam: Camera,
	st: PlayerState,
	body: Body,
	pose: ReturnType<typeof stepped>,
) => {
	const at = steppedSt(st, pose);
	const sk = skeleton(body, poseOf(at));
	const room = (body.drawnR ?? body.headR) + POSED_ROOM;
	let x0 = Infinity;
	let x1 = -Infinity;
	let y0 = Infinity;
	let y1 = -Infinity;
	const add = (v: V3) => {
		const p = project(cam, bodyPoint(at, v));
		const r = room * p.k;
		x0 = Math.min(x0, p.x - r);
		x1 = Math.max(x1, p.x + r);
		y0 = Math.min(y0, p.y - r);
		y1 = Math.max(y1, p.y + r);
	};
	add(sk.head);
	add(sk.chest);
	add(sk.pelvis);
	for (const l of [sk.armR, sk.armL, sk.legR, sk.legL]) {
		add(l.root);
		add(l.mid);
		add(l.end);
		if (l.tip) {
			add(l.tip);
		}
	}
	return x1 > 0 && x0 < cam.viewW && y1 > 0 && y0 < cam.viewH;
};

// The nearest a man is drawn in front of the camera (feet): any nearer - or
// behind it, a camera down courtside or on the baseline - and he is out of
// the picture, not drawn up huge across it.
const NEAR_FT = 3;
// IN CLOSE, COARSER: a man's picture is never made at more than this many
// of its pixels to a foot of him - past it, each of its pixels is two (or
// more) of the screen's. In close on a man (the starting lineups, a replay
// from down low) he would otherwise be made bigger than the whole picture,
// and the graphics card's sheets for him (see sculptGl.ts, meshGl.ts) and
// each hand's - grown to fit, never let go - took a phone past what it
// will give a page: the page crashed. At this, his picture's box (room for
// his arms up over his head) stays about the size the game's own men take
// on a phone, and a little over twice it elsewhere.
const MAX_K = coarseHere() ? 42 : 86;
export const pxForScale = (scale: number): number => {
	const k = 1.04 ** scale;
	return k <= MAX_K ? 1 : Math.ceil(k / MAX_K);
};
const planOf = (
	cam: Camera,
	st: PlayerState,
	body: Body,
	look: Look,
	px0: number,
	cache?: SpriteCache,
): Plan | undefined => {
	// Behind a camera down on the floor, or right up against it: not in the
	// picture (see NEAR_FT).
	if (depthOf(cam, { x: st.x, y: st.y, z: 0 }) < NEAR_FT) {
		return undefined;
	}
	const base = project(cam, { x: st.x, y: st.y, z: 0 });
	const k = base.k;
	// Room for him wherever his arms and feet go: a box round where he stands
	// (and, up in the air, that much higher).
	const half = (body.H * 0.62 + 0.6) * k;
	const lift = Math.max(0, st.z) * k;
	const left = base.x - half;
	const right = base.x + half;
	// Arms thrown up over his head reach well over it.
	const upper = base.y - (body.H * 1.4 + 0.5) * k - lift;
	const lower = base.y + 0.9 * k - lift;
	// Nothing of him on the picture: nothing to draw.
	if (right < 0 || left > cam.viewW || lower < 0 || upper > cam.viewH) {
		return undefined;
	}
	// On the floor, smooth steps always (see COARSE_STEPS); elsewhere, as the
	// device has time for.
	const fine = cache?.fine === true || onFloor(st);
	const pose = stepped(st, fine ? FINE_STEPS : COARSE_STEPS);
	// Over the edge of the picture, the box may take it in when he is out of
	// it all the same - a photographer down in front of the stage, under the
	// long lens on the podium, made huge for nothing: where he is as posed.
	if (
		(left < 0 || right > cam.viewW || upper < 0 || lower > cam.viewH) &&
		!posedOnScreen(cam, st, body, pose)
	) {
		return undefined;
	}
	const scale = Math.round(Math.log(k) / Math.log(1.04));
	const close = cache?.close === true;
	const px = close ? px0 : px0 * pxForScale(scale);
	// (In close, cut to the picture: a few pixels over each edge of it.)
	const over = 4 * px;
	const box = close
		? {
				left: Math.max(left, -over),
				right: Math.min(right, cam.viewW + over),
				upper: Math.max(upper, -over),
				lower: Math.min(lower, cam.viewH + over),
			}
		: { left, right, upper, lower };
	const plan: Plan = {
		px,
		base,
		lift,
		...box,
		pose,
		scale,
		held: st.holding === true,
		id: 0,
		who: st.pid,
	};
	if (cache) {
		const known = cache.ids.get(look);
		const id = known ?? cache.next++;
		if (known === undefined) {
			cache.ids.set(look, id);
		}
		const f = pose.from;
		const a = pose.arm;
		plan.id = id;
		plan.key = `${fine ? "f" : ""}${id}|${st.anim}${st.mirror ? "m" : ""}|${pose.phase}${pose.stepLen ? `l${pose.stepLen}` : ""}${pose.drive ? `v${pose.drive}` : ""}${pose.bank ? `z${pose.bank}` : ""}${pose.over ? `j${pose.over[0]},${pose.over[1]}` : ""}${pose.chest ? `C${pose.chest}` : ""}${pose.aloft ? `u${pose.aloft}` : ""}|${pose.turn}|${scale}|${px}|${st.holding ? 1 : 0}${pose.grip ?? ""}|${pose.legs ?? ""}${pose.way === undefined ? "" : `w${pose.way}`}${pose.pivot ? `p${pose.pivot}` : ""}${pose.lock ? `k${pose.lock}` : ""}${pose.slip ? `s${pose.slip}` : ""}${pose.look ? `h${pose.look}` : ""}${pose.down ? `d${pose.down}` : ""}|${pose.dribble ?? ""}${st.dribbleHand ?? ""}${st.dribbleFrom ?? ""}${st.dribbleBy ?? ""}${st.inHand ? `B${Math.round(st.inHand[0] * 50)},${Math.round(st.inHand[1] * 50)}` : ""}${pose.tight ? `t${pose.tight}` : ""}${pose.low ? `o${pose.low}` : ""}${pose.calm ? `e${pose.calm}` : ""}${pose.room === undefined ? "" : `r${pose.room}`}${pose.roomSide ? `R${pose.roomSide[0]},${pose.roomSide[1]}` : ""}${pose.armsIn ? `i${pose.armsIn[0]},${pose.armsIn[1]}` : ""}${strideKey(pose.stride)}|${pose.target ?? ""}${pose.face === undefined ? "" : `q${Math.round(pose.face / FACE_STEP)}`}${st.ballBy ? `b${Math.round(st.ballBy.x * 10)},${Math.round(st.ballBy.y * 10)},${Math.round(st.ballBy.z * 10)}${st.ballBy.held ? "h" : ""}` : ""}${st.palmOn ? `n${st.palmOn.R ? "R" : ""}${st.palmOn.L ? "L" : ""}` : ""}${st.handsOff ? `H${st.handsOff.R ?? ""};${st.handsOff.L ?? ""}` : ""}${st.legsOff ? `G${st.legsOff.R ?? ""};${st.legsOff.L ?? ""}` : ""}${st.keep ? `K${st.keep}` : ""}${st.hold ? holdKey(st.hold) : ""}${st.push ? `P${pushKey(st.push.R)};${pushKey(st.push.L)}` : ""}${st.tap?.rel ? `a${Math.round(st.tap.rel.f * 5)},${Math.round(st.tap.rel.s * 5)},${Math.round(st.tap.rel.u * 5)},${Math.round(st.tap.w * 8)}` : ""}${
			f ? `|${blendKey(f)}` : ""
		}${a ? `|${a.hand}${a.point ? "p" : ""}${a.tuck ? `t${a.tuck}` : ""}${a.grip ?? ""}${a.yell ? `y${a.yell}` : ""}${a.as ? `s${a.as.anim}${a.as.phase}${a.both ? "b" : ""}` : ""}${a.sh},${a.el},${a.ab},${a.wr}~${a.w}${a.other ? `+${a.other.point ? "p" : ""}${a.other.grip ?? ""}${a.other.sh},${a.other.el},${a.other.ab},${a.other.wr}~${a.other.w}` : ""}` : ""}${
			close
				? `|c${Math.round(box.left - base.x)},${Math.round(box.upper - base.y)},${Math.round(box.right - base.x)},${Math.round(box.lower - base.y)}`
				: ""
		}`;
	}
	return plan;
};

// Whether he may be drawn this frame in the picture he had last frame (out
// of time for a new one): if he had one a frame ago, not for too many frames
// already (more in slow motion), and not much bigger or smaller since - no
// lurch at a cut. (Black, a man much bigger or smaller since is left out
// till his picture is made: the picture is held black for him - see
// Court3D - so it comes up with everybody the size he is.) And never with
// the ball in his hands in it when he has let it go, or without it once he
// has it: the ball would be on the picture twice, or not at all.
const asWas = (cache: SpriteCache, plan: SpritePlan) => {
	const was = cache.last.get(plan.who);
	return was &&
		was.behind <
			Math.round(
				(plan.patience ?? MAX_BEHIND) /
					Math.min(1, Math.max(0.35, cache.pace ?? 1)),
			) &&
		was.frame === cache.frame - 1 &&
		Math.abs(was.scale - plan.scale) <= 1 &&
		pxForScale(was.scale) === pxForScale(plan.scale) &&
		(was.held ?? false) === plan.held
		? was
		: undefined;
};
const overBudget = (cache: SpriteCache) =>
	cache.budget !== undefined &&
	cache.spent >=
		cache.budget * (cache.black ? BLACK_BUDGET : cache.dark ? DARK_BUDGET : 1);

// What making his picture for the plan takes (see Job).
// Him as his picture has him: his move, his turn and the rest in their
// steps (see stepped).
const steppedSt = (
	st: PlayerState,
	pose: ReturnType<typeof stepped>,
): PlayerState => ({
	...st,
	phase: pose.phase,
	stepLen: pose.stepLen,
	drive: pose.drive,
	bank: pose.bank,
	over: pose.over,
	chest: pose.chest,
	aloft: pose.aloft,
	yaw: pose.yaw,
	dribble: pose.dribble,
	tight: pose.tight,
	low: pose.low,
	calm: pose.calm,
	room: pose.room,
	roomSide: pose.roomSide,
	armsIn: pose.armsIn,
	stride: pose.stride,
	target: pose.target,
	ballFace: pose.face,
	from: pose.from,
	arm: pose.arm,
	legs: pose.legs,
	way: pose.way,
	pivot: pose.pivot,
	grip: pose.grip,
	down: pose.down,
	lock: pose.lock,
	slip: pose.slip,
	look: pose.look,
});
// (And so, for drawing over him just where a part of him is - his arms
// round someone in front of him, say: see scene.ts.)
export const drawnAs = (st: PlayerState, cache?: SpriteCache): PlayerState =>
	steppedSt(
		st,
		stepped(
			st,
			cache?.fine === true || onFloor(st) ? FINE_STEPS : COARSE_STEPS,
		),
	);

const jobOf = (plan: Plan, cam: Camera, st: PlayerState, body: Body): Job => {
	const { base, lift, left, right, upper, lower, pose, px } = plan;
	return {
		cam,
		// Drawn standing on the floor; a jump only moves the picture up.
		st: { ...steppedSt(st, pose), z: 0 },
		body,
		px,
		left,
		right,
		upper,
		lower,
		lift,
		baseX: base.x,
		baseY: base.y,
	};
};

// HIS BODY, SCULPTED (see sculpt.ts) and rimmed: all of him but his head,
// and nothing but arithmetic - most of the work of a new picture, and done
// as readily in a worker as on the page (see farm.ts). The sheet's box he
// takes (w x h, at ox, oy on the picture) and the part of it with anything
// in it (rx0, ry0, rw x rh); his body's pixels (and an arm in front of his
// face, if one is) - all of the box, or `cut` down to that part, at `at`.
export type Shaped = {
	w: number;
	h: number;
	ox: number;
	oy: number;
	rx0: number;
	ry0: number;
	rw: number;
	rh: number;
	box: Box;
	head: { x: number; y: number; r: number };
	// Where his head is on his body, for the page to draw it there (see
	// finish).
	headAt: V3;
	at: [number, number];
	img: ImageData;
	over?: ImageData;
};
const cutTo = (
	img: ImageData,
	x0: number,
	y0: number,
	w: number,
	h: number,
) => {
	const out = new ImageData(Math.max(1, w), Math.max(1, h));
	for (let y = 0; y < h; y++) {
		const from = ((y0 + y) * img.width + x0) * 4;
		out.data.set(img.data.subarray(from, from + w * 4), y * w * 4);
	}
	return out;
};
export const shape = (job: Job, look: Look, cut = false): Shaped => {
	const { cam, st: posed, body, px, left, right, upper, lower, lift } = job;
	const w = Math.max(4, Math.ceil((right - left) / px) + 2);
	const h = Math.max(4, Math.ceil((lower - upper) / px) + 2);
	// Screen coordinates, shrunk to sprite pixels, with a pixel of margin.
	const ox = left - px;
	const oy = upper + lift - px;
	const made = sculpt(cam, posed, body, look, px, ox, oy, w, h);
	const box = made.box;
	rim(made.img.data, w, h, undefined, box);
	if (made.over) {
		rim(made.over.data, w, h, undefined, box);
	}
	// Only what is drawn of him (and the rim round it) goes on the sheet: the
	// rest of his box is clear, and most of it.
	const rx0 = Math.max(0, box.x0 - 1);
	const ry0 = Math.max(0, box.y0 - 1);
	const rw = Math.max(0, Math.min(w, box.x1 + 2) - rx0);
	const rh = Math.max(0, Math.min(h, box.y1 + 2) - ry0);
	return {
		w,
		h,
		ox,
		oy,
		rx0,
		ry0,
		rw,
		rh,
		box,
		head: made.head,
		headAt: headOf(posed, body),
		at: cut ? [rx0, ry0] : [0, 0],
		img: cut ? cutTo(made.img, rx0, ry0, rw, rh) : made.img,
		...(made.over
			? { over: cut ? cutTo(made.over, rx0, ry0, rw, rh) : made.over }
			: {}),
	};
};

// Where his head is drawn on the sheet: round it, his face and hair are
// drawn and rimmed (see finish).
const headBox = (sh: Pick<Shaped, "w" | "h" | "head">): Box => {
	const { w, h, head } = sh;
	const hr = head.r;
	return {
		x0: Math.max(0, Math.floor(head.x - hr * 1.9) - 2),
		y0: Math.max(0, Math.floor(head.y - hr * 2) - 2),
		x1: Math.min(w, Math.ceil(head.x + hr * 1.9) + 2),
		y1: Math.min(h, Math.ceil(head.y + hr * 1.6) + 2),
	};
};
// What is kept of the sheet: just what is drawn of him (the rim round it,
// his head and all) - x0, y0 to x1, y1 (nothing, if x1 <= x0) - and where
// that sits from where he stands (dx, dy).
const keptBox = (
	sh: Pick<Shaped, "w" | "h" | "ox" | "oy" | "box">,
	hb: Box,
	job: Job,
) => {
	const { w, h, ox, oy, box } = sh;
	const x0 = Math.max(0, Math.min(box.x0 - 1, hb.x0));
	const y0 = Math.max(0, Math.min(box.y0 - 1, hb.y0));
	return {
		w,
		h,
		ox,
		oy,
		x0,
		y0,
		x1: Math.min(w, Math.max(box.x1 + 2, hb.x1)),
		y1: Math.min(h, Math.max(box.y1 + 2, hb.y1)),
		dx: ox + x0 * job.px - job.baseX,
		dy: oy + y0 * job.px - job.baseY,
	};
};
// His face, shrunk to the sprite's scale, drawn on the sheet over what is
// there - its top left corner at (fx, fy) on the sheet.
// (Whatever drawing his head leaves set on the sheet - the joins of its
// ink, its caps - is undone after: the next man's head is drawn the same
// whoever was drawn on the sheet before him.)
const MESH_HEAD = MESH_KINDS.includes("head");
const drawHeadOn = (
	s: PicPen,
	sh: Pick<Shaped, "ox" | "oy" | "headAt">,
	job: Job,
	look: Look,
	fx: number,
	fy: number,
) => {
	// (Drawn as a man, his head is in the picture of him already - if the
	// mesh has one: the court's own head on him otherwise.)
	if (look.real && MESH_HEAD) {
		return;
	}
	const { cam, st: posed, body, px } = job;
	s.save();
	s.setTransform(1 / px, 0, 0, 1 / px, -sh.ox / px - fx, -sh.oy / px - fy);
	drawHeadAt(s, cam, posed, body, look, sh.headAt);
	s.restore();
	s.setTransform(1, 0, 0, 1, 0, 0);
};
// The rim round his face (the head box's pixels, read back), just where it
// is new: the rest of him is done. (His body's own pixels there: none
// outside what it has.)
const rimFace = (face: ImageData, sh: Shaped, hb: Box) => {
	const { img } = sh;
	const [ax, ay] = sh.at;
	const fw = hb.x1 - hb.x0;
	const d = img.data;
	const iw = img.width;
	const ih = img.height;
	rim(face.data, fw, hb.y1 - hb.y0, (i) => {
		const x = hb.x0 + (i % fw) - ax;
		const y = hb.y0 + Math.floor(i / fw) - ay;
		return (
			x < 0 || y < 0 || x >= iw || y >= ih || d[(y * iw + x) * 4 + 3]! < SOLID
		);
	});
};
const roomFor = (scratch: Scratch, w: number, h: number) => {
	const { canvas } = scratch;
	if (canvas.width < w || canvas.height < h) {
		canvas.width = Math.max(canvas.width, w);
		canvas.height = Math.max(canvas.height, h);
	}
};

// HIS PICTURE, FINISHED AS PIXELS, to be kept: his body's pixels as they
// came (from a hand, or sculpted here), and over them his head - the only
// part of him drawn on a canvas, so the only part put on the scratch sheet
// and read back, with just the bit of his body under it. (Finished on the
// sheet, all of him was put on it and read back off it: two copies of every
// pixel of him, the most of the page's share of a new picture - see
// farm.ts.) Nothing, if he can only be finished on the sheet (see finish):
// an arm in front of his face, or a head that may not be read.
export const finishPixels = (
	sh: Shaped,
	job: Job,
	look: Look,
	scratch: Scratch,
): (ReturnType<typeof keptBox> & { pixels: ImageData }) | undefined => {
	if (sh.over) {
		return undefined;
	}
	const { rx0, ry0, rw, rh, img } = sh;
	const [ax, ay] = sh.at;
	const hb = headBox(sh);
	const k = keptBox(sh, hb, job);
	const ow = k.x1 - k.x0;
	const oh = k.y1 - k.y0;
	if (ow <= 0 || oh <= 0) {
		return undefined;
	}
	const pixels = new ImageData(ow, oh);
	const out = pixels.data;
	const iw = img.width;
	for (let y = 0; y < rh; y++) {
		const from = ((ry0 - ay + y) * iw + rx0 - ax) * 4;
		out.set(
			img.data.subarray(from, from + rw * 4),
			((ry0 - k.y0 + y) * ow + rx0 - k.x0) * 4,
		);
	}
	const fw = hb.x1 - hb.x0;
	const fh = hb.y1 - hb.y0;
	if (fw > 0 && fh > 0) {
		roomFor(scratch, fw, fh);
		const s = scratch.ctx;
		s.setTransform(1, 0, 0, 1, 0, 0);
		s.clearRect(0, 0, fw, fh);
		const bx0 = Math.max(rx0, hb.x0);
		const by0 = Math.max(ry0, hb.y0);
		const bx1 = Math.min(rx0 + rw, hb.x1);
		const by1 = Math.min(ry0 + rh, hb.y1);
		if (bx1 > bx0 && by1 > by0) {
			s.putImageData(
				img,
				ax - hb.x0,
				ay - hb.y0,
				bx0 - ax,
				by0 - ay,
				bx1 - bx0,
				by1 - by0,
			);
		}
		drawHeadOn(s, sh, job, look, hb.x0, hb.y0);
		let face: ImageData;
		try {
			face = s.getImageData(0, 0, fw, fh);
		} catch {
			return undefined;
		}
		rimFace(face, sh, hb);
		const fd = face.data;
		for (let y = 0; y < fh; y++) {
			out.set(
				fd.subarray(y * fw * 4, (y + 1) * fw * 4),
				((hb.y0 - k.y0 + y) * ow + hb.x0 - k.x0) * 4,
			);
		}
	}
	return { ...k, pixels };
};

// His picture, finished on the scratch sheet: his body put on it, his head
// drawn over (always on the page - see farm.ts), and the rim round that.
// The part of the sheet with anything drawn in it, and where that sits
// from where he stands (see keptBox).
export const finish = (sh: Shaped, job: Job, look: Look, scratch: Scratch) => {
	const { w, h, rx0, ry0, rw, rh, img } = sh;
	const [ax, ay] = sh.at;
	const { ctx: s } = scratch;
	roomFor(scratch, w, h);
	s.setTransform(1, 0, 0, 1, 0, 0);
	s.clearRect(0, 0, w, h);
	if (rw > 0 && rh > 0) {
		s.putImageData(img, ax, ay, rx0 - ax, ry0 - ay, rw, rh);
	}
	drawHeadOn(s, sh, job, look, 0, 0);
	const hb = headBox(sh);
	if (hb.x1 > hb.x0 && hb.y1 > hb.y0) {
		// (Never let a picture we may not read stop the game: no rim then.)
		let face: ImageData | undefined;
		try {
			face = s.getImageData(hb.x0, hb.y0, hb.x1 - hb.x0, hb.y1 - hb.y0);
		} catch {
			face = undefined;
		}
		if (face) {
			rimFace(face, sh, hb);
			s.putImageData(face, hb.x0, hb.y0);
		}
	}
	if (sh.over) {
		// An arm up in front of his face goes over it: drawn on its own, in his
		// palette, outlined so it reads against his face.
		scratch.top ??= makeScratch();
		const t = scratch.top;
		if (t.canvas.width < w || t.canvas.height < h) {
			t.canvas.width = Math.max(t.canvas.width, w);
			t.canvas.height = Math.max(t.canvas.height, h);
		}
		t.ctx.setTransform(1, 0, 0, 1, 0, 0);
		t.ctx.clearRect(0, 0, w, h);
		if (rw > 0 && rh > 0) {
			t.ctx.putImageData(sh.over, ax, ay, rx0 - ax, ry0 - ay, rw, rh);
			s.drawImage(t.canvas, rx0, ry0, rw, rh, rx0, ry0, rw, rh);
		}
	}
	return keptBox(sh, hb, job);
};

// HIS PICTURE FINISHED OFF THE PAGE'S THREAD (see farm.ts): sculpted,
// finished as on the page - his head and all - and ready to be kept as it
// comes: a bitmap (or, where a hand can't make one, the pixels for one),
// where it sits from where he stands, and under it his shadow's shape if
// it has one (see keepPixels). Nothing, if nothing of him shows.
export type Done = {
	picture: ImageBitmap | ImageData;
	w: number;
	h: number;
	dx: number;
	dy: number;
	dark?: { w: number; h: number };
};
export const finishedOff = (
	sh: Shaped,
	job: Job,
	look: Look,
	scratch: Scratch,
): Done | undefined => {
	const f = finishPixels(sh, job, look, scratch);
	if (f) {
		const { all, dark } = withDark(f.pixels);
		return {
			picture: all,
			w: f.pixels.width,
			h: f.pixels.height,
			dx: f.dx,
			dy: f.dy,
			dark,
		};
	}
	// (Finished on the sheet - see keep.)
	const p = finish(sh, job, look, scratch);
	const w = p.x1 - p.x0;
	const h = p.y1 - p.y0;
	if (w <= 0 || h <= 0) {
		return undefined;
	}
	return {
		picture: scratch.ctx.getImageData(p.x0, p.y0, w, h),
		w,
		h,
		dx: p.dx,
		dy: p.dy,
	};
};
// A picture finished off the page's thread, kept as it is.
const keepDone = (cache: SpriteCache, key: string, done: Done): Kept => {
	const { picture, w, h, dx, dy, dark } = done;
	if ("close" in picture) {
		return remember(cache, key, {
			canvas: picture,
			w,
			h,
			dx,
			dy,
			...(dark ? { dark } : {}),
		});
	}
	return remember(cache, key, {
		canvas: canvasOf(picture, h, dark),
		w,
		h,
		dx,
		dy,
		...(dark ? { dark } : {}),
	});
};

// His picture, finished and kept: a new picture for the cache (nothing, if
// there is nothing of him to keep - then left on the sheet).
const keepMade = (
	cache: SpriteCache,
	key: string,
	scratch: Scratch,
	sh: Shaped,
	job: Job,
	look: Look,
): Kept | ReturnType<typeof finish> => {
	const f = finishPixels(sh, job, look, scratch);
	if (f) {
		return keepPixels(cache, key, f.pixels, f.dx, f.dy);
	}
	const p = finish(sh, job, look, scratch);
	return p.x1 > p.x0 && p.y1 > p.y0
		? keep(
				cache,
				key,
				scratch.canvas,
				p.x0,
				p.y0,
				p.x1 - p.x0,
				p.y1 - p.y0,
				p.dx,
				p.dy,
			)
		: p;
};

// HIS PICTURE, MADE ON THE GRAPHICS CARD (see sculptGl.ts): his body - and
// whatever goes over his head - as shape has it from the page's own
// sculptor, just the pixels round what is drawn of him read back from the
// card; finished and kept as the page's picture of him is (see keepMade).
// Nothing, if he can't be made there: made on the page.
const glShape = (job: Job, look: Look): Shaped | undefined => {
	if (!glFor(look)) {
		return undefined;
	}
	const { cam, st: posed, body, px, left, right, upper, lower, lift } = job;
	const w = Math.max(4, Math.ceil((right - left) / px) + 2);
	const h = Math.max(4, Math.ceil((lower - upper) / px) + 2);
	const ox = left - px;
	const oy = upper + lift - px;
	const made = glSculpt(cam, posed, body, look, px, ox, oy, w, h);
	if (!made) {
		return undefined;
	}
	const box = made.box;
	const rx0 = Math.max(0, box.x0 - 1);
	const ry0 = Math.max(0, box.y0 - 1);
	const rw = Math.max(0, Math.min(w, box.x1 + 2) - rx0);
	const rh = Math.max(0, Math.min(h, box.y1 + 2) - ry0);
	const img = made.read(rx0, ry0, rw, rh) ?? new ImageData(1, 1);
	const over = made.over ? made.read(rx0, ry0, rw, rh, true) : undefined;
	return {
		w,
		h,
		ox,
		oy,
		rx0,
		ry0,
		rw,
		rh,
		box,
		head: made.head,
		headAt: headOf(posed, body),
		at: [rx0, ry0],
		img,
		...(over ? { over } : {}),
	};
};

// His body and whatever goes over his head made on the card if it can be
// (see glShape) - the card timed against the page while it is judged (see
// glTook) - or on the page, cut to what is drawn of him (see shape): for a
// hand off the page (see farm.ts).
export const shapeCut = (job: Job, look: Look): Shaped => {
	const began = performance.now();
	const sh = glShape(job, look);
	if (!sh) {
		return shape(job, look, true);
	}
	glTook(performance.now() - began, () => {
		const from = performance.now();
		shape(job, look, true);
		return performance.now() - from;
	});
	return sh;
};

// THE CARD HELD TO THE PAGE'S OWN SCULPTOR, once a visit, before it is
// trusted with anybody: one man made both ways, and the two pictures laid
// over each other. A card whose man is not the page's - a driver that
// works its sums out otherwise - is not used (see glOff): he is sculpted on
// the page, as he always was.
const AGREE_SHAPE = 0.02;
const AGREE_TONE = 6;
// One man's body made both ways: how many of his pixels there are, how
// many of them are there one way and not the other, and how far apart the
// rest are in color (a channel, 0-255, summed over them). Nothing, if the
// card made none.
export const glAgainstPage = (
	cam: Camera,
	st: PlayerState,
	body: Body,
	look: Look,
): { drawn: number; off: number; tone: number; toned: number } | undefined => {
	const plan = planOf(cam, st, body, look, 1);
	if (!plan) {
		return undefined;
	}
	// (At full detail however close he is: the two ways compared.)
	plan.px = 1;
	const job = jobOf(plan, cam, st, body);
	const sh = shape(job, look);
	// (His uniform painted on him, as the page has it.)
	const made = glSculpt(
		cam,
		job.st,
		body,
		look,
		1,
		sh.ox,
		sh.oy,
		sh.w,
		sh.h,
		false,
	);
	if (!made) {
		return undefined;
	}
	// (Read back just round what the card says it drew, as his picture is:
	// nothing of him outside that.)
	const { box } = made;
	const rx0 = Math.max(0, box.x0 - 1);
	const ry0 = Math.max(0, box.y0 - 1);
	const rw = Math.max(0, Math.min(sh.w, box.x1 + 2) - rx0);
	const rh = Math.max(0, Math.min(sh.h, box.y1 + 2) - ry0);
	// (And what goes over his head, if anything does: the same of it.)
	if ((made.over ? 1 : 0) !== (sh.over ? 1 : 0)) {
		return { drawn: 1, off: 1, tone: 0, toned: 0 };
	}
	let off = 0;
	let drawn = 0;
	let tone = 0;
	let toned = 0;
	for (const want of sh.over ? [sh.img.data, sh.over.data] : [sh.img.data]) {
		const read = made.read(rx0, ry0, rw, rh, want !== sh.img.data)?.data;
		if (!read) {
			return undefined;
		}
		const got = new Uint8ClampedArray(sh.w * sh.h * 4);
		for (let y = 0; y < rh; y++) {
			got.set(
				read.subarray(y * rw * 4, (y + 1) * rw * 4),
				((ry0 + y) * sh.w + rx0) * 4,
			);
		}
		for (let i = 0; i < sh.w * sh.h; i++) {
			const a = want[i * 4 + 3]!;
			const b = got[i * 4 + 3]!;
			if (a === 0 && b === 0) {
				continue;
			}
			drawn += 1;
			if (Math.abs(a - b) > 64) {
				off += 1;
			} else if (a === 255 && b === 255) {
				toned += 1;
				tone +=
					(Math.abs(want[i * 4]! - got[i * 4]!) +
						Math.abs(want[i * 4 + 1]! - got[i * 4 + 1]!) +
						Math.abs(want[i * 4 + 2]! - got[i * 4 + 2]!)) /
					3;
			}
		}
	}
	return { drawn, off, tone, toned };
};
export const glAgrees = (
	real = false,
): { ok: boolean; shape: number; tone: number } => {
	const body = bodyOf();
	const cw = 150;
	const ch = 240;
	const k = ch / (body.H * 1.3);
	const cam = makeCamera(
		{ x: 47, width: cw / k, y: 25, z: body.H * 0.5 },
		cw,
		ch,
		MAIN_RIG,
	);
	const look: Look = {
		kit: {
			jersey: "#1d428a",
			trim: "#ffc72c",
			number: "#ffffff",
			numberEdge: "#000000",
			shorts: "#1d428a",
			stripe: "#ffc72c",
			sock: "#ffffff",
			shoe: "#f4f4f4",
			sole: "#22252c",
		},
		skin: "#8d5524",
		hair: "#1f1612",
		jerseyNumber: "",
		name: "",
		lastName: "",
		wordmark: "",
		...(real ? { real: true as const } : {}),
	};
	const all = { drawn: 0, off: 0, tone: 0, toned: 0 };
	for (const yaw of [Math.PI / 2, -2.2]) {
		const one = glAgainstPage(
			cam,
			{
				pid: 0,
				team: 0,
				shown: true,
				x: 47,
				y: 25,
				z: 0,
				yaw,
				anim: "ready",
				phase: 0.3,
				moving: false,
				holding: false,
			} as PlayerState,
			body,
			look,
		);
		if (!one) {
			return { ok: false, shape: 1, tone: 255 };
		}
		all.drawn += one.drawn;
		all.off += one.off;
		all.tone += one.tone;
		all.toned += one.toned;
	}
	const shapeOff = all.drawn > 0 ? all.off / all.drawn : 1;
	const toneOff = all.toned > 0 ? all.tone / all.toned : 255;
	return {
		ok: all.drawn > 500 && shapeOff < AGREE_SHAPE && toneOff < AGREE_TONE,
		shape: shapeOff,
		tone: toneOff,
	};
};
let glChecked: boolean | undefined;
export const glReady = (): boolean => {
	if (!glCard()) {
		return false;
	}
	if (glChecked === undefined) {
		let said: ReturnType<typeof glAgrees>;
		try {
			said = glAgrees();
		} catch {
			said = { ok: false, shape: 1, tone: 255 };
		}
		if (glForced()) {
			console.info("court3d gl", said);
		}
		glChecked = said.ok || glForced();
		if (!glChecked) {
			glOff(
				`not the page's man: shape ${said.shape.toFixed(3)}, tone ${said.tone.toFixed(1)}`,
			);
		}
	}
	return glChecked;
};
// Whether a man drawn from the mesh (see meshGl.ts) is the page's too: held
// to it once, the first time one is to be drawn - not, if not (he is made
// on the page, or by a hand; the rest still on the card).
let meshChecked: boolean | undefined;
const glMeshReady = (): boolean => {
	if (!meshGlOk()) {
		return false;
	}
	if (meshChecked === undefined) {
		let said: ReturnType<typeof glAgrees>;
		try {
			said = glAgrees(true);
		} catch {
			said = { ok: false, shape: 1, tone: 255 };
		}
		if (glForced()) {
			console.info("court3d gl mesh", said);
		}
		meshChecked = said.ok || glForced();
	}
	return meshChecked;
};
// Whether he is made on the card. (Drawn as a man before the mesh is
// there, he is sculpted as anyone else is - see sculpt.ts.)
const glFor = (look: Look): boolean =>
	glReady() && (look.real !== true || !meshReady() || glMeshReady());

// His picture for the plan, made: kept, with a cache - or, without, left on
// the scratch sheet to be drawn from.
const make = (
	plan: Plan,
	scratch: Scratch,
	cam: Camera,
	st: PlayerState,
	body: Body,
	look: Look,
	cache?: SpriteCache,
): Kept | { w: number; h: number; ox: number; oy: number } => {
	const began = cache ? performance.now() : 0;
	const job = jobOf(plan, cam, st, body);
	// (Made on the graphics card, if he can be - see glShape.)
	const onCard = cache && plan.key ? glShape(job, look) : undefined;
	const sh = onCard ?? shape(job, look);
	if (!cache || !plan.key) {
		return finish(sh, job, look, scratch);
	}
	// Kept for next time.
	const made = keepMade(cache, plan.key, scratch, sh, job, look);
	const ms = performance.now() - began;
	cache.spent += ms;
	if (onCard) {
		glTook(ms, () => {
			// The same man made on the page, and thrown away. (Twice, the
			// second time timed: the first may be laying out his lettering.)
			let from = 0;
			for (let i = 0; i < 2; i++) {
				from = performance.now();
				const spare = makeSpriteCache();
				const again = keepMade(spare, "", scratch, shape(job, look), job, look);
				if ("canvas" in again && "getContext" in again.canvas) {
					pen2d(again.canvas)?.getImageData(0, 0, 1, 1);
				}
				releaseSprites(spare);
			}
			return performance.now() - from;
		});
	}
	return made;
};

// THE NEW PICTURES A FRAME NEEDS, MADE NEAREST FIRST. The frame is drawn
// from the back of the picture to the front, so left to that, a frame out
// of time for new pictures ran out on the men nearest the camera - the
// biggest on the picture - and drew them behind their pose. Made here first
// instead, before anything is drawn, nearest first while there is time (and
// whoever has no picture to be drawn in meanwhile, regardless) - so the men
// left a frame behind are the furthest and smallest.
// Which picture he is drawn in this frame - his own for this pose, kept;
// the one he had, if he may be drawn as he was; or none yet (to be made
// now - or, black and out of time, left out) - and the books kept on it as
// if he were drawn.
export const pickSprite = (
	cache: SpriteCache,
	plan: SpritePlan,
): Kept | "make" | "out" => {
	const kept = plan.key === undefined ? undefined : cache.kept.get(plan.key);
	if (kept && plan.key !== undefined) {
		// Kept longest are the ones still in use: to the back of the line.
		cache.kept.delete(plan.key);
		cache.kept.set(plan.key, kept);
		cache.last.set(plan.who, {
			kept,
			frame: cache.frame,
			behind: 0,
			scale: plan.scale,
			held: plan.held,
		});
		return kept;
	}
	if (plan.leftOut) {
		return "out";
	}
	// Out of time this frame - or his new picture being made off the page's
	// thread - and drawn a moment ago: as he was.
	if (plan.farmed || overBudget(cache)) {
		const was = asWas(cache, plan);
		if (was) {
			was.frame = cache.frame;
			was.behind += 1;
			return was.kept;
		}
		if (cache.dark) {
			plan.leftOut = true;
			cache.skipped += 1;
			return "out";
		}
	}
	return "make";
};

// The men sculpted off the page's thread since the last frame, finished
// and kept - and each the picture a man is drawn in meanwhile, if it is of
// a later pose of his than the one he has: he is then that much less
// behind.
export const takeFarmed = <
	M extends {
		key: string;
		id: number;
		frame: number;
		scale: number;
		held: boolean;
	},
>(
	cache: SpriteCache,
	made: M[],
	// (Kept - finished, if it is to be - or nothing, if it can't be.)
	keepOf: (m: M) => Kept | undefined,
	// (And one not wanted - kept already - let go of.)
	unwanted?: (m: M) => void,
) => {
	const began = performance.now();
	for (const m of made) {
		if (cache.kept.has(m.key)) {
			unwanted?.(m);
			continue;
		}
		const kept = keepOf(m);
		if (!kept) {
			continue;
		}
		const was = cache.last.get(m.id);
		if (
			m.frame < cache.frame &&
			(!was ||
				(was.frame === cache.frame - 1 && was.frame - was.behind < m.frame))
		) {
			cache.last.set(m.id, {
				kept,
				frame: cache.frame - 1,
				behind: cache.frame - 1 - m.frame,
				scale: m.scale,
				held: m.held,
			});
		}
	}
	cache.spent += performance.now() - began;
};
const took = (cache: SpriteCache, farm: Farm) => {
	takeFarmed(
		cache,
		farm.take(cache),
		(m) => keepDone(cache, m.key, m.shaped),
		(m) => {
			if ("close" in m.shaped.picture) {
				m.shaped.picture.close();
			}
		},
	);
};

// THE NEW PICTURES A FRAME NEEDS, MADE FIRST - any sport's men, each
// planned (see prepareSprites, and field3d's prepareFieldSprites). Short
// of time, the men in the play first - their strides and moves are what
// the eye is on; a man sat on a bench or a photographer crouched at the
// end line barely moves, and is none the worse drawn as he was a frame or
// two longer (see asWas) - and of each, the nearest the camera. Whoever
// may be drawn as he was is made off the page's thread, if he can be
// (`farmed`: asked of a hand, or being made by one already - whether he
// is), and drawn as he was till it comes; out of time, drawn as he was -
// or, the picture black, left out of the frame (and the picture held
// black for him) till it is made, here or off the page's thread. The
// rest made here (`make`).
export const prepareOf = <M, P extends SpritePlan>(
	cache: SpriteCache,
	planned: { man: M; plan: P }[],
	farmed: ((man: M, plan: P) => boolean) | undefined,
	make: (man: M, plan: P) => void,
) => {
	const todo: { man: M; plan: P; wait: boolean }[] = [];
	for (const it of planned) {
		if (it.plan.key !== undefined && !cache.kept.has(it.plan.key)) {
			todo.push({ ...it, wait: asWas(cache, it.plan) !== undefined });
		}
	}
	todo.sort(
		(a, b) =>
			Number(a.plan.off === true) - Number(b.plan.off === true) ||
			b.plan.base.k - a.plan.base.k,
	);
	for (const { man, plan, wait } of todo) {
		const ask = () => farmed !== undefined && farmed(man, plan);
		if (wait && ask()) {
			plan.farmed = true;
			continue;
		}
		if (overBudget(cache) && (wait || cache.dark)) {
			if (!wait) {
				ask();
			}
			continue;
		}
		make(man, plan);
	}
	// All black, nobody is drawn - but the books are kept as if they were,
	// so a man made a frame ago may be drawn as he was the next, as in any
	// other frame, rather than made again for each new pose while it stays
	// black.
	if (cache.black) {
		for (const { plan } of planned) {
			pickSprite(cache, plan);
		}
	}
};

export const prepareSprites = (
	scratch: Scratch,
	cam: Camera,
	// (`inPlay`: one of the men in the game - see below.)
	men: { st: PlayerState; body: Body; look: Look; inPlay?: boolean }[],
	px: number,
	cache: SpriteCache,
) => {
	// (Made on the graphics card, a new picture is quicker made here and now
	// than asked of a hand and waited for. A man drawn as one - see
	// meshBody.ts - a hand still takes, on its own card if it has one: ten of
	// him a frame are most of a frame, even on the card.)
	const gl = glReady();
	const farm = cache.farm;
	if (farm) {
		took(cache, farm);
	}
	const planned: { man: (typeof men)[number]; plan: Plan }[] = [];
	for (const man of men) {
		const plan = planOf(cam, man.st, man.body, man.look, px, cache);
		if (plan?.key === undefined) {
			continue;
		}
		plan.off = man.inPlay !== true;
		cache.plans.set(man.st, plan);
		planned.push({ man, plan });
	}
	prepareOf(
		cache,
		planned,
		farm &&
			((man, plan) =>
				(!gl || man.look.real === true) &&
				(farm.busy(cache, plan.key!) ||
					farm.ask(
						cache,
						plan.key!,
						jobOf(plan, cam, man.st, man.body),
						man.look,
						{
							id: plan.who,
							frame: cache.frame,
							scale: plan.scale,
							held: plan.held,
						},
					))),
		(man, plan) => {
			make(plan, scratch, cam, man.st, man.body, man.look, cache);
		},
	);
};

// HIM AGAIN, JUST AS HE WAS DRAWN THIS FRAME (see scene.ts armsOver): the
// picture he was stamped in a moment ago, stamped once more - never a new
// one made for it, which a second asking in the one frame would otherwise
// be (see asWas). Not drawn yet this frame: nothing.
export const restamp = (ctx: PicPen, cache: SpriteCache, st: PlayerState) => {
	const plan = cache.plans.get(st);
	const was = plan && cache.last.get(plan.who);
	if (!plan || !was || was.frame !== cache.frame) {
		return;
	}
	stamp(ctx, was.kept, plan.base.x, plan.base.y - plan.lift, plan.px);
};

export const drawSprite = (
	ctx: PicPen,
	scratch: Scratch,
	cam: Camera,
	st: PlayerState,
	body: Body,
	look: Look,
	px: number,
	cache?: SpriteCache,
	// How strongly he shows in the polished floor under him (0: not at all -
	// in a chair, behind the table).
	reflect = 0,
) => {
	const plan = cache?.plans.get(st) ?? planOf(cam, st, body, look, px, cache);
	if (!plan) {
		return;
	}
	const { base, lift } = plan;
	// (Coarser in close: see pxForScale.)
	const ppx = plan.px;
	const shine = reflect > 0 ? { alpha: reflect, floorY: base.y } : undefined;
	if (cache && plan.key !== undefined) {
		const was = pickSprite(cache, plan);
		if (was === "out") {
			return;
		}
		if (was !== "make") {
			stamp(ctx, was, base.x, base.y - lift, ppx, shine);
			return;
		}
	}
	const made = make(plan, scratch, cam, st, body, look, cache);
	if ("canvas" in made) {
		cache?.last.set(plan.who, {
			kept: made,
			frame: cache.frame,
			behind: 0,
			scale: plan.scale,
			held: plan.held,
		});
		stamp(ctx, made, base.x, base.y - lift, ppx, shine);
		return;
	}
	const smoothing = ctx.imageSmoothingEnabled;
	ctx.imageSmoothingEnabled = false;
	ctx.drawImage(
		scratch.canvas,
		0,
		0,
		made.w,
		made.h,
		Math.round(made.ox),
		Math.round(made.oy - lift),
		made.w * ppx,
		made.h * ppx,
	);
	ctx.imageSmoothingEnabled = smoothing;
};
