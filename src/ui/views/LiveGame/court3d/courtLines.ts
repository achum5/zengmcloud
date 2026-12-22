import { type PicPen } from "./canvases.ts";
import type { Camera } from "./camera.ts";
import type { Pt } from "./geometry.ts";
import { courtStrips, LINE_W, type Strip } from "../courtStrips.ts";
import { type CourtInk, courtInk } from "../../../../common/courtInks.ts";

// THE LINES ON THE FLOOR, drawn as the camera sees them.
//
// The floor picture comes from the 2D court and is laid on the floor in 3D,
// but its lines are only a few pixels wide in that picture, and how much of
// them survives being tilted away from the camera depends on the browser:
// zoom in on a half court and the three-point arc could come out half there,
// or not at all. So the picture's own lines are hidden (with the flat 2D
// hoop drawn among them) and every line is drawn here instead, as a strip of
// paint on the floor - true width up close, never thinner than a hairline far
// away.

// The two edges of a strip of paint along a line, offset half a line width
// either side with mitered corners.
const outline = (s: Strip, w: number): { left: Pt[]; right: Pt[] } => {
	const { pts, closed } = s;
	const n = pts.length;
	const normal = (a: Pt, b: Pt): Pt => {
		const dx = b.x - a.x;
		const dy = b.y - a.y;
		const l = Math.hypot(dx, dy) || 1;
		return { x: -dy / l, y: dx / l };
	};
	const left: Pt[] = [];
	const right: Pt[] = [];
	for (let i = 0; i < n; i++) {
		const p = pts[i]!;
		const prev = closed ? pts[(i - 1 + n) % n] : pts[i - 1];
		const next = closed ? pts[(i + 1) % n] : pts[i + 1];
		const n0 = prev ? normal(prev, p) : undefined;
		const n1 = next ? normal(p, next) : undefined;
		let nx: number;
		let ny: number;
		let scale = 1;
		if (n0 && n1) {
			nx = n0.x + n1.x;
			ny = n0.y + n1.y;
			const l = Math.hypot(nx, ny) || 1;
			nx /= l;
			ny /= l;
			// Keep the full width through a corner.
			scale = 1 / Math.max(0.35, nx * n1.x + ny * n1.y);
		} else {
			const only = (n0 ?? n1)!;
			nx = only.x;
			ny = only.y;
		}
		const o = (w / 2) * scale;
		left.push({ x: p.x + nx * o, y: p.y + ny * o });
		right.push({ x: p.x - nx * o, y: p.y - ny * o });
	}
	return { left, right };
};

type Outlined = { strip: Strip; left: Pt[]; right: Pt[] };
const outlined = (strips: readonly Strip[]): Outlined[] =>
	strips.map((s) => ({ strip: s, ...outline(s, LINE_W) }));
// A pro floor's lines, and a college floor's - each once one is wanted -
// and the last floor's with a logo over them: its own through center court
// (see CourtPicture mid).
const outlines: Partial<Record<"pro" | "college", Outlined[]>> = {};
let own:
	| { mid: readonly Strip[]; college: boolean; lines: Outlined[] }
	| undefined;
const outlinesFor = (college: boolean, mid?: readonly Strip[]): Outlined[] => {
	if (!mid) {
		return (outlines[college ? "college" : "pro"] ??= outlined(
			courtStrips(college),
		));
	}
	if (own?.mid !== mid || own.college !== college) {
		own = {
			mid,
			college,
			lines: outlined([...courtStrips(college).filter((s) => !s.mid), ...mid]),
		};
	}
	return own.lines;
};

// THE FLOOR'S POINTS ONTO THE PICTURE, a thousand-odd a frame: worked out
// as project does it for a point on the floor, into a buffer kept for it -
// not an object made for every point every frame, for the page to clear
// away after (a quarter of a megabyte a frame, here alone). Nothing if a
// point is behind the camera, or right up against it (`front`): a strip
// reaching back behind the camera can't be drawn.
const buffers = [0, 1, 2].map(() => new Float64Array(0));
const onPicture = (
	cam: Camera,
	pts: readonly Pt[],
	which: number,
	front: boolean,
): Float64Array | undefined => {
	let out = buffers[which]!;
	if (out.length < pts.length * 2) {
		out = new Float64Array(pts.length * 4);
		buffers[which] = out;
	}
	const { pos, right, up, fwd, f, cx, cy } = cam;
	const dz = -pos.z;
	for (let i = 0; i < pts.length; i++) {
		const p = pts[i]!;
		const dx = p.x - pos.x;
		const dy = p.y - pos.y;
		const depth = dx * fwd.x + dy * fwd.y + dz * fwd.z;
		if (front && !(depth > 1)) {
			return undefined;
		}
		const k = f / Math.max(0.5, depth);
		out[i * 2] = cx + (dx * right.x + dy * right.y + dz * right.z) * k;
		out[i * 2 + 1] = cy - (dx * up.x + dy * up.y + dz * up.z) * k;
	}
	return out;
};
// Along the first `n` points in a buffer (or back along them).
const trace = (ctx: PicPen, b: Float64Array, n: number, reverse = false) => {
	for (let j = 0; j < n; j++) {
		const i = reverse ? n - 1 - j : j;
		if (j === 0 && !reverse) {
			ctx.moveTo(b[i * 2]!, b[i * 2 + 1]!);
		} else {
			ctx.lineTo(b[i * 2]!, b[i * 2 + 1]!);
		}
	}
};

export const drawCourtLines = (
	ctx: PicPen,
	cam: Camera,
	ink: CourtInk,
	college = false,
	mid?: readonly Strip[],
) => {
	ctx.save();
	ctx.globalAlpha = 0.92;
	ctx.lineJoin = "round";
	ctx.lineCap = "round";
	for (const { strip, left, right } of outlinesFor(college, mid)) {
		const color = courtInk(ink, strip.part);
		if (!color) {
			continue;
		}
		ctx.fillStyle = color;
		ctx.strokeStyle = color;
		const C = onPicture(cam, strip.pts, 0, true);
		if (!C) {
			continue;
		}
		const L = onPicture(cam, left, 1, false)!;
		const R = onPicture(cam, right, 2, false)!;
		// The paint itself, at its true width.
		ctx.beginPath();
		if (strip.closed) {
			trace(ctx, L, left.length);
			ctx.closePath();
			trace(ctx, R, right.length);
			ctx.closePath();
			ctx.fill("evenodd");
		} else {
			trace(ctx, L, left.length);
			trace(ctx, R, right.length, true);
			ctx.closePath();
			ctx.fill();
		}
		// A hairline down the middle, so a line far off and nearly edge-on is
		// still there.
		ctx.lineWidth = 1;
		ctx.beginPath();
		trace(ctx, C, strip.pts.length);
		if (strip.closed) {
			ctx.closePath();
		}
		ctx.stroke();
	}
	ctx.restore();
};

// Every line's paint, its two edges point for point, and its centerline
// (for the graphics card's: see gpu/floor.ts).
export const courtLineOutlines = (
	college = false,
	mid?: readonly Strip[],
): readonly Outlined[] => outlinesFor(college, mid);
