import { cutPaint } from "./cut.ts";
import {
	blobSource,
	loadSource,
	makeCanvas,
	pen2d,
	type PicCanvas,
	type PicPen,
	type PicSource,
	readBackPen,
	sourceSize,
	svgSource,
} from "./canvases.ts";
import { coarseHere } from "./here.ts";
// THE HOME TEAM'S FLOOR, AS A PICTURE.
//
// The floor is whatever the 2D court draws for the home team - its wood, its
// paint, its logos and lettering, every custom touch - so a team's own court
// is its own court here too. That drawing is an SVG; it is turned into a
// picture once a game, for the 3D court to lay on the floor in perspective.
//
// Two things are left out of the SVG: its lines (the 3D court draws its
// own, see courtLines), and its pictures - an SVG drawn as an image is not
// allowed to fetch anything, so each logo is drawn onto the picture
// separately, exactly where the SVG puts it.

import { coverCenter } from "./coverCenter.ts";
import { pictureMostTop } from "./gpu/cardSize.ts";
import { mirrorOf } from "./readableImage.ts";
import { letGoOf } from "./letGo.ts";
import { COURT_H, COURT_W } from "../courtSpots.ts";
import { midStripsClear, type Strip } from "../courtStrips.ts";

// (A picture hosted elsewhere asked for as one we may read back, where its
// host allows that - so the floor picture stays readable; if not, as it is.)
const load = (
	src: string,
	cors = /^https?:\/\//.test(src),
): Promise<PicSource> =>
	loadSource(src, { cors }).catch((error: unknown) =>
		cors ? load(src, false) : Promise.reject(error),
	);

// A picture from another site, so that it can be read back: fetched as
// itself (with the site's leave) and loaded from that, not loaded as an
// image asking for it - Safari can hand such a load the copy it already has
// from showing it on the page without asking, which can't be read back, and
// then the graphics card can't have the floor at all (see gpu/floor.ts). A
// site that won't let it be fetched: loaded as before.
//
// Each fetched once a visit and kept (the file, not the picture: a floor is
// half a megabyte as a file, ten and more as a picture): a recap draws the
// same home floor game after game, and each asked for it again - and a host
// that turned one of those asks down, or was slow to answer, left that
// game's court bare, the apron's color edge to edge. One that fails is asked
// for again a moment later before it is given up.
const FILES_KEPT = 8;
const files = new Map<string, Promise<Blob | undefined>>();
const fetchFile = async (src: string): Promise<Blob | undefined> => {
	for (let tries = 0; tries < 2; tries++) {
		if (tries > 0) {
			await new Promise((resolve) => setTimeout(resolve, 1000));
		}
		try {
			const res = await fetch(src, { mode: "cors", credentials: "omit" });
			if (res.ok) {
				return await res.blob();
			}
			// (Not there: not asked for again a moment later.)
			if (res.status === 404) {
				return undefined;
			}
		} catch {}
	}
	return undefined;
};
const fileOf = (src: string): Promise<Blob | undefined> => {
	let had = files.get(src);
	if (had) {
		// (The most lately wanted kept last.)
		files.delete(src);
	} else {
		had = fetchFile(src).then((blob) => {
			// (Not to be had: asked for afresh next time.)
			if (!blob && files.get(src) === had) {
				files.delete(src);
			}
			return blob;
		});
	}
	files.set(src, had);
	while (files.size > FILES_KEPT) {
		files.delete(files.keys().next().value!);
	}
	return had;
};
const loadReadable = async (src: string): Promise<PicSource> => {
	if (/^https?:\/\//.test(src) && typeof fetch === "function") {
		// (A logo from a site whose leave never comes through, its copy - see
		// readableImage.ts.)
		const mirror = mirrorOf(src);
		const blob =
			(mirror ? await fileOf(mirror) : undefined) ?? (await fileOf(src));
		if (blob) {
			try {
				return await blobSource(blob);
			} catch {
				// (Loaded as before, below.)
			}
		}
	}
	return load(src);
};

type Pic = {
	href: string;
	m: DOMMatrix;
	x: number;
	y: number;
	w: number;
	h: number;
	opacity: number;
	fill: boolean;
	// The whole floor (see LiveCourt's floor picture): laid down first.
	floor: boolean;
	// On top of the lines.
	over: boolean;
	// A logo stained into the wood in one color (see courtArt), only inside
	// this outline.
	stain?: { color: string; inside: string };
	// And, the finals, its own center logo painted out (see coverCenter):
	// where, court units - across, up, and how far each way.
	cover?: [number, number, number, number];
};

// The picture, and where it lies: the SVG's own units (the court's feet), its
// top left corner and size. The 2D court's frame - or, for a floor picture
// with more of the apron than that frame holds (see isWideFloor), all of it.
export type CourtPicture = {
	canvas: PicCanvas;
	x: number;
	y: number;
	w: number;
	h: number;
	// What of it could not be had (for the log, and to try again): the floor
	// picture, other pictures on it, or the whole of it unreadable by the
	// graphics card (a picture drawn on it that its host would not let be
	// read back).
	missing?: string;
	// How much of its boards the card's floor adds to it, each a shade of its
	// own (see gpu/floorLit.ts), 0 to 1: a floor of boards along the court,
	// drawn or a team's own picture, has its own and a few of the card's; any
	// laid another way (parquet, a chevron), none.
	boards?: number;
	// The lines through center court, less what of them the logo lies over
	// (see midStripsClear): none, if nothing does.
	mid?: Strip[];
};
// What lies over the lines, read back at so many pixels a foot, so far
// either side of half court - a line stopping this far short of it (feet).
const OVER_PX = 6;
const OVER_WIDE = 7;
const OVER_NEAR = 0.3;
const PICTURE_BOARDS = 0.35;

// (Never further out than a wide floor picture goes, however a team has
// sized its floor picture up.)
const OUT_X = 7;
const OUT_Y = 5.5;

// A logo as a stain in the wood: one color all over, the darker the logo is
// there the more of it. (As the page's court has it: see courtArt.)
const stainOf = (
	img: PicSource,
	w: number,
	h: number,
	color: string,
): PicCanvas | undefined => {
	const canvas = makeCanvas();
	canvas.width = Math.max(1, Math.round(w));
	canvas.height = Math.max(1, Math.round(h));
	const ctx = readBackPen(canvas)!;
	ctx.fillStyle = color;
	ctx.fillRect(0, 0, 1, 1);
	try {
		const [r, g, b] = ctx.getImageData(0, 0, 1, 1).data as unknown as number[];
		ctx.clearRect(0, 0, 1, 1);
		ctx.drawImage(img, 0, 0, canvas.width, canvas.height);
		const all = ctx.getImageData(0, 0, canvas.width, canvas.height);
		const px = all.data;
		for (let i = 0; i < px.length; i += 4) {
			const light =
				(0.255 * px[i]! + 0.501 * px[i + 1]! + 0.097 * px[i + 2]!) / 255;
			px[i] = r!;
			px[i + 1] = g!;
			px[i + 2] = b!;
			px[i + 3] = px[i + 3]! * (1 - light);
		}
		ctx.putImageData(all, 0, 0);
		return canvas;
	} catch {
		// (A logo its host won't let be read back: none of it.)
		letGoOf(canvas);
		return undefined;
	}
};

export const courtTexture = async (
	svg: SVGSVGElement,
	pxPerUnit: number,
): Promise<CourtPicture | undefined> => {
	const vb = svg.viewBox.baseVal;
	if (!vb || vb.width <= 0 || vb.height <= 0) {
		return undefined;
	}

	// Where each picture sits, in the SVG's own units.
	const root = svg.getScreenCTM();
	const pics: Pic[] = [];
	const lines = svg.querySelector('g[stroke-width="0.25"]');
	if (root) {
		const toUser = root.inverse();
		for (const img of svg.querySelectorAll("image")) {
			const href = img.getAttribute("href") ?? img.getAttribute("xlink:href");
			const own = img.getScreenCTM();
			if (!href || !own) {
				continue;
			}
			pics.push({
				href,
				m: toUser.multiply(own),
				x: img.x.baseVal.value,
				y: img.y.baseVal.value,
				w: img.width.baseVal.value,
				h: img.height.baseVal.value,
				opacity: Number(img.getAttribute("opacity") ?? 1),
				fill: img.getAttribute("preserveAspectRatio") === "none",
				floor: img.getAttribute("data-floor") === "1",
				over:
					!!lines &&
					(lines.compareDocumentPosition(img) &
						Node.DOCUMENT_POSITION_FOLLOWING) !==
						0,
				...(img.getAttribute("data-stain")
					? {
							stain: {
								color: img.getAttribute("data-stain")!,
								inside: img.getAttribute("data-clip") ?? "",
							},
						}
					: {}),
				...(img.getAttribute("data-cover")
					? {
							cover: img
								.getAttribute("data-cover")!
								.split(" ")
								.map(Number) as Pic["cover"],
						}
					: {}),
			});
		}
	}

	// The frame, and anything of the floor picture out past it.
	let x0 = vb.x;
	let y0 = vb.y;
	let x1 = vb.x + vb.width;
	let y1 = vb.y + vb.height;
	for (const pic of pics) {
		if (!pic.floor) {
			continue;
		}
		for (const [cx, cy] of [
			[pic.x, pic.y],
			[pic.x + pic.w, pic.y],
			[pic.x, pic.y + pic.h],
			[pic.x + pic.w, pic.y + pic.h],
		] as const) {
			const at = new DOMPoint(cx, cy).matrixTransform(pic.m);
			x0 = Math.min(x0, at.x);
			y0 = Math.min(y0, at.y);
			x1 = Math.max(x1, at.x);
			y1 = Math.max(y1, at.y);
		}
	}
	x0 = Math.max(x0, vb.x - OUT_X);
	y0 = Math.max(y0, vb.y - OUT_Y);
	x1 = Math.min(x1, vb.x + vb.width + OUT_X);
	y1 = Math.min(y1, vb.y + vb.height + OUT_Y);
	// NO FINER THAN THE CARD IS EVER SENT IT HERE (see gpu/cardSize.ts: the
	// court at the top step's pictures, whatever the step): a phone's top is
	// some 1200 pixels across, and the court painted 2080 across was 8.7 MB
	// of the page's for the length of a game, the card given a copy shrunk
	// from it.
	const ppu = Math.min(
		pxPerUnit,
		pictureMostTop() / Math.max(x1 - x0, y1 - y0),
	);
	const canvas = makeCanvas();
	canvas.width = Math.round((x1 - x0) * ppu);
	canvas.height = Math.round((y1 - y0) * ppu);
	// (Handed to a phone's court as its pixels: see courtHost.ts.)
	const pen = coarseHere() ? readBackPen : pen2d;
	const ctx = pen(canvas)!;

	const clone = svg.cloneNode(true) as SVGSVGElement;
	for (const g of clone.querySelectorAll('g[stroke-width="0.25"]')) {
		g.remove();
	}
	const along = !!clone.querySelector('[data-boards="planks"]');
	// (Nor the light painted on the page's court - its bright middle, its dark
	// edges: the 3D floor is lit by the building's own, as bright at its
	// sidelines as at its middle, as a real one is on TV.)
	for (const lit of clone.querySelectorAll("[data-lit]")) {
		lit.remove();
	}
	for (const img of clone.querySelectorAll("image")) {
		img.remove();
	}
	const svgW = Math.round(vb.width * ppu);
	const svgH = Math.round(vb.height * ppu);
	clone.setAttribute("width", String(svgW));
	clone.setAttribute("height", String(svgH));
	clone.setAttribute("xmlns", "http://www.w3.org/2000/svg");
	const xml = new XMLSerializer().serializeToString(clone);
	const missing: string[] = [];
	// (The floor picture there to draw, but not where it goes.)
	if (!root && svg.querySelector("image[data-floor]")) {
		missing.push("floor picture (not laid out)");
	}
	// What lies over the lines, by itself (see CourtPicture mid).
	const overCanvas = pics.some((pic) => pic.over) ? makeCanvas() : undefined;
	if (overCanvas) {
		overCanvas.width = 2 * OVER_WIDE * OVER_PX;
		overCanvas.height = COURT_H * OVER_PX;
	}
	const over = overCanvas ? pen(overCanvas) : undefined;
	// A picture of the whole floor goes down first, everything else over it.
	const drawPic = async (pic: Pic) => {
		let img: PicSource;
		try {
			img = await loadReadable(pic.href);
		} catch {
			missing.push(
				`${pic.floor ? "floor picture" : "picture"} ${pic.href.slice(-40)}`,
			);
			return;
		}
		let { x, y, w, h } = pic;
		const { w: nw, h: nh } = sourceSize(img);
		if (!pic.fill && nw > 0 && nh > 0) {
			// Fit inside its box, centered, keeping its shape.
			const s = Math.min(w / nw, h / nh);
			x += (w - nw * s) / 2;
			y += (h - nh * s) / 2;
			w = nw * s;
			h = nh * s;
		}
		const put = (on: PicPen, scale: number, left: number, top: number) => {
			const m = pic.m;
			on.save();
			on.globalAlpha = pic.opacity;
			on.setTransform(
				m.a * scale,
				m.b * scale,
				m.c * scale,
				m.d * scale,
				(m.e - left) * scale,
				(m.f - top) * scale,
			);
			if (pic.stain) {
				const stained = stainOf(img, w * scale, h * scale, pic.stain.color);
				if (stained) {
					cutPaint(
						on,
						{
							shape: new Path2D(pic.stain.inside),
							box: { x, y, w, h },
							rule: "evenodd",
						},
						(g) => {
							g.drawImage(stained, x, y, w, h);
						},
					);
					letGoOf(stained);
				}
			} else {
				on.drawImage(img, x, y, w, h);
			}
			on.restore();
		};
		put(ctx, ppu, x0, y0);
		if (over && pic.over) {
			put(over, OVER_PX, COURT_W / 2 - OVER_WIDE, 0);
		}
		// (Its pixels in the floor's now: let go of, not held till it is
		// collected - see letGo.ts.)
		letGoOf(img);
	};
	for (const pic of pics) {
		if (pic.floor) {
			await drawPic(pic);
			if (pic.cover) {
				coverCenter(ctx, pic.cover, {
					x: (u) => (u - x0) * ppu,
					y: (v) => (v - y0) * ppu,
					v: (y) => y / ppu + y0,
					ppf: ppu,
				});
			}
		}
	}
	try {
		const drawn = await svgSource(xml);
		ctx.drawImage(
			drawn,
			Math.round((vb.x - x0) * ppu),
			Math.round((vb.y - y0) * ppu),
			svgW,
			svgH,
		);
		letGoOf(drawn);
	} catch {
		return undefined;
	}

	// The pictures, on top, each in its own place.
	for (const pic of pics) {
		if (!pic.floor) {
			await drawPic(pic);
		}
	}
	try {
		ctx.getImageData(0, 0, 1, 1);
	} catch {
		missing.push("unreadable");
	}
	let mid: Strip[] | undefined;
	if (overCanvas && over) {
		try {
			const { width, height } = overCanvas;
			const { data } = over.getImageData(0, 0, width, height);
			const near = Math.round(OVER_NEAR * OVER_PX);
			mid = midStripsClear((x, y) => {
				const px = Math.round((x - COURT_W / 2 + OVER_WIDE) * OVER_PX);
				const py = Math.round(y * OVER_PX);
				for (let j = -near; j <= near; j++) {
					for (let i = -near; i <= near; i++) {
						const at = ((py + j) * width + px + i) * 4 + 3;
						if ((data[at] ?? 0) > 100) {
							return true;
						}
					}
				}
				return false;
			});
		} catch {
			// (Unreadable: the lines whole.)
		}
		letGoOf(overCanvas);
	}
	return {
		canvas,
		...(mid ? { mid } : {}),
		x: x0,
		y: y0,
		w: x1 - x0,
		h: y1 - y0,
		boards: along || pics.some((pic) => pic.floor) ? PICTURE_BOARDS : 0,
		...(missing.length > 0 ? { missing: missing.join(", ") } : {}),
	};
};
