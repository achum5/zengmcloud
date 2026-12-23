import { type PicCanvas, makeCanvas, pen2d } from "./canvases.ts";
import {
	makeCamera,
	MAIN_RIG,
	project,
	REPLAY_RIG,
	type Rig,
} from "./camera.ts";
import type { PlayerState } from "./evaluate.ts";
import { kitsFor, type Look } from "./figure.ts";
import {
	ART_BACK_DIGITS,
	ART_DIGITS,
	ART_GUIDE,
	ART_H,
	ART_H_BACK,
	ART_JERSEY,
	ART_LETTERS,
	ART_PANELS,
	ART_SETTINGS,
	FIT_SQUARES,
	ART_SHORTS,
	ART_SWATCHES,
	ART_W,
	artAt,
	type ArtWrap,
	CHEST_USUAL,
	COURT_FIT,
	DEFAULT_FIT,
	type KitArt,
	templateSeen,
	writeFit,
} from "./kitArt.ts";
import { bodyOf, type Body } from "./poses.ts";
import { LETTERING, printedOf, sculpt, wrapsFor } from "./sculpt.ts";

// THE TEMPLATE A TEAM'S UNIFORM IS PAINTED ON (see kitArt.ts): the jersey's
// and the shorts' panels, clear wherever they show on a player, magenta
// where they never do and where the trim goes, with the panels, his number
// and name and the swatches marked out in magenta too - all of which a
// picture loses when it is read. Under them, the lettering: the settings
// strip (as it is by default) and a cell for each character of the team's
// own type, each marked with its character, and one more for each digit on
// his back, if that isn't his chest number again.

// Which of the picture's pixels show on a player (1), and which the trim
// covers (2): him seen from all round, from up in the stands and from low
// down, arms up and legs wide, so his sides and the insides of his legs
// count. (Made once and kept: kitArt.ts templateSeen, which the template is
// drawn from - every picture painted on it read by the same - and
// kitTemplate.check.browser.ts says if this makes any other since.)
export const seenOnHim = async (): Promise<Uint8Array> => {
	const seen = new Uint8Array(ART_W * ART_H);
	const body = bodyOf();
	const art: KitArt = {
		id: "template",
		data: new Uint8ClampedArray(ART_W * ART_H * 4),
		scale: 1,
	};
	const look: Look = {
		kit: kitsFor(undefined, undefined)[0],
		kitArt: art,
		skin: "#8d5524",
		hair: "#1f1612",
		jerseyNumber: "",
		name: "",
		lastName: "",
		wordmark: "",
	};
	const views: [Rig, string, number][] = [
		[MAIN_RIG, "rebound", 12],
		[MAIN_RIG, "guard", 12],
		[REPLAY_RIG, "guard", 8],
	];
	for (const [rig, anim, turns] of views) {
		const viewW = 600;
		const viewH = 800;
		const cam = makeCamera(
			{ x: 47, width: viewW / 70, y: 25, z: 3.6 },
			viewW,
			viewH,
			rig,
		);
		const base = project(cam, { x: 47, y: 25.5, z: 0 });
		const k = base.k;
		const left = base.x - (body.H * 0.62 + 0.6) * k;
		const top = base.y - (body.H * 1.4 + 0.5) * k;
		const w = Math.ceil((body.H * 1.24 + 1.2) * k);
		const h = Math.ceil((body.H * 1.4 + 1.4) * k);
		for (let i = 0; i < turns; i++) {
			const st = {
				pid: 0,
				team: 0,
				shown: true,
				x: 47,
				y: 25.5,
				z: 0,
				yaw: ((i + 0.5) / turns) * Math.PI * 2,
				anim,
				phase: anim === "rebound" ? 0.5 : 0,
				moving: false,
				holding: false,
			} as PlayerState;
			sculpt(cam, st, body, look, 1, left, top, w, h, seen);
			// A breath between turns, so the page doesn't stall.
			await new Promise((resolve) => setTimeout(resolve, 0));
		}
	}
	return closeGaps(seen);
};

// Close the gaps between the pixels he showed: one mostly surrounded by
// pixels that showed, showed too.
export const closeGaps = (seen: Uint8Array): Uint8Array => {
	let from = seen;
	for (let pass = 0; pass < 3; pass++) {
		const out = from.slice();
		for (let y = 1; y < ART_H - 1; y++) {
			for (let x = 1; x < ART_W - 1; x++) {
				const i = y * ART_W + x;
				if (from[i] !== 0) {
					continue;
				}
				let n = 0;
				let most = 0;
				for (const j of [
					i - ART_W - 1,
					i - ART_W,
					i - ART_W + 1,
					i - 1,
					i + 1,
					i + ART_W - 1,
					i + ART_W,
					i + ART_W + 1,
				]) {
					if (from[j]! > 0) {
						n++;
						most = Math.max(most, from[j]!);
					}
				}
				if (n >= 4) {
					out[i] = most;
				}
			}
		}
		from = out;
	}
	return from;
};

// A box on the picture round his lettering: `size` heights tall at `u`
// torso lengths up him, `maxW` sheet half-widths across, on his front or
// his back (aS the sheet's half-width).
export const letteringBox = (
	wrap: ArtWrap,
	at: { u: number; size: number; maxW: number },
	front: boolean,
	body: Body = bodyOf(),
	aS = body.shoulderW * 1.1,
) => {
	const half = aS * Math.sin(at.maxW / 2);
	const u = body.torso * at.u;
	const tall = body.H * at.size * 0.38;
	const xy = new Float64Array(2);
	const F = front ? 1 : -1;
	artAt(wrap, u + tall, front ? -half : half, F, true, xy);
	const x0 = xy[0]!;
	const y0 = xy[1]!;
	artAt(wrap, u - tall, front ? half : -half, F, true, xy);
	return { x: x0, y: y0, w: xy[0]! - x0, h: xy[1]! - y0 };
};

export const kitTemplate = async (): Promise<PicCanvas> => {
	const seen = templateSeen();
	// His number on his chest; his name and number on his back.
	const { jersey } = wrapsFor(bodyOf());
	const printed = printedOf(bodyOf());
	return templateOf(
		seen,
		(
			[
				[
					{ ...LETTERING.number, size: LETTERING.number.size * CHEST_USUAL },
					true,
				],
				[LETTERING.name, false],
				[LETTERING.backNumber, false],
			] as const
		).map(([at, front]) =>
			letteringBox(jersey, { ...at, size: at.size * printed }, front),
		),
		"SHORTS",
		COURT_FIT,
	);
};

// The template, from which of its pixels show (see seenOnHim) and the boxes
// his lettering goes in - the lower band named for what it is.
export const templateOf = (
	seen: Uint8Array,
	boxes: { x: number; y: number; w: number; h: number }[],
	lower: string,
	fit = DEFAULT_FIT,
): PicCanvas => {
	const cv = makeCanvas();
	cv.width = ART_W;
	cv.height = ART_H_BACK;
	const g = pen2d(cv)!;
	const img = g.createImageData(ART_W, ART_H_BACK);
	const d = img.data;
	// Where nothing shows, a check; where the trim goes, solid.
	for (const band of [ART_JERSEY, ART_SHORTS]) {
		for (let y = band.y; y < band.y + band.h; y++) {
			for (let x = 0; x < ART_W; x++) {
				const i = y * ART_W + x;
				if (seen[i] === 1) {
					continue;
				}
				const dark = seen[i] === 2 || ((x >> 2) + (y >> 2)) % 2 === 0;
				d[i * 4] = dark ? 255 : 236;
				d[i * 4 + 1] = 0;
				d[i * 4 + 2] = dark ? 255 : 236;
				d[i * 4 + 3] = 255;
			}
		}
	}
	writeFit(d, ART_W, 1, fit);
	g.putImageData(img, 0, 0);
	g.fillStyle = ART_GUIDE;
	g.strokeStyle = ART_GUIDE;
	// The panels, marked off, and named in the gap under each band.
	g.textAlign = "center";
	g.textBaseline = "top";
	g.font = "bold 8px sans-serif";
	for (const band of [ART_JERSEY, ART_SHORTS]) {
		for (const [label, p] of [
			["R", ART_PANELS.right],
			[`${band === ART_JERSEY ? "JERSEY" : lower} FRONT`, ART_PANELS.front],
			["L", ART_PANELS.left],
			[`${band === ART_JERSEY ? "JERSEY" : lower} BACK`, ART_PANELS.back],
		] as const) {
			if (p.x > 0) {
				g.fillRect(p.x, band.y, 1, band.h + 8);
			}
			g.fillText(label, p.x + p.w / 2, band.y + band.h);
		}
	}
	// The boxes his lettering goes in.
	g.setLineDash([3, 2]);
	g.lineWidth = 1;
	for (const b of boxes) {
		g.strokeRect(
			Math.round(b.x) + 0.5,
			Math.round(b.y) + 0.5,
			Math.round(b.w),
			Math.round(b.h),
		);
	}
	g.setLineDash([]);
	// The swatches: his number, its edge, his name, the trim.
	const S = ART_SWATCHES.size;
	g.textAlign = "left";
	g.textBaseline = "middle";
	g.font = "bold 8px sans-serif";
	for (const [label, x] of [
		["NUMBER", ART_SWATCHES.number],
		["EDGE", ART_SWATCHES.numberEdge],
		["NAME", ART_SWATCHES.name],
		["TRIM", ART_SWATCHES.trim],
	] as const) {
		g.strokeRect(x - 0.5, ART_SWATCHES.y - 0.5, S + 1, S + 1);
		g.fillText(label, x + S + 3, ART_SWATCHES.y + S / 2);
	}
	// The lettering.
	g.fillText(
		"SETTINGS",
		ART_SETTINGS.x + FIT_SQUARES * ART_SETTINGS.size + 4,
		ART_SETTINGS.y + ART_SETTINGS.size / 2,
	);
	g.textBaseline = "bottom";
	g.fillText("NUMBER", ART_DIGITS.x, ART_DIGITS.y - 1);
	g.fillText("NAME", ART_LETTERS[0]!.x, ART_LETTERS[0]!.y - 1);
	g.fillText(
		"BACK NUMBER, IF DIFFERENT",
		ART_BACK_DIGITS.x,
		ART_BACK_DIGITS.y - 1,
	);
	g.textBaseline = "top";
	for (const row of [ART_DIGITS, ...ART_LETTERS, ART_BACK_DIGITS]) {
		for (const [i, ch] of [...row.chars].entries()) {
			const x = row.x + i * row.w;
			g.strokeRect(x + 0.5, row.y + 0.5, row.w - 1, row.h - 1);
			g.font = "6px sans-serif";
			g.fillText(ch, x + 2, row.y + 2);
		}
	}
	return cv;
};
