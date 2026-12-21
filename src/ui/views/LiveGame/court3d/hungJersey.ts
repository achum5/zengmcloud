import { makeCanvas, type PicCanvas, type PicPen, pen2d } from "./canvases.ts";
import type { Kit, Look } from "./figure.ts";
import { armLine, FLAT, neckLine } from "./hungFlat.ts";
import {
	ART_H,
	ART_JERSEY,
	ART_PANELS,
	ART_SWATCHES,
	ART_W,
	dressKit,
	type KitArt,
	laidPixels,
} from "./kitArt.ts";
import { bodyOf } from "./poses.ts";
import { bigSheet, shouldersOf, TRIM } from "./sculpt.ts";

// THE BACK OF HIS NEW JERSEY, PAINTED FLAT, for it held up (see gpu/hung.ts):
// the jersey he will play in - the team's own uniform picture where it has
// one (its back, its sides brought round to it), its trim round the neck and
// the armholes, his name and number in the team's own lettering, as big as
// on a man's back and set as they are there: the very sheet the game letters
// the players with (see sculpt.ts bigSheet).

// Pixels to a foot.
const PX = 208;

// The team's uniform picture laid on: its back panel, and the half of each
// side panel that comes round to it.
const layArt = (g: PicPen, art: KitArt, w: number, h: number) => {
	const s = art.scale;
	const c = makeCanvas(ART_W * s, ART_H * s);
	const p = pen2d(c);
	if (!p) {
		return;
	}
	const laid = laidPixels(art);
	p.putImageData(
		new ImageData(new Uint8ClampedArray(laid), c.width, c.height),
		0,
		0,
	);
	const { back, left, right } = ART_PANELS;
	const side = left.w / 2;
	const k = w / (back.w + side * 2);
	g.imageSmoothingEnabled = true;
	g.imageSmoothingQuality = "high";
	for (const [x, n, at] of [
		[left.x + side, side, 0],
		[back.x, back.w, side],
		[right.x, side, side + back.w],
	] as const) {
		g.drawImage(
			c,
			x * s,
			ART_JERSEY.y * s,
			n * s,
			ART_JERSEY.h * s,
			at * k,
			0,
			// (A hair over the next: no line between them.)
			n * k + 0.5,
			h,
		);
	}
	c.width = 0;
	c.height = 0;
};

// Its trim's bands, from the edge in: the team's picture's own, as its trim
// swatch has them (see kitArt.ts), or the trim's one color.
const bandsOf = (kit: Kit, art: KitArt | undefined, neck: boolean) => {
	if (!art) {
		return [kit.trim];
	}
	const laid = laidPixels(art);
	const s = art.scale;
	const sw = ART_SWATCHES;
	const x0 = neck && art.fit?.neckTrim ? sw.neckTrim : sw.trim;
	const n = sw.size - 2;
	return Array.from({ length: n }, (_, i) => {
		const x = Math.round((x0 + sw.size / 2) * s);
		const y = Math.round((sw.y + 1 + i) * s);
		const o = (y * ART_W * s + x) * 4;
		return laid[o + 3]! > 127
			? `rgb(${laid[o]}, ${laid[o + 1]}, ${laid[o + 2]})`
			: kit.trim;
	});
};

export const paintHungJersey = (
	worn: Kit,
	art: KitArt | undefined,
	lastName: string,
	jerseyNumber: string,
): PicCanvas => {
	const w = Math.round(FLAT.w * PX);
	const h = Math.round(FLAT.l * PX);
	const c = makeCanvas(w, h);
	const g = pen2d(c);
	if (!g) {
		return c;
	}
	const dressed = dressKit(worn, art);
	// (His name in his number's color, if the team has none of its own.)
	const kit = { ...dressed, name: dressed.name ?? dressed.number };
	g.fillStyle = kit.jersey;
	g.fillRect(0, 0, w, h);
	if (art) {
		layArt(g, art, w, h);
	}

	// Its trim, round the neck and down the armholes (drawn along its edges:
	// what is past them is no jersey).
	const body = bodyOf();
	const wide = body.H * TRIM * (art?.fit?.trimWidth ?? 1) * PX * 1.35;
	const lines = (neck: boolean) =>
		neck
			? [neckLine()]
			: [armLine(), armLine().map(([x, y]): [number, number] => [1 - x, y])];
	if (wide > 0) {
		g.lineJoin = "round";
		g.lineCap = "butt";
		for (const neck of [false, true]) {
			const bands = bandsOf(kit, art, neck);
			for (let i = bands.length - 1; i >= 0; i--) {
				g.strokeStyle = bands[i]!;
				g.lineWidth = (2 * wide * (i + 1)) / bands.length;
				for (const line of lines(neck)) {
					g.beginPath();
					line.forEach(([x, y], k) => {
						if (k === 0) {
							g.moveTo(x * w, y * h);
						} else {
							g.lineTo(x * w, y * h);
						}
					});
					g.stroke();
				}
			}
		}
	}

	// His name and number, off the sheet a man's back is lettered from: its
	// ends brought together, his spine down the middle.
	const look: Look = {
		kit,
		...(art ? { kitArt: art } : {}),
		skin: "#000000",
		hair: "#000000",
		jerseyNumber,
		name: lastName,
		lastName,
		wordmark: "",
		real: true,
	};
	const top = shouldersOf(body);
	const sheet = jerseyNumber
		? bigSheet(look, body, PX, top - FLAT.l)
		: undefined;
	if (sheet) {
		const { big, bigPpf, u0 } = sheet;
		const k = PX / bigPpf;
		const y = (top - u0) * PX;
		const half = Math.min(big.width / 2, w / 2 / k);
		g.imageSmoothingEnabled = true;
		g.imageSmoothingQuality = "high";
		g.drawImage(
			big,
			0,
			0,
			half,
			big.height,
			w / 2,
			y,
			half * k,
			big.height * k,
		);
		g.drawImage(
			big,
			big.width - half,
			0,
			half,
			big.height,
			w / 2 - half * k,
			y,
			half * k,
			big.height * k,
		);
	}
	return c;
};
