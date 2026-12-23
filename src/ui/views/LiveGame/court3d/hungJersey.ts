import { makeCanvas, type PicCanvas, type PicPen, pen2d } from "./canvases.ts";
import type { Look } from "./figure.ts";
import { armLine, FLAT, neckLine } from "./hungFlat.ts";
import {
	ART_H,
	ART_JERSEY,
	ART_PANELS,
	ART_SWATCHES,
	ART_W,
	type KitArt,
	laidAnew,
} from "./kitArt.ts";
import { bodyOf } from "./poses.ts";
import { bigSheet, collarDown, shouldersOf, TRIM, wrapsFor } from "./sculpt.ts";
import type { TeamUniform } from "./teamUniform.ts";

// THE BACK OF A MAN'S JERSEY, PAINTED FLAT, for it held up (see gpu/hung.ts)
// or on its hanger (see teamDay/stallJersey.ts): the jersey he plays in - the
// team's own uniform picture where it has one (its back, its sides brought
// round to it), its trim round the neck and the armholes, his name and number
// in the team's own lettering, as big as on a man's back and set as they are
// there: the very sheet the game letters the players with (see sculpt.ts
// bigSheet).

// Pixels to a foot, held up.
const HELD_PX = 208;

// Its trim: this wide on it (feet), a little wider than on a man.
const trimOf = (art: KitArt | undefined) =>
	bodyOf().H * TRIM * (art?.fit?.trimWidth ?? 1) * 1.35;
// Its collar hangs lower at the back than on a man, who fills it: what is
// under it on him - a league's logo, his name, his number - as much lower
// (feet).
const lowerOf = (art: KitArt | undefined) =>
	Math.max(
		0,
		FLAT.neck * FLAT.l +
			trimOf(art) -
			collarDown(bodyOf(), true, art?.fit?.trimWidth),
	);

// The team's uniform picture laid on: its back panel, and the half of each
// side panel that comes round to it. As far down it as on a man, up where he
// is lettered - what is on it there, a league's logo under his collar, clear
// of his name as it is on him - and from there on, more and more of it for
// the part of the jersey he tucks in (the picture has none of that).
const ART_ROWS = 40;
const LOWER_TO = 0.7;
const smoothstep = (x: number) => x * x * (3 - 2 * x);
const layArt = (
	g: PicPen,
	art: KitArt,
	laid: Uint8ClampedArray<ArrayBuffer>,
	w: number,
	h: number,
) => {
	const wrap = wrapsFor(bodyOf()).jersey;
	const worn = Math.min(1, (wrap.top - wrap.bottom) / FLAT.l);
	// (Under its collar all of `lower` lower, less and less down it.)
	const lower = lowerOf(art) / FLAT.l;
	const downTo = (r: number) =>
		r === 0
			? 0
			: h *
				(worn * r +
					(1 - worn) * r ** 3 +
					lower * (1 - smoothstep(Math.min(1, r / LOWER_TO))));

	const s = art.scale;
	const c = makeCanvas(ART_W * s, ART_H * s);
	const p = pen2d(c);
	if (!p) {
		return;
	}
	p.putImageData(new ImageData(laid, c.width, c.height), 0, 0);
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
		for (let i = 0; i < ART_ROWS; i++) {
			const y = downTo(i / ART_ROWS);
			g.drawImage(
				c,
				x * s,
				(ART_JERSEY.y + (ART_JERSEY.h * i) / ART_ROWS) * s,
				n * s,
				(ART_JERSEY.h * s) / ART_ROWS,
				at * k,
				y,
				// (A hair over the next, across and down: no line between them.)
				n * k + 0.5,
				downTo((i + 1) / ART_ROWS) - y + 0.5,
			);
		}
	}
	c.width = 0;
	c.height = 0;
};

// Its trim's bands, from the edge in: the team's picture's own, as its trim
// swatch has them (see kitArt.ts), or the trim's one color.
const bandsOf = (
	{ kit, art }: TeamUniform,
	laid: Uint8ClampedArray | undefined,
	neck: boolean,
) => {
	if (!art || !laid) {
		return [kit.trim];
	}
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

// Nobody's yet: the back of the team's jersey, `px` to a foot.
export const paintBlankJersey = (
	uniform: TeamUniform,
	px = HELD_PX,
): PicCanvas => {
	const { kit, art } = uniform;
	const w = Math.round(FLAT.w * px);
	const h = Math.round(FLAT.l * px);
	const c = makeCanvas(w, h);
	const g = pen2d(c);
	if (!g) {
		return c;
	}
	g.fillStyle = kit.jersey;
	g.fillRect(0, 0, w, h);
	const laid = art && laidAnew(art);
	if (laid) {
		layArt(g, art, laid, w, h);
	}

	// Its trim, round the neck and down the armholes (drawn along its edges:
	// what is past them is no jersey).
	const wide = trimOf(art) * px;
	const lines = (neck: boolean) =>
		neck
			? [neckLine()]
			: [armLine(), armLine().map(([x, y]): [number, number] => [1 - x, y])];
	if (wide > 0) {
		g.lineJoin = "round";
		g.lineCap = "butt";
		for (const neck of [false, true]) {
			const bands = bandsOf(uniform, laid, neck);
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

	return c;
};

// His: `blank` with his name and number on it (one he shares with the rest of
// the team left as it is, his painted on a new one).
export const paintHungJersey = (
	uniform: TeamUniform,
	blank: PicCanvas,
	lastName: string,
	jerseyNumber: string,
): PicCanvas => {
	const { kit, art } = uniform;
	const { width: w, height: h } = blank;
	const px = w / FLAT.w;
	const c = makeCanvas(w, h);
	const g = pen2d(c);
	if (!g) {
		return c;
	}
	g.drawImage(blank, 0, 0);

	// His name and number, off the sheet a man's back is lettered from: its
	// ends brought together, his spine down the middle.
	const body = bodyOf();
	const look: Look = {
		// (His name in his number's color, if the team has none of its own.)
		kit: { ...kit, name: kit.name ?? kit.number },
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
		? bigSheet(look, body, px, top - FLAT.l)
		: undefined;
	if (sheet) {
		const { big, bigPpf, u0 } = sheet;
		const k = px / bigPpf;
		const y = (top - u0 + lowerOf(art)) * px;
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
		// (His alone, and laid on: let go of now - a room has fifteen of them.)
		big.width = 0;
		big.height = 0;
	}
	return c;
};
