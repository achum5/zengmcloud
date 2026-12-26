import { assert, describe, test } from "vitest";
import { STORES } from "../../../../worker/db/Cache.ts";
import { SIM_INERT_STORES } from "../../../../worker/core/sync/publishGuards.ts";
import { serializeUniform } from "../../../../common/uniform.ts";
import { gearFor, kitsFor } from "./figure.ts";
import { isLefty } from "./lefty.ts";
import {
	ART_BACK_DIGITS,
	ART_DIGITS,
	ART_H,
	ART_H_BACK,
	ART_H_LETTERED,
	ART_JERSEY,
	ART_MARKS,
	ART_LETTERS,
	ART_PANELS,
	ART_SHORTS,
	ART_SWATCHES,
	ART_W,
	artAt,
	artColor,
	artScaleOf,
	CHEST_USUAL,
	chestSizeOf,
	DEFAULT_FIT,
	dressKit,
	type KitFit,
	type KitNeck,
	kitArtFromPixels,
	type KitArt,
	FIT_SQUARES,
	laidPixels,
	madeInOf,
	readFit,
	templateSeen,
	writeFit,
	writeMarkBox,
} from "./kitArt.ts";
import { bodyOf } from "./poses.ts";
import { printedOf, wrapsFor } from "./sculpt.ts";

const at = (
	wrap: ReturnType<typeof wrapsFor>["jersey"],
	U: number,
	S: number,
	F: number,
	notSide = false,
) => {
	const out = new Float64Array(2);
	artAt(wrap, U, S, F, notSide, out);
	return { x: out[0]!, y: out[1]! };
};

const inside = (x: number, p: { x: number; w: number }) =>
	x >= p.x && x < p.x + p.w;

describe("uniforms drawn from a picture", () => {
	const body = bodyOf();
	const { jersey, shorts } = wrapsFor(body);
	const chest = body.torso * 0.6;

	test("each side of him comes from its own panel, the right way round", () => {
		// Facing out, his chest from the middle of the front panel.
		const mid = at(jersey, chest, 0, body.depth * 0.5);
		assert.closeTo(mid.x, ART_PANELS.front.x + ART_PANELS.front.w / 2, 1);
		// His right (S < 0) on the left of the front panel, as you look at him.
		assert.isBelow(at(jersey, chest, -0.2, body.depth * 0.5).x, mid.x);
		// His back from the back panel, his left (S > 0) on its left: seen
		// from behind.
		const back = at(jersey, chest, 0, -body.depth * 0.5);
		assert.isTrue(inside(back.x, ART_PANELS.back));
		assert.isBelow(at(jersey, chest, 0.2, -body.depth * 0.5).x, back.x);
		// His sides from the side panels.
		assert.isTrue(inside(at(jersey, chest, -jersey.a, 0).x, ART_PANELS.right));
		assert.isTrue(inside(at(jersey, chest, jersey.a, 0).x, ART_PANELS.left));
		// The inside of a leg of his shorts never from a side panel.
		const inner = at(shorts, -0.5, -0.02, 0.01, true);
		assert.isTrue(inside(inner.x, ART_PANELS.front));
	});

	test("the panels meet where his front turns into his sides", () => {
		// Just either side of the turn: the front panel's edge, then the
		// side panel's.
		const r = Math.hypot(jersey.a, jersey.b);
		const before = jersey.turn - 0.001;
		const after = jersey.turn + 0.001;
		const point = (phi: number) =>
			at(jersey, chest, -jersey.a * Math.sin(phi), jersey.b * Math.cos(phi));
		assert.isAbove(r, 0);
		assert.closeTo(point(before).x, ART_PANELS.front.x, 1);
		assert.closeTo(
			point(after).x,
			ART_PANELS.right.x + ART_PANELS.right.w - 1,
			1,
		);
	});

	test("top to bottom: shoulders to the top of the jersey's band, hems to the bottom", () => {
		assert.closeTo(at(jersey, jersey.top, 0, 1).y, ART_JERSEY.y, 0.01);
		assert.closeTo(
			at(jersey, jersey.bottom, 0, 1).y,
			ART_JERSEY.y + ART_JERSEY.h - 1,
			0.01,
		);
		assert.closeTo(at(shorts, shorts.top, 0, 1).y, ART_SHORTS.y, 0.01);
		assert.closeTo(
			at(shorts, shorts.bottom - 1, 0, 1).y,
			ART_SHORTS.y + ART_SHORTS.h - 1,
			0.01,
		);
	});

	test("a picture is read: its swatches, its guides gone, the wrong shape refused", () => {
		assert.strictEqual(artScaleOf(ART_W, ART_H), 1);
		assert.strictEqual(artScaleOf(ART_W * 2, ART_H * 2), 2);
		assert.isUndefined(artScaleOf(ART_W * 5, ART_H * 5));
		assert.isUndefined(artScaleOf(ART_W, ART_W));
		assert.isUndefined(
			kitArtFromPixels(new Uint8ClampedArray(4 * 10 * 10), 10, 10, "x"),
		);

		const data = new Uint8ClampedArray(ART_W * ART_H * 4);
		const paint = (
			x0: number,
			y0: number,
			w: number,
			h: number,
			rgba: [number, number, number, number],
		) => {
			for (let y = y0; y < y0 + h; y++) {
				for (let x = x0; x < x0 + w; x++) {
					data.set(rgba, (y * ART_W + x) * 4);
				}
			}
		};
		// A green jersey with a magenta guide line left down the middle of
		// it, and a guide box left round nothing out in a corner.
		paint(0, ART_JERSEY.y, ART_W, ART_JERSEY.h, [0, 120, 60, 255]);
		paint(80, ART_JERSEY.y, 1, ART_JERSEY.h, [255, 0, 255, 255]);
		paint(0, ART_SHORTS.y, 10, 10, [255, 0, 255, 255]);
		// Gold numbers; the other swatches left clear.
		paint(
			ART_SWATCHES.number,
			ART_SWATCHES.y,
			ART_SWATCHES.size,
			ART_SWATCHES.size,
			[240, 180, 20, 255],
		);
		const art = kitArtFromPixels(data, ART_W, ART_H, "x")!;
		assert.strictEqual(art.number, "#f0b414");
		assert.isUndefined(art.numberEdge);
		assert.isUndefined(art.trim);
		const out = new Float64Array(3);
		// The guide line takes the green either side of it.
		assert.closeTo(artColor(art, 80, 40, out), 1, 1e-9);
		assert.deepEqual([...out], [0, 120, 60]);
		// The guide box out where nothing was painted is clear.
		assert.strictEqual(artColor(art, 4, ART_SHORTS.y + 4, out), 0);

		const kit = kitsFor(undefined, undefined)[0];
		const dressed = dressKit(kit, art);
		assert.strictEqual(dressed.number, "#f0b414");
		assert.strictEqual(dressed.numberEdge, kit.numberEdge);
		assert.strictEqual(dressKit(kit, undefined), kit);
	});

	test("a lettered picture keeps its settings, at any size", () => {
		assert.strictEqual(artScaleOf(ART_W, ART_H_LETTERED), 1);
		assert.strictEqual(artScaleOf(ART_W * 4, ART_H_LETTERED * 4), 4);
		assert.strictEqual(artScaleOf(ART_W * 4, ART_H_BACK * 4), 4);
		const fit: KitFit = {
			numberSize: 1.3,
			numberUp: -0.06,
			numberAcross: 0.45,
			backSize: 0.8,
			backUp: 0.04,
			nameSize: 1.5,
			nameUp: -0.02,
			nameArch: 0.6,
			trim: "picture",
			trimWidth: 1.45,
			neckTrim: true,
			neck: {
				width: 0.47,
				depth: 0.052,
				round: 2.15,
				point: 0.061,
				pointIn: 0.3,
				back: 0.03,
				trim: 0.8,
			},
		};
		for (const scale of [1, 2, 4]) {
			const W = ART_W * scale;
			const data = new Uint8ClampedArray(W * ART_H_LETTERED * scale * 4);
			assert.isUndefined(readFit(data, W, scale));
			writeFit(data, W, scale, fit);
			const read = readFit(data, W, scale)!;
			for (const key of Object.keys(fit) as (keyof KitFit)[]) {
				if (key === "trim") {
					assert.strictEqual(read.trim, "picture");
				} else if (key === "neckTrim") {
					assert.isTrue(read.neckTrim);
				} else if (key === "neck") {
					for (const k of Object.keys(fit.neck!) as (keyof KitNeck)[]) {
						assert.closeTo(read.neck![k], fit.neck![k], 0.01, k);
					}
				} else if (key === "noName") {
					assert.strictEqual(read.noName, fit.noName);
				} else {
					assert.closeTo(read[key] as number, fit[key] as number, 0.01, key);
				}
			}
			writeFit(data, W, scale, DEFAULT_FIT);
			assert.deepEqual(
				Object.values(readFit(data, W, scale)!).map((v) =>
					typeof v === "number" ? Math.round(v * 100) / 100 : v,
				),
				Object.values(DEFAULT_FIT),
			);
		}
	});

	test("his chest's marks drawn big: each where it is printed, at any size; none in a picture without", () => {
		for (const scale of [1, 4]) {
			const W = ART_W * scale;
			const H = ART_H_LETTERED * scale;
			const data = new Uint8ClampedArray(W * H * 4);
			writeFit(data, W, scale, DEFAULT_FIT);
			assert.isUndefined(kitArtFromPixels(data.slice(), W, H, "none")!.marks);
			const at = [100, 29.5, 15, 12.5] as const;
			writeMarkBox(data, W, scale, 1, at);
			// A box with nothing drawn for it is no mark.
			assert.isUndefined(kitArtFromPixels(data.slice(), W, H, "box")!.marks);
			const x0 = (ART_MARKS.xs[1] + 2) * scale;
			const y0 = (ART_MARKS.y + 1) * scale;
			for (let y = y0; y < y0 + 20 * scale; y++) {
				for (let x = x0; x < x0 + 24 * scale; x++) {
					data.set([200, 20, 40, 255], (y * W + x) * 4);
				}
			}
			const { marks } = kitArtFromPixels(data, W, H, "marks")!;
			assert.strictEqual(marks!.length, 1);
			assert.deepEqual(marks![0]!.drawn, [x0, y0, 24 * scale, 20 * scale]);
			for (const [i, v] of at.entries()) {
				assert.closeTo(marks![0]!.at[i]!, v, 0.21);
			}
		}
	});

	test("a small number off to one side; an older strip reads it centered", () => {
		const scale = 4;
		const W = ART_W * scale;
		const data = new Uint8ClampedArray(W * ART_H_LETTERED * scale * 4);
		writeFit(data, W, scale, {
			...DEFAULT_FIT,
			numberSize: 0.27,
			numberAcross: -0.5,
		});
		const read = readFit(data, W, scale)!;
		assert.closeTo(read.numberSize, 0.27, 0.01);
		assert.closeTo(read.numberAcross, -0.5, 0.01);
		// Without the newer squares (a picture made before them): the
		// number in the middle, no smaller than the older range.
		for (const i of [6, 5, 4, 3, 2].map((k) => FIT_SQUARES - k)) {
			for (let y = 308 * scale; y < 316 * scale; y++) {
				for (let x = (8 + i * 8) * scale; x < (16 + i * 8) * scale; x++) {
					data[(y * W + x) * 4 + 3] = 0;
				}
			}
		}
		const old = readFit(data, W, scale)!;
		assert.strictEqual(old.numberAcross, 0);
		assert.closeTo(old.numberSize, 0.5, 0.01);

		// Measured down a drawing, not set on a man: nearer the size a real one
		// is, and still a drawing's with its other settings written again.
		assert.strictEqual(read.drawn, undefined);
		assert.strictEqual(old.drawn, true);
		assert.isAbove(chestSizeOf(old), old.numberSize);
		assert.isBelow(chestSizeOf(old), CHEST_USUAL);
		writeFit(data, W, scale, { ...old, trimWidth: 1.5 });
		const again = readFit(data, W, scale)!;
		assert.strictEqual(again.drawn, true);
		assert.closeTo(again.numberSize, old.numberSize, 0.01);
		// Set on him, it is that size.
		writeFit(data, W, scale, { ...old, numberSize: 0.9, drawn: undefined });
		assert.closeTo(chestSizeOf(readFit(data, W, scale)!), 0.9, 0.01);
	});

	test("how far apart a name's letters are, only if a picture says", () => {
		const scale = 4;
		const W = ART_W * scale;
		const data = new Uint8ClampedArray(W * ART_H_LETTERED * scale * 4);
		writeFit(data, W, scale, { ...DEFAULT_FIT, nameGap: 0.24 });
		assert.closeTo(readFit(data, W, scale)!.nameGap!, 0.24, 0.002);
		writeFit(data, W, scale, DEFAULT_FIT);
		assert.isUndefined(readFit(data, W, scale)!.nameGap);
	});

	test("lettering goes by the jersey, not by how tall he is", () => {
		const usual = printedOf(bodyOf());
		assert.closeTo(printedOf(bodyOf(88)), usual, 0.03);
		assert.isBelow(usual, 1.05);
		assert.isAbove(usual, 0.9);
	});

	test("the number up top with the name under it, a real arch; an older strip keeps the narrow ones", () => {
		const scale = 4;
		const W = ART_W * scale;
		const data = new Uint8ClampedArray(W * ART_H_LETTERED * scale * 4);
		writeFit(data, W, scale, {
			...DEFAULT_FIT,
			backUp: 0.38,
			nameUp: -0.3,
			nameArch: 2.3,
		});
		const read = readFit(data, W, scale)!;
		assert.closeTo(read.backUp, 0.38, 0.005);
		assert.closeTo(read.nameUp, -0.3, 0.005);
		assert.closeTo(read.nameArch, 2.3, 0.04);
		for (const i of [4, 3, 2].map((k) => FIT_SQUARES - k)) {
			for (let y = 308 * scale; y < 316 * scale; y++) {
				for (let x = (8 + i * 8) * scale; x < (16 + i * 8) * scale; x++) {
					data[(y * W + x) * 4 + 3] = 0;
				}
			}
		}
		const old = readFit(data, W, scale)!;
		assert.closeTo(old.backUp, 0.248, 0.005);
		assert.closeTo(old.nameUp, -0.25, 0.005);
		assert.strictEqual(old.nameArch, 1);
	});

	test("a trim drawn by the game: its width, a neck trim of its own; an older strip, one of the usual width", () => {
		const scale = 4;
		const W = ART_W * scale;
		const data = new Uint8ClampedArray(W * ART_H_LETTERED * scale * 4);
		writeFit(data, W, scale, {
			...DEFAULT_FIT,
			trimWidth: 1.45,
			neckTrim: true,
		});
		const read = readFit(data, W, scale)!;
		assert.strictEqual(read.trim, "game");
		assert.closeTo(read.trimWidth, 1.45, 0.01);
		assert.isTrue(read.neckTrim);
		assert.isUndefined(read.noName);
		writeFit(data, W, scale, { ...DEFAULT_FIT, neckTrim: true, noName: true });
		const bare = readFit(data, W, scale)!;
		assert.isTrue(bare.noName);
		assert.isTrue(bare.neckTrim);
		writeFit(data, W, scale, { ...DEFAULT_FIT, trimWidth: 0 });
		assert.strictEqual(readFit(data, W, scale)!.trimWidth, 0);
		const i = FIT_SQUARES - 1;
		for (let y = 308 * scale; y < 316 * scale; y++) {
			for (let x = (8 + i * 8) * scale; x < (16 + i * 8) * scale; x++) {
				data[(y * W + x) * 4 + 3] = 0;
			}
		}
		const old = readFit(data, W, scale)!;
		assert.strictEqual(old.trimWidth, 1);
		assert.isFalse(old.neckTrim);
	});

	test("a striped trim swatch: the trim's one color its outermost band", () => {
		const scale = 2;
		const W = ART_W * scale;
		const data = new Uint8ClampedArray(W * ART_H * scale * 4);
		// Red, black, white, black, red, top to bottom.
		const bands: [number, number, number, number][] = [
			[206, 17, 65, 255],
			[0, 0, 0, 255],
			[255, 255, 255, 255],
			[0, 0, 0, 255],
			[206, 17, 65, 255],
		];
		const S = ART_SWATCHES.size * scale;
		for (let y = 0; y < S; y++) {
			const band = bands[Math.floor((y / S) * bands.length)]!;
			for (let x = 0; x < S; x++) {
				data.set(
					band,
					((ART_SWATCHES.y * scale + y) * W + ART_SWATCHES.trim * scale + x) *
						4,
				);
			}
		}
		assert.strictEqual(
			kitArtFromPixels(data, W, ART_H * scale, "x")!.trim,
			"#ce1141",
		);
	});

	test("a lettered picture's characters: as wide as painted, standing on one line", () => {
		const scale = 2;
		const W = ART_W * scale;
		const data = new Uint8ClampedArray(W * ART_H_LETTERED * scale * 4);
		const paint = (
			x0: number,
			y0: number,
			w: number,
			h: number,
			rgba: [number, number, number, number],
		) => {
			for (let y = y0; y < y0 + h; y++) {
				for (let x = x0; x < x0 + w; x++) {
					data.set(rgba, (y * W + x) * 4);
				}
			}
		};
		const cell = (row: { x: number; y: number; w: number }, i: number) => ({
			x: (row.x + i * row.w) * scale,
			y: row.y * scale,
		});
		// A narrow 1 and a wide 7, a little lower, each with its magenta
		// outline left round its cell; an A on a cell painted white all over.
		const one = cell(ART_DIGITS, 1);
		const seven = cell(ART_DIGITS, 7);
		paint(seven.x, seven.y, ART_DIGITS.w * scale, 1, [255, 0, 255, 255]);
		paint(one.x + 20, one.y + 8, 8, 40, [0, 90, 50, 255]);
		paint(seven.x + 6, seven.y + 12, 34, 40, [0, 90, 50, 255]);
		const a = cell(ART_LETTERS[0]!, 0);
		paint(a.x + 2, a.y + 2, 28, 36, [255, 255, 255, 255]);
		paint(a.x + 8, a.y + 6, 16, 26, [200, 160, 40, 255]);
		const art = kitArtFromPixels(data, W, ART_H_LETTERED * scale, "x")!;
		const g = art.glyphs!;
		assert.deepEqual(Object.keys(g).sort(), ["1", "7", "A"]);
		assert.deepEqual(g["1"], [one.x + 20, one.y + 8, 8, 44]);
		assert.deepEqual(g["7"], [seven.x + 6, one.y + 8, 34, 44]);
		// The A's white ground keyed out: just the letter.
		assert.deepEqual(g["A"], [a.x + 8, a.y + 6, 16, 26]);
		assert.strictEqual(data[((a.y + 4) * W + a.x + 4) * 4 + 3], 0);
		// The outline left round the 7's cell is clear, not green.
		assert.strictEqual(data[(seven.y * W + seven.x + 10) * 4 + 3], 0);
		// Not lettered: no characters, no settings.
		const plain = kitArtFromPixels(
			new Uint8ClampedArray(ART_W * ART_H * 4),
			ART_W,
			ART_H,
			"y",
		)!;
		assert.isUndefined(plain.glyphs);
		assert.isUndefined(plain.fit);
	});

	test("a back number made otherwise than the chest's", () => {
		const scale = 2;
		const W = ART_W * scale;
		const picture = (h: number) => {
			const data = new Uint8ClampedArray(W * h * scale * 4);
			for (const [row, rgb] of [
				[ART_DIGITS, [255, 199, 44]],
				[ART_LETTERS[0]!, [29, 66, 138]],
				[ART_BACK_DIGITS, [29, 66, 138]],
			] as const) {
				if ((row.y + row.h) * scale > h * scale) {
					continue;
				}
				// (Its second character, the row's middle half of its cell.)
				for (let y = (row.y + 4) * scale; y < (row.y + 16) * scale; y++) {
					for (
						let x = (row.x + 1.25 * row.w) * scale;
						x < (row.x + 1.75 * row.w) * scale;
						x++
					) {
						data.set([...rgb, 255], (y * W + x) * 4);
					}
				}
			}
			return kitArtFromPixels(data, W, h * scale, "x")!;
		};
		const art = picture(ART_H_BACK);
		assert.deepEqual(Object.keys(art.glyphs!).sort(), ["1", "B"]);
		assert.strictEqual(art.glyphs!["1"]![1], (ART_DIGITS.y + 4) * scale);
		assert.strictEqual(
			art.backGlyphs!["1"]![1],
			(ART_BACK_DIGITS.y + 4) * scale,
		);
		assert.deepEqual(art.backGlyphs!.B, art.glyphs!.B);
		// A picture without the row: his back's are his chest's.
		assert.isUndefined(picture(ART_H_LETTERED).backGlyphs);
	});

	test("laid on him: nothing of a picture along or past the template's edges, at any size", () => {
		const seen = templateSeen();
		for (const scale of [1, 3]) {
			const W = ART_W * scale;
			const data = new Uint8ClampedArray(W * ART_H * scale * 4);
			// Red where the template shows; white where it never does, and in
			// the trim.
			for (let y = 0; y < ART_H * scale; y++) {
				for (let x = 0; x < W; x++) {
					const v = seen[Math.floor(y / scale) * ART_W + Math.floor(x / scale)];
					data.set(
						v === 1 ? [200, 20, 40, 255] : [255, 255, 255, 255],
						(y * W + x) * 4,
					);
				}
			}
			const art: KitArt = { id: "x", data, scale };
			const px = laidPixels(art);
			assert.strictEqual(px.length, W * ART_H * scale * 4);
			for (const band of [ART_JERSEY, ART_SHORTS]) {
				for (let y = band.y * scale; y < (band.y + band.h) * scale; y++) {
					for (let x = 0; x < W; x++) {
						const o = (y * W + x) * 4;
						if (px[o] !== 200 || px[o + 1] !== 20 || px[o + 3] !== 255) {
							assert.fail(
								`${x / scale}, ${y / scale} at ${scale}x: ${px.slice(o, o + 4).join()}`,
							);
						}
					}
				}
			}
			// (The picture itself as it was; the same pixels each time.)
			assert.strictEqual(data[0], 255);
			assert.strictEqual(laidPixels(art), px);
		}
		// The template's three: a good share of it shows, a strip of trim
		// round the jersey's neck and armholes, and its shorts nearly all.
		const count = (y0: number, h: number, v: number) =>
			seen.slice(y0 * ART_W, (y0 + h) * ART_W).filter((s) => s === v).length;
		assert.isAbove(
			count(ART_JERSEY.y, ART_JERSEY.h, 1),
			ART_W * ART_JERSEY.h * 0.5,
		);
		assert.isAbove(count(ART_JERSEY.y, ART_JERSEY.h, 2), ART_W * 8);
		assert.isAbove(
			count(ART_SHORTS.y, ART_SHORTS.h, 1),
			ART_W * ART_SHORTS.h * 0.95,
		);
	});

	test("laid on him: stripes and hoops run on to his armholes and his neck, and down his sides as painted", () => {
		const seen = templateSeen();
		const WHITE = [250, 250, 250, 255];
		const BLUE = [20, 40, 160, 255];
		// Painted all across its panels, but black in the trim and past it.
		const laidOf = (blue: (x: number, y: number) => boolean) => {
			const data = new Uint8ClampedArray(ART_W * ART_H * 4);
			for (let y = 0; y < ART_H; y++) {
				for (let x = 0; x < ART_W; x++) {
					data.set(
						seen[y * ART_W + x] !== 1 && y < 60
							? [0, 0, 0, 255]
							: blue(x, y)
								? BLUE
								: WHITE,
						(y * ART_W + x) * 4,
					);
				}
			}
			return laidPixels({ id: "x", data, scale: 1 });
		};
		for (const blue of [
			(x: number) => x % 8 === 4,
			(_x: number, y: number) => y % 32 > 20,
		]) {
			const px = laidOf(blue);
			let wrong = 0;
			let all = 0;
			for (const band of [ART_JERSEY, ART_SHORTS]) {
				for (let y = band.y; y < band.y + band.h; y++) {
					for (let x = 0; x < ART_W; x++) {
						// (Over the tops of his shoulders nothing is painted level
						// with it: a hoop has nowhere to go on from.)
						if (y < 12 && blue.length > 1) {
							continue;
						}
						all += 1;
						const o = (y * ART_W + x) * 4;
						wrong += px[o] === (blue(x, y) ? BLUE : WHITE)[0] ? 0 : 1;
					}
				}
			}
			assert.isBelow(wrong, all * 0.01);
		}
	});

	test("laid on him: what is painted right on under his trim is there as painted, a mark half under it whole", () => {
		const data = new Uint8ClampedArray(ART_W * ART_H * 4);
		for (let i = 0; i < ART_W * ART_H; i++) {
			const x = i % ART_W;
			const y = Math.floor(i / ART_W);
			// (Pinstripes, and a mark across the point of his collar.)
			const mark = Math.abs(x - 80) < 5 && y >= 36 && y < 48;
			data.set(
				mark
					? [200, 20, 40, 255]
					: x % 8 === 4
						? [20, 40, 160, 255]
						: [250, 250, 250, 255],
				i * 4,
			);
		}
		const end = ART_JERSEY.h * ART_W * 4;
		assert.deepStrictEqual(
			laidPixels({ id: "x", data, scale: 1 }).slice(0, end),
			data.slice(0, end),
		);
	});

	test("a picture's own trim, its swatch left clear: its trim's colors, from the jersey's edge in", () => {
		const seen = templateSeen();
		const data = new Uint8ClampedArray(ART_W * ART_H * 4);
		// Nothing shows: white. The trim: gold at the edge, black inside it.
		// The jersey: green.
		const trimOf = (x: number, y: number) => {
			for (let d = 1; d < 4; d++) {
				for (const [dx, dy] of [
					[d, 0],
					[-d, 0],
					[0, d],
					[0, -d],
				] as const) {
					if (seen[(y + dy) * ART_W + x + dx] === 0) {
						return d === 1 ? [240, 180, 20, 255] : [0, 0, 0, 255];
					}
				}
			}
			return [0, 0, 0, 255];
		};
		for (let y = 0; y < ART_JERSEY.h; y++) {
			for (let x = 0; x < ART_W; x++) {
				const v = seen[y * ART_W + x];
				data.set(
					v === 1
						? [0, 120, 60, 255]
						: v === 0
							? [255, 255, 255, 255]
							: trimOf(x, y),
					(y * ART_W + x) * 4,
				);
			}
		}
		const swatch = (px: Uint8ClampedArray, row: number) => {
			const o = ((ART_SWATCHES.y + row) * ART_W + ART_SWATCHES.trim + 12) * 4;
			return Array.from(px.subarray(o, o + 4));
		};
		const art: KitArt = {
			id: "x",
			data,
			scale: 1,
			fit: { ...DEFAULT_FIT, trim: "picture" },
		};
		const px = laidPixels(art);
		assert.deepEqual(swatch(px, 1), [240, 180, 20, 255]);
		assert.deepEqual(swatch(px, ART_SWATCHES.size - 2), [0, 0, 0, 255]);
		// A trim swatch of its own wins; the game's trim has none from it.
		for (const fit of [
			{ ...DEFAULT_FIT, trim: "picture" as const },
			DEFAULT_FIT,
		]) {
			const own = laidPixels({
				id: "y",
				data,
				scale: 1,
				fit,
				...(fit.trim === "picture" ? { trim: "#ffffff" } : {}),
			});
			assert.deepEqual(swatch(own, 1), [0, 0, 0, 0]);
		}
	});

	test("a picture's jersey and shorts made in the color most of them shows", () => {
		const seen = templateSeen();
		const data = new Uint8ClampedArray(ART_W * ART_H * 4);
		for (let y = 0; y < ART_H; y++) {
			for (let x = 0; x < ART_W; x++) {
				const o = (y * ART_W + x) * 4;
				if (y < ART_JERSEY.y + ART_JERSEY.h) {
					// Red, a white stripe down the middle, white where it never
					// shows.
					data.set(
						seen[y * ART_W + x] !== 1 || (x > 75 && x < 85)
							? [255, 255, 255, 255]
							: [200, 20, 40, 255],
						o,
					);
				} else if (y >= ART_SHORTS.y && y < ART_SHORTS.y + 20) {
					// The shorts mostly clear: a band of gold at the top.
					data.set([240, 180, 20, 255], o);
				}
			}
		}
		const art: KitArt = { id: "x", data, scale: 1 };
		assert.strictEqual(madeInOf(art, ART_JERSEY), "#c81428");
		assert.isUndefined(madeInOf(art, ART_SHORTS));
		const kit = kitsFor(undefined, undefined)[0];
		const dressed = dressKit(kit, art);
		assert.strictEqual(dressed.jersey, "#c81428");
		assert.strictEqual(dressed.shorts, kit.shorts);
	});

	test("the pictures are kept with the league: synced, and never in a sim's way", () => {
		assert.include(STORES, "jerseySkins");
		assert.isTrue(SIM_INERT_STORES.has("jerseySkins"));
	});
});

describe("a team's own jersey on the 3D floor", () => {
	const colors: [string, string, string] = ["#007a33", "#ba9653", "#ffffff"];

	test("a dark custom jersey is worn away, its colors at home", () => {
		const jersey = serializeUniform({
			base: "#111111",
			collar: [{ color: "#ffd700", width: 8 }],
			number: { color: "#ffd700", outline: "#ffffff" },
			shorts: { side: "#ff0000" },
			wordmark: { text: "Gold", color: "#ffd700" },
		});
		const [away, home] = kitsFor({ colors, jersey }, { colors, jersey });
		assert.strictEqual(away.jersey, "#111111");
		assert.strictEqual(away.trim, "#ffd700");
		assert.strictEqual(away.number, "#ffd700");
		assert.strictEqual(away.numberEdge, "#ffffff");
		assert.strictEqual(away.stripe, "#ff0000");
		assert.strictEqual(away.chestText, "Gold");
		// At home: white, in the custom jersey's color.
		assert.notStrictEqual(home.jersey, "#111111");
		assert.strictEqual(home.trim, "#111111");
		assert.isUndefined(home.chestText);
	});

	test("a light custom jersey is worn at home", () => {
		const jersey = serializeUniform({ base: "#fafafa" });
		const [away, home] = kitsFor({ colors, jersey }, { colors, jersey });
		assert.strictEqual(home.jersey, "#fafafa");
		assert.notStrictEqual(away.jersey, "#fafafa");
	});

	test("the team's shoes, on everybody home and away", () => {
		const jersey = serializeUniform({
			shoes: { color: "#ff0000", sole: "#000000", stripe: "#ffffff" },
		});
		for (const kit of kitsFor({ colors, jersey }, { colors, jersey })) {
			for (let pid = 1; pid < 40; pid++) {
				const gear = gearFor(pid, kit);
				assert.strictEqual(gear.shoe, "#ff0000");
				assert.strictEqual(gear.sole, "#000000");
				assert.strictEqual(gear.accent, "#ffffff");
			}
		}
		// Otherwise, each his own.
		const kit = kitsFor({ colors }, { colors })[1];
		const own = new Set(
			Array.from({ length: 40 }, (_, pid) => gearFor(pid, kit).shoe),
		);
		assert.isAbove(own.size, 2);
	});

	test("a sleeve goes on his shooting arm", () => {
		const kit = kitsFor({ colors }, { colors })[1];
		let one = 0;
		let shooting = 0;
		let lefties = 0;
		for (let pid = 0; pid < 600; pid++) {
			const shoot = isLefty(pid) ? "L" : "R";
			const sleeve = gearFor(pid, kit).sleeve;
			if (sleeve && sleeve.arms !== "RL") {
				one += 1;
				if (sleeve.arms === shoot) {
					shooting += 1;
					if (shoot === "L") {
						lefties += 1;
					}
				}
			}
			// Picked for his shooting arm: whichever hand he shoots with.
			const picked = gearFor(pid, kit, {
				colors,
				picks: {
					sleeve: { arm: "shoot", length: "full", color: "team1" },
				},
			}).sleeve;
			assert.strictEqual(picked?.arms, shoot);
		}
		// Mostly the arm he shoots with - a left-hander's left too.
		assert.isAbove(shooting / one, 0.75);
		assert.isAbove(lefties, 0);
	});

	test("his hand picked, or the real man's: his sleeve goes with it", () => {
		const kit = kitsFor({ colors }, { colors })[1];
		const sleeve = { arm: "shoot", length: "full", color: "team1" } as const;
		for (let pid = 0; pid < 60; pid++) {
			for (const hand of ["L", "R"] as const) {
				assert.strictEqual(
					gearFor(pid, kit, { colors, picks: { sleeve, hand } }).sleeve?.arms,
					hand,
				);
				assert.strictEqual(
					gearFor(pid, kit, { colors, picks: { hand }, real: { sleeve } })
						.sleeve?.arms,
					hand,
				);
				assert.strictEqual(
					gearFor(pid, kit, { colors, picks: { sleeve }, real: { hand } })
						.sleeve?.arms,
					hand,
				);
			}
		}
	});

	test("what is picked is worn, the rest his own", () => {
		const kit = kitsFor({ colors }, { colors })[1];
		for (let pid = 0; pid < 40; pid++) {
			const own = gearFor(pid, kit);
			const picked = gearFor(pid, kit, {
				colors,
				picks: {
					sleeve: null,
					knee: { legs: "RL", color: "team2" },
					sock: "white",
					shoe: { color: "team1", sole: "black", stripe: "#123456" },
				},
			});
			assert.isUndefined(picked.sleeve);
			assert.deepEqual(picked.knee, { legs: "RL", color: colors[1] });
			assert.strictEqual(picked.shoe, colors[0]);
			assert.strictEqual(picked.accent, "#123456");
			// Untouched: as they were.
			assert.deepEqual(picked.tights, own.tights);
			assert.deepEqual(picked.wrist, own.wrist);
		}
		// Nothing picked: nothing changed.
		assert.deepEqual(gearFor(5, kit, { colors, picks: {} }), gearFor(5, kit));
	});

	test("no custom jersey: the usual uniforms", () => {
		const [away, home] = kitsFor({ colors }, { colors, jersey: "jersey3" });
		const [away2, home2] = kitsFor({ colors }, { colors });
		assert.deepEqual(away, away2);
		assert.deepEqual(home, home2);
	});
});
