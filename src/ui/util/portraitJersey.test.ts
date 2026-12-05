import { assert, describe, test } from "vitest";
import {
	ART_H,
	ART_JERSEY,
	ART_PANELS,
	ART_SWATCHES,
	ART_W,
	kitArtFromPixels,
	templateSeen,
} from "../views/LiveGame/court3d/kitArt.ts";
import { portraitJerseyKey } from "../../common/portraitJerseyKey.ts";
import { DEFAULT_JERSEY, DEFAULT_TEAM_COLORS } from "../../common/constants.ts";
import {
	PORTRAIT_BOX,
	PORTRAIT_JERSEY,
	legibleBands,
	pictureAt,
	placeMark,
	portraitCutOf,
	portraitJerseySvg,
	portraitOf,
} from "./portraitJersey.ts";

const W = ART_W;
const H = ART_H;
const BLUE = [20, 60, 160];
const GOLD = [255, 200, 40];
const RED = [200, 20, 40];

// A picture painted blue, with a red square on his right strap (as you face
// him, the left one) and a trim swatch gold at the edge, blue inside.
const picture = (marks: [number, number, number, number, number[]][] = []) => {
	const data = new Uint8ClampedArray(W * H * 4);
	const put = (x: number, y: number, c: number[]) => {
		const o = (y * W + x) * 4;
		data[o] = c[0]!;
		data[o + 1] = c[1]!;
		data[o + 2] = c[2]!;
		data[o + 3] = 255;
	};
	for (let y = ART_JERSEY.y; y < ART_JERSEY.y + ART_JERSEY.h; y++) {
		for (let x = 0; x < W; x++) {
			put(x, y, BLUE);
		}
	}
	for (let y = 18; y < 22; y++) {
		for (let x = 55; x < 59; x++) {
			put(x, y, RED);
		}
	}
	for (const [x0, y0, x1, y1, c] of marks) {
		for (let y = y0; y < y1; y++) {
			for (let x = x0; x < x1; x++) {
				put(x, y, c);
			}
		}
	}
	for (let r = 0; r < ART_SWATCHES.size; r++) {
		for (let x = 0; x < ART_SWATCHES.size; x++) {
			put(ART_SWATCHES.trim + x, ART_SWATCHES.y + r, r < 8 ? GOLD : BLUE);
		}
	}
	return kitArtFromPixels(data, W, H, "test")!;
};

describe("portraitJersey", () => {
	test("his straps on the portrait are his straps on the picture", () => {
		const seen = templateSeen();
		const at = new Float64Array(2);
		const shows = (x: number, y: number) =>
			seen[Math.floor(y) * W + Math.floor(x)]! !== 0;
		// Down the middle of each strap, the picture shows.
		for (const y of [525, 545, 565, 580]) {
			for (const x of [y < 560 ? 102 : 115, y < 560 ? 298 : 285]) {
				pictureAt(x, y, at);
				assert.isTrue(
					shows(at[0]!, at[1]!),
					`(${x}, ${y}) -> (${at[0]}, ${at[1]})`,
				);
				const { x: x0, w } = ART_PANELS.front;
				assert.isAtLeast(at[0]!, x0);
				assert.isAtMost(at[0]!, x0 + w);
			}
		}
		// Under his neck, the middle of him is the middle of the front.
		pictureAt(200, 598, at);
		assert.closeTo(at[0]!, ART_PANELS.front.x + ART_PANELS.front.w / 2, 1);
	});

	test("his jersey is as big on him as faces.js's own", () => {
		// faces.js's jersey (jersey3) is its lines with its black trim along
		// them, 16 wide, and a black outline 6 wide round the rest.
		const pts = [...PORTRAIT_JERSEY.matchAll(/(-?[\d.]+) (-?[\d.]+)/g)].map(
			(m) => [Number(m[1]), Number(m[2])] as const,
		);
		const inside = (x: number, y: number) => {
			let n = false;
			for (let i = 0, j = pts.length - 1; i < pts.length; j = i++) {
				const [xi, yi] = pts[i]!;
				const [xj, yj] = pts[j]!;
				if (yi > y !== yj > y && x < ((xj - xi) * (y - yi)) / (yj - yi) + xi) {
					n = !n;
				}
			}
			return n;
		};
		for (const [x, y, d] of [
			// Out past his armholes, the trim's 8.
			[89.91, 530, -1],
			[89.39, 545, -1],
			// Up off his neck.
			[200, 590, 0],
		] as const) {
			if (d < 0) {
				assert.isTrue(inside(x - 7.5, y), `${x - 7.5}, ${y}`);
				assert.isFalse(inside(x - 8.5, y), `${x - 8.5}, ${y}`);
				assert.isTrue(inside(400 - x + 7.5, y));
				assert.isFalse(inside(400 - x + 8.5, y));
			} else {
				assert.isTrue(inside(x, y - 7.5));
				assert.isFalse(inside(x, y - 8.5));
			}
		}
		// Up past the top of his strap, the outline's 3.
		assert.isTrue(inside(100, 515 - 2.5 / Math.cos(Math.atan(0.5))));
		assert.isFalse(inside(100, 515 - 3.5 / Math.cos(Math.atan(0.5))));
		// The same both sides, so faces.js's stretch for his size keeps it on
		// him (it centers on the jersey's middle).
		const xs = pts.map(([x]) => x);
		assert.closeTo(Math.min(...xs) + Math.max(...xs), 400, 0.01);
	});

	test("the picture's colors, its trim's bands and what's on the strap", () => {
		const made = portraitOf(picture(), { jersey: "#888888", trim: "#123456" });
		assert.strictEqual(made.madeIn, "#143ca0");
		// (Gold at the edge; the blue inside it is the jersey's own.)
		assert.deepEqual(
			made.trim.arms.map((b) => b.color),
			["#ffc828"],
		);
		assert.deepEqual(made.trim.neck, made.trim.arms);
		const { data, width, height } = made.pixels;
		assert.strictEqual(width * height * 4, data.length);
		let red = 0;
		for (let i = 0; i < data.length; i += 4) {
			if (data[i]! > 150 && data[i + 2]! < 90) {
				red++;
			}
		}
		// (The red square, on his right strap - left on the portrait.)
		assert.isAbove(red, 20);
		let redX = 0;
		for (let i = 0; i < data.length; i += 4) {
			if (data[i]! > 150 && data[i + 2]! < 90) {
				redX += ((i / 4) % width) / red;
			}
		}
		assert.isBelow(PORTRAIT_BOX.x + redX / (width / PORTRAIT_BOX.w), 200);
	});

	test("a mark by his neck shows whole, lettering the bottom cuts not at all", () => {
		const count = (data: Uint8ClampedArray, c: number[]) => {
			let n = 0;
			for (let i = 0; i < data.length; i += 4) {
				if (
					Math.abs(data[i]! - c[0]!) +
						Math.abs(data[i + 1]! - c[1]!) +
						Math.abs(data[i + 2]! - c[2]!) <
					30
				) {
					n++;
				}
			}
			return n;
		};
		// A maker's mark beside his neck (where the pictures have the swoosh),
		// and the top of a word across his chest, running on below.
		const { data } = portraitOf(
			picture([
				[46, 31, 60, 35, RED],
				[66, 40, 94, 60, GOLD],
			]),
			{ jersey: "#888888", trim: "#123456" },
		).pixels;
		assert.isAbove(count(data, RED), 100);
		assert.strictEqual(count(data, GOLD), 0);
		// (The same word higher up, ending above the bottom, shows.)
		const high = portraitOf(picture([[66, 36, 94, 40, GOLD]]), {
			jersey: "#888888",
			trim: "#123456",
		}).pixels;
		assert.isAbove(count(high.data, GOLD), 0);
	});

	test("a swoosh goes whole on his strap, centered between the trims", () => {
		// The swoosh as the pictures have it: 17 x 5 by his right armhole.
		const clear = { arm: 12, neck: 12 };
		const box = placeMark(
			{ w: 68, h: 20, scale: 4, x: 44.75, y: 30.75 },
			clear,
		)!;
		assert.isDefined(box);
		// The picture's size, or near it; inside the portrait.
		assert.isAbove(box.w, 30);
		assert.closeTo(box.w / box.h, 17 / 5, 0.01);
		assert.isAtMost(box.y + box.h, 597);
		// Clear of his armhole and his neck by as much as asked, and as far
		// from the one as the other where it is.
		const apart = (pts: [number, number][]) =>
			Math.min(
				...pts.map(([x, y]) =>
					Math.hypot(
						Math.max(box.x - x, 0, x - box.x - box.w),
						Math.max(box.y - y, 0, y - box.y - box.h),
					),
				),
			);
		const curve = (
			p0: number[],
			p1: number[],
			p2: number[],
			p3: number[],
		): [number, number][] =>
			Array.from({ length: 257 }, (_, i) => {
				const t = i / 256;
				const u = 1 - t;
				return [0, 1].map(
					(k) =>
						u * u * u * p0[k]! +
						3 * u * u * t * p1[k]! +
						3 * u * t * t * p2[k]! +
						t * t * t * p3[k]!,
				) as [number, number];
			});
		// (His jersey's edges are 8 out past the lines faces.js draws.)
		const arm = apart(curve([90, 520], [90, 580], [80, 610], [80, 610])) + 8;
		const neck =
			apart(curve([110, 510], [110, 510], [120, 590], [200, 590])) + 8;
		assert.isAtLeast(arm, clear.arm - 0.05);
		assert.isAtLeast(neck, clear.neck - 0.05);
		assert.closeTo(arm, neck, 1);
		// (One on his left strap goes the same, the other side.)
		const other = placeMark(
			{ w: 68, h: 20, scale: 4, x: 160 - 44.75 - 17, y: 30.75 },
			clear,
		)!;
		assert.closeTo(other.x, 400 - box.x - box.w, 0.01);
	});

	test("the trim a picture paints along its own neck isn't on his straps", () => {
		// A blue jersey with a gold trim, and gold painted along its neck on
		// the straps (where the portrait's straps would show it).
		const withNeck = (body: number[]) => {
			const data = new Uint8ClampedArray(W * H * 4);
			const put = (x: number, y: number, c: number[]) => {
				const o = (y * W + x) * 4;
				data.set([c[0]!, c[1]!, c[2]!, 255], o);
			};
			for (let y = ART_JERSEY.y; y < ART_JERSEY.y + ART_JERSEY.h; y++) {
				for (let x = 0; x < W; x++) {
					put(x, y, body);
				}
			}
			const seen = templateSeen();
			const { x: x0, w } = ART_PANELS.front;
			const mid = x0 + w / 2;
			let painted = 0;
			for (let y = 0; y < ART_JERSEY.h; y++) {
				if (seen[y * W + mid] === 1) {
					break;
				}
				let x = mid - 1;
				while (x > x0 && seen[y * W + x] !== 1) {
					x--;
				}
				for (let k = 0; k < 4 && seen[y * W + x - k] === 1; k++) {
					put(x - k, y, GOLD);
					painted++;
				}
			}
			for (let r = 0; r < ART_SWATCHES.size; r++) {
				for (let x = 0; x < ART_SWATCHES.size; x++) {
					put(ART_SWATCHES.trim + x, ART_SWATCHES.y + r, GOLD);
				}
			}
			assert.isAbove(painted, 20);
			return kitArtFromPixels(data, W, H, "test")!;
		};
		const golds = (art: ReturnType<typeof withNeck>) => {
			const { data } = portraitOf(art, {
				jersey: "#888888",
				trim: "#123456",
			}).pixels;
			let n = 0;
			for (let i = 0; i < data.length; i += 4) {
				if (data[i]! > 200 && data[i + 1]! > 150 && data[i + 2]! < 90) {
					n++;
				}
			}
			return n;
		};
		assert.strictEqual(golds(withNeck(BLUE)), 0);
		// (A jersey in the trim's color keeps what it has.)
		assert.isAbove(golds(withNeck(GOLD)), 1000);
	});

	test("pinstripes run straight down him, not bent with his armholes", () => {
		const GRAY = [200, 200, 200];
		const stripes: [number, number, number, number, number[]][] = [];
		for (let x = 36; x < 128; x += 8) {
			stripes.push([x, ART_JERSEY.y, x + 1, ART_JERSEY.y + ART_JERSEY.h, GRAY]);
		}
		const { data, width, height } = portraitOf(picture(stripes), {
			jersey: "#888888",
			trim: "#123456",
		}).pixels;
		const centers = (j: number) => {
			const out: number[] = [];
			let start = -1;
			for (let i = 0; i <= width; i++) {
				const o = (j * width + i) * 4;
				const gray = i < width && data[o]! > 120 && data[o + 1]! > 120;
				if (gray && start < 0) {
					start = i;
				} else if (!gray && start >= 0) {
					out.push((start + i - 1) / 2);
					start = -1;
				}
			}
			return out;
		};
		const low = centers(height - 6);
		const high = centers(Math.round(height * 0.5));
		assert.isAtLeast(low.length, 6);
		assert.isAtLeast(high.length, low.length - 1);
		for (const x of high) {
			assert.isTrue(
				low.some((l) => Math.abs(l - x) <= 1.5),
				`a stripe at ${x} up his chest is at ${low.join(", ")} lower down`,
			);
		}
	});

	test("thin trim stripes are drawn so they can be told apart when small", () => {
		const widths = (bands: { color: string; depth: number }[]) =>
			bands.map((b, i) => [
				b.color,
				Math.round((b.depth - (bands[i - 1]?.depth ?? 0)) * 10) / 10,
			]);
		// White, black, red, black, white on a red jersey: the red stripe is
		// the black's, the whites made wider, the trim as deep as it was.
		const bulls = legibleBands(
			["#ffffff", "#000000", "#ba0b2f", "#000000", "#ffffff"].map(
				(color, i) => ({ color, depth: (i + 1) * 2 }),
			),
			"#ba0b2f",
		);
		assert.deepEqual(widths(bulls), [
			["#ffffff", 3],
			["#000000", 4],
			["#ffffff", 3],
		]);
		// Two whites are one, as are a stripe and a thin shade of it; the
		// jersey's own color past the trim is the jersey.
		assert.deepEqual(
			widths(
				legibleBands(
					[
						{ color: "#fdfefe", depth: 2 },
						{ color: "#ffffff", depth: 4 },
						{ color: "#123456", depth: 9 },
						{ color: "#183a5c", depth: 10 },
						{ color: "#1b449b", depth: 12 },
					],
					"#1b449b",
				),
			),
			[
				["#fdfefe", 4],
				["#123456", 6],
			],
		);
		// A thin piping of a color of its own stays, made wide enough to see.
		assert.deepEqual(
			widths(
				legibleBands(
					[
						{ color: "#ffffff", depth: 1.5 },
						{ color: "#ffc72c", depth: 12 },
					],
					"#1b449b",
				),
			),
			[
				["#ffffff", 3],
				["#ffc72c", 9],
			],
		);
	});

	test("the jersey's SVG has only colors it made", () => {
		const made = portraitOf(picture(), { jersey: "#888888", trim: "#123456" });
		const svg = portraitJerseySvg({
			href: "data:image/png;base64,AAAA",
			madeIn: made.madeIn,
			trim: made.trim,
			idBase: "t1",
		});
		for (const [, c] of svg.matchAll(/(?:fill|stroke)="([^"]*)"/g)) {
			assert.match(c!, /^(#[\da-f]{3,6}|none|url\(#t1[cp]\))$/);
		}
	});

	test("a look is told by its colors and jersey style, the default none", () => {
		assert.strictEqual(
			portraitJerseyKey(["#007A33", "#FFFFFF", "#ffffff"], "jersey3"),
			"#007a33,#ffffff,#ffffff|jersey3",
		);
		assert.isUndefined(portraitJerseyKey(DEFAULT_TEAM_COLORS, DEFAULT_JERSEY));
		assert.isUndefined(portraitJerseyKey(undefined, undefined));
	});
});

describe("portraitCutOf", () => {
	const plainBottom = portraitCutOf(undefined).neckPts.at(-1)![1];
	const neck = (width: number, depth: number, round: number) => ({
		width,
		depth,
		round,
		point: depth,
		pointIn: 0.04,
		back: 0.036,
		trim: 1,
	});
	test("a real neck is cut to its own shape, as deep as faces.js's", () => {
		const shallow = portraitCutOf(neck(0.44, 0.045, 1.3)).neckPts;
		const deep = portraitCutOf(neck(0.376, 0.0895, 1.07)).neckPts;
		for (const pts of [shallow, deep]) {
			assert.closeTo(pts.at(-1)![1], plainBottom, 0.01);
			assert.isTrue(pts.every(([, y]) => y <= plainBottom + 0.01));
		}
		// (The deep V narrower than the wide shallow one.)
		assert.isAbove(deep[0]![0], shallow[0]![0]);
		// (A V straighter than a squarer cut halfway out.)
		const square = portraitCutOf(neck(0.376, 0.0895, 3)).neckPts;
		const at = (pts: readonly (readonly [number, number])[]) =>
			pts.reduce((best, p) =>
				Math.abs(p[0] - (pts[0]![0] + 200) / 2) <
				Math.abs(best[0] - (pts[0]![0] + 200) / 2)
					? p
					: best,
			)[1];
		assert.isAbove(at(square), at(deep));
	});
});
