import { describe, expect, test } from "vitest";
import {
	backdropColor,
	backdropOfPiece,
	gradientAt,
	keylineColor,
	lookAt,
	needsKeyline,
	over,
	splitTop,
} from "./logoOnColor.ts";

// A w x h logo: a solid square of `ink` with `rim` round its outside.
const square = (
	w: number,
	ink: [number, number, number],
	rim?: [number, number, number],
) => {
	const data = new Uint8ClampedArray(w * w * 4);
	for (let y = 0; y < w; y++) {
		for (let x = 0; x < w; x++) {
			const i = (y * w + x) * 4;
			const inside = x >= 4 && y >= 4 && x < w - 4 && y < w - 4;
			if (!inside) {
				continue;
			}
			const onRim = x < 6 || y < 6 || x >= w - 6 || y >= w - 6;
			const c = onRim && rim ? rim : ink;
			data[i] = c[0];
			data[i + 1] = c[1];
			data[i + 2] = c[2];
			data[i + 3] = 255;
		}
	}
	return lookAt(data, w, w);
};

describe("needsKeyline", () => {
	const crimson = [153, 0, 0];
	test("a logo in the team's own color on it", () => {
		expect(needsKeyline(square(40, [150, 0, 0]), crimson)).toBe(true);
	});
	test("a logo with its own white rim", () => {
		expect(
			needsKeyline(square(40, [150, 0, 0], [255, 255, 255]), crimson),
		).toBe(false);
	});
	test("a bright logo whose dark rim is lost (Michigan's maize M)", () => {
		expect(
			needsKeyline(square(40, [255, 203, 5], [0, 39, 76]), [0, 39, 76]),
		).toBe(false);
	});
	test("a white logo on a dark color", () => {
		expect(needsKeyline(square(40, [255, 255, 255]), crimson)).toBe(false);
	});
});

test("keyline color: white on dark or bright, near-black on light", () => {
	expect(keylineColor([153, 0, 0])).toBe("#ffffff");
	expect(keylineColor([255, 130, 0])).toBe("#ffffff");
	expect(keylineColor([255, 199, 44])).toBe("#111111");
	expect(keylineColor([255, 255, 255])).toBe("#111111");
});

test("splitTop keeps commas inside brackets", () => {
	expect(
		splitTop("linear-gradient(90deg, rgb(1, 2, 3) 80%, transparent), #fff"),
	).toEqual(["linear-gradient(90deg, rgb(1, 2, 3) 80%, transparent)", "#fff"]);
});

describe("gradientAt", () => {
	const hex = (c: string) =>
		c === "transparent"
			? ([0, 0, 0, 0] as [number, number, number, number])
			: ([
					Number.parseInt(c.slice(1, 3), 16),
					Number.parseInt(c.slice(3, 5), 16),
					Number.parseInt(c.slice(5, 7), 16),
					1,
				] as [number, number, number, number]);
	test("solid before its first stop's place", () => {
		const c = gradientAt(
			"linear-gradient(90deg, #990000 80%, transparent 97%)",
			0.1,
			0.5,
			1048,
			280,
			hex,
		)!;
		expect(c.map(Math.round)).toEqual([153, 0, 0, 1]);
	});
	test("halfway along a top to bottom gradient", () => {
		const c = gradientAt(
			"linear-gradient(180deg, #000000, #ffffff)",
			0.2,
			0.5,
			100,
			50,
			hex,
		)!;
		expect(c[0]).toBeCloseTo(127.5, 0);
	});
	test("seen from the other end (270deg)", () => {
		const c = gradientAt(
			"linear-gradient(270deg, #ff0000 50%, #0000ff 50%)",
			0.9,
			0.5,
			100,
			50,
			hex,
		)!;
		expect(c.map(Math.round)).toEqual([255, 0, 0, 1]);
	});
});

test("over: a see-through black darkens", () => {
	const c = over([200, 100, 50, 1], [0, 0, 0, 0.5]);
	expect(c.map(Math.round)).toEqual([100, 50, 25, 1]);
});

test("a bug's logo piece sits on the last box under its middle", async () => {
	const color = (c: string | undefined) =>
		c === "away0" ? "#990000" : c === "home0" ? "#2d68c4" : c;
	const b = backdropOfPiece(
		{ width: 200, height: 50, background: "#101010" },
		[
			{ show: "box", x: 0, y: 0, w: 100, h: 50, background: "away0" },
			{ show: "box", x: 100, y: 0, w: 100, h: 50, background: "home0" },
			{
				show: "box",
				x: 0,
				y: 0,
				w: 200,
				h: 50,
				background: "#fff",
				opacity: 0,
			},
			{ show: "awayLogo", x: 10, y: 5, w: 40, h: 40 },
		],
		3,
		color,
	);
	const c = await backdropColor(b, (css) =>
		css.startsWith("#")
			? [
					Number.parseInt(css.slice(1, 3), 16),
					Number.parseInt(css.slice(3, 5), 16),
					Number.parseInt(css.slice(5, 7), 16),
					1,
				]
			: undefined,
	);
	expect(c?.map(Math.round)).toEqual([153, 0, 0, 1]);
});
