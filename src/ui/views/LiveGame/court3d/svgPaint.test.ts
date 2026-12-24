import { generate, svgs } from "facesjs";
import { describe, expect, test } from "vitest";
import { headPlan, SMALL_TILE } from "./faceLayers.ts";
import { svgPainter } from "./svgPaint.ts";

const svg = (inner: string) =>
	`<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 10 10" width="400" height="600">${inner}</svg>`;
const paint = svgPainter(10, 10);
const at = (px: Uint8ClampedArray, x: number, y: number) => [
	...px.subarray((y * 10 + x) * 4, (y * 10 + x) * 4 + 4),
];

describe("a drawing painted without the page", () => {
	test("a shape filled, half over a pixel half there, one over another", () => {
		const px = paint(
			svg(
				'<rect x="2" y="2" width="4.5" height="4" fill="#ff0000"/><rect x="3" y="3" width="2" height="2" fill="#0000ff" opacity="0.5"/>',
			),
		);
		expect(at(px, 2, 2)).toEqual([255, 0, 0, 255]);
		expect(at(px, 1, 2)).toEqual([0, 0, 0, 0]);
		const [r, g, b, a] = at(px, 6, 3);
		expect([r, g, b]).toEqual([255, 0, 0]);
		expect(Math.abs(a! - 128)).toBeLessThan(3);
		const [r2, , b2, a2] = at(px, 4, 4);
		expect(Math.abs(r2! - 128)).toBeLessThan(3);
		expect(Math.abs(b2! - 128)).toBeLessThan(3);
		expect(a2).toBe(255);
	});
	test("a line as wide as it is, moved and turned with what it is in", () => {
		const px = paint(
			svg(
				'<g transform="translate(5 0) rotate(90)"><path d="M1 0H9" stroke="rgb(0,128,0)" stroke-width="2" fill="none"/></g>',
			),
		);
		for (const x of [4, 5]) {
			expect(at(px, x, 5)).toEqual([0, 128, 0, 255]);
		}
		expect(at(px, 3, 5)[3]).toBe(0);
		expect(at(px, 4, 0)[3]).toBe(0);
	});
	test("something it can't paint said so, not left out", () => {
		expect(() => paint(svg('<text x="1">a</text>'))).toThrow();
	});
});

// (Every one there is, on his head as it is planned: nothing in any of them
// that it can't paint, and something of each painted.)
test("every part of every face faces.js draws", async () => {
	const tile = svgPainter(SMALL_TILE.w / 4, SMALL_TILE.h / 4);
	const parts = Object.entries(svgs).filter(
		([part]) => part !== "body" && part !== "jersey",
	);
	expect(parts.length).toBeGreaterThan(10);
	for (const [part, ids] of parts) {
		for (const id of Object.keys(ids)) {
			const face = generate({ [part]: { id } } as any);
			const { tiles } = await headPlan({
				face,
				colors: ["#ce1141", "#000000", "#ffffff"],
				capOn: false,
				bare: false,
				grow: false,
				beards: false,
				drawn: true,
				sculpt: false,
			});
			for (const one of tiles) {
				if (one) {
					expect(tile(one).length, `${part} ${id}`).toBeGreaterThan(0);
				}
			}
		}
	}
});
