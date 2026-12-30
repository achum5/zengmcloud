import { afterEach, assert, test, vi } from "vitest";
import { type BoardGl, boardPaint } from "./scoreboard.ts";

afterEach(() => { vi.unstubAllGlobals(); });

test("The Barn primes blank panels within the frame budget before the first camera cut", () => {
	vi.stubGlobal("OffscreenCanvas", class {
		getContext() {
			return {
				clearRect() {}, fillRect() {}, save() {}, translate() {}, scale() {}, restore() {},
				getImageData: () => ({ data: new Uint8ClampedArray(4) }),
			};
		}
	});

	const gl = {
		bindTexture() {}, generateMipmap() {}, texSubImage2D() {},
	} as unknown as WebGL2RenderingContext;
	const names = ["barLong", "mainLong", "mainEnd", "name", "doorWide"];
	const screens = {
		fine: 1, scratch: new Map(),
		regions: names.map((name, x) => ({ name, x, y: 0, w: 1, h: 1, ft: [1] })),
	};
	const board = { screens: { get: () => screens } } as unknown as BoardGl;
	let clock = 0;
	const painted: string[] = [];
	const look = {
		owner: {},
		primeOnly: true,
		pic: (name: string) => ({
			key: name === "barLong" ? String(clock++) : name,
			paint: () => { painted.push(name); },
		}),
	};
	for (const count of [2, 2, 1, 0]) {
		assert.equal(boardPaint(gl, board, look), count);
	}
	assert.deepEqual(painted, names);
	assert.equal(clock, 1);
	assert.equal(boardPaint(gl, board, { ...look, primeOnly: false }), 1);
	assert.equal(painted.at(-1), "barLong");
	assert.equal(boardPaint(gl, board, { ...look, owner: {} }), 2);
});
