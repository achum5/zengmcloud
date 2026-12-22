import { afterEach, assert, beforeEach, test, vi } from "vitest";
import { nameTag, tagScale } from "./nameTag.ts";

// (A canvas that only measures: each letter half as wide as it is tall.)
const said: string[] = [];
class Canvas {
	width: number;
	height: number;
	constructor(w: number, h: number) {
		this.width = w;
		this.height = h;
	}
	getContext() {
		return {
			font: "",
			fillRect() {},
			fillText: (t: string) => said.push(t),
			measureText(t: string) {
				const size = Number(/(\d+)px/.exec(this.font)![1]);
				return {
					width: (t.length * size) / 2,
					actualBoundingBoxAscent: size * 0.7,
				};
			},
		};
	}
}
beforeEach(() => {
	said.length = 0;
	vi.stubGlobal("OffscreenCanvas", Canvas);
});
afterEach(() => {
	vi.unstubAllGlobals();
});

const look = (name: string, jerseyNumber?: string) =>
	({
		name,
		jerseyNumber,
		kit: { jersey: "#123456", number: "#ffffff", trim: "#abcdef" },
	}) as any;

test("painted once, as wide as his name and number need", () => {
	const tag = nameTag(look("Eric Nau", "4"), 2)!;
	assert.deepEqual(said, ["4", "ERIC NAU"]);
	assert.strictEqual(tag.pic.width, tag.w);
	assert.strictEqual(tag.pic.height, 26);
	assert.strictEqual(nameTag(look("Eric Nau", "4"), 2), tag);
	assert.lengthOf(said, 2);
	assert.isBelow(nameTag(look("Eric Nau"), 2)!.w, tag.w);
});

test("nobody without a name", () => {
	assert.isUndefined(nameTag(look("", "4"), 2));
});

test("only so many kept, the longest unused let go", () => {
	const first = nameTag(look("First Man", "1"), 2);
	for (let i = 0; i < 11; i++) {
		nameTag(look(`Man ${i}`, "2"), 2);
		assert.strictEqual(nameTag(look("First Man", "1"), 2), first);
	}
	for (let i = 11; i < 23; i++) {
		nameTag(look(`Man ${i}`, "2"), 2);
	}
	assert.notStrictEqual(nameTag(look("First Man", "1"), 2), first);
});

test("painted again once its font is in, and never asked of it after", () => {
	let inNow = false;
	let asked = 0;
	const fonts = {
		check: () => {
			asked += 1;
			return inNow;
		},
		load: async () => [],
	};
	vi.stubGlobal("document", { fonts });
	const before = nameTag(look("Late Font", "8"), 2);
	assert.strictEqual(nameTag(look("Late Font", "8"), 2), before);
	inNow = true;
	const after = nameTag(look("Late Font", "8"), 2);
	assert.notStrictEqual(after, before);
	const n = asked;
	assert.strictEqual(nameTag(look("Late Font", "8"), 2), after);
	assert.strictEqual(asked, n);
});

test("read at every size of picture, and grows with it", () => {
	// (Its height, CSS pixels, on a picture so wide at so many pixels each.)
	const high = (w: number, cssPx: number) =>
		nameTag(look("Eric Nau", "4"), tagScale(w * cssPx, cssPx))!.h / cssPx;
	for (const cssPx of [1, 1.5, 2, 3]) {
		assert.approximately(high(390, cssPx), 16, 0.6);
		assert.approximately(high(1000, cssPx), 22, 0.6);
		assert.approximately(high(1660, cssPx), 28.6, 0.6);
	}
});
