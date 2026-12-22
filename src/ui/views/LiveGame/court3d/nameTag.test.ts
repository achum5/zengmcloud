import { afterEach, assert, beforeEach, test, vi } from "vitest";
import { nameTag } from "./nameTag.ts";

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
	const tag = nameTag(look("Eric Nau", "4"), 26)!;
	assert.deepEqual(said, ["4", "ERIC NAU"]);
	assert.strictEqual(tag.pic.width, tag.w);
	assert.strictEqual(tag.pic.height, 26);
	assert.strictEqual(nameTag(look("Eric Nau", "4"), 26), tag);
	assert.lengthOf(said, 2);
	assert.isBelow(nameTag(look("Eric Nau"), 26)!.w, tag.w);
});

test("nobody without a name", () => {
	assert.isUndefined(nameTag(look("", "4"), 26));
});

test("only so many kept, the longest unused let go", () => {
	const first = nameTag(look("First Man", "1"), 26);
	for (let i = 0; i < 11; i++) {
		nameTag(look(`Man ${i}`, "2"), 26);
		assert.strictEqual(nameTag(look("First Man", "1"), 26), first);
	}
	for (let i = 11; i < 23; i++) {
		nameTag(look(`Man ${i}`, "2"), 26);
	}
	assert.notStrictEqual(nameTag(look("First Man", "1"), 26), first);
});
