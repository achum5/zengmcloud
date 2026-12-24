import { expect, test } from "vitest";
import { attribsIn, blocksIn, wordsIn } from "./shaderWords.ts";

test("its inputs, and where each says it goes", () => {
	const src = `#version 300 es
// in vec3 aNot;
layout(location = 2) in vec3 aAt;
in highp vec4 aTone;
in mat4 aTurn;
/* in float aGone; */
in float aEach[3];
out vec3 vIn;
void main() { float in_ = 0.; }`;
	expect(attribsIn(src)).toEqual([
		{ name: "aAt", at: 2, size: 1 },
		{ name: "aTone", at: undefined, size: 1 },
		{ name: "aTurn", at: undefined, size: 4 },
		{ name: "aEach", at: undefined, size: 3 },
	]);
	expect(wordsIn(src).has("aNot")).toBe(false);
	expect(wordsIn(src).has("vIn")).toBe(true);
});

// (Worked out by the rules in the OpenGL ES 3.0 spec, 7.6.2.2.)
test("a block's numbers where the card puts them", () => {
	const [b] = blocksIn([
		`layout(std140) uniform Of {
	vec3 a;
	float b; // (in the vec3's fourth place)
	vec2 c;
	vec3 d;
	float e[3];
	mat3 f;
	highp int g;
	vec4 h[2];
	mat4 i;
	float j;
};`,
	]);
	expect(b!.name).toBe("Of");
	expect(b!.has.map((x) => [x.name, x.at, x.step, x.n, x.column])).toEqual([
		["a", 0, 0, 1, 0],
		["b", 12, 0, 1, 0],
		["c", 16, 0, 1, 0],
		["d", 32, 0, 1, 0],
		["e", 48, 16, 3, 0],
		["f", 96, 0, 1, 16],
		["g", 144, 0, 1, 0],
		["h", 160, 16, 2, 0],
		["i", 192, 0, 1, 16],
		["j", 256, 0, 1, 0],
	]);
	expect(b!.size).toBe(272);
});
