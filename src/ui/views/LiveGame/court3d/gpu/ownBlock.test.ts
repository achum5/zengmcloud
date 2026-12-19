import { describe, expect, test } from "vitest";
import { ownBlock, ownOne, ownPut, ownRows } from "./ownBlock.ts";

const VERT = `#version 300 es
precision highp float;
uniform mat4 uView;
uniform vec4 uAt;
uniform mat3 uTurn;
uniform int uRow;
uniform vec4 uRig[17];
void main() {}
`;
const FRAG = `#version 300 es
precision mediump float;
uniform mat3 uTurn;
uniform vec3 uTint;
uniform float uIris[2];
uniform int uRow;
void main() {}
`;
const OWN = ["uAt", "uTurn", "uRow", "uRig", "uIris", "uNone"] as const;
const blockOf = (src: string) =>
	src.slice(src.indexOf("layout(std140)"), src.indexOf("};") + 2);

describe("what is each head's own, in a block", () => {
	test("each shader its block where its first own uniform was, the rest of them gone; the others as they were", () => {
		const { srcs } = ownBlock("Head", OWN, [VERT, FRAG]);
		for (const s of srcs) {
			expect(s.match(/layout\(std140\) uniform Head {/g)).toHaveLength(1);
			for (const name of ["uAt", "uTurn", "uRow", "uRig", "uIris"]) {
				expect(s).not.toMatch(
					new RegExp(String.raw`^uniform \w+ ${name}\b`, "m"),
				);
			}
		}
		expect(srcs[0]).toContain("uniform mat4 uView;");
		expect(srcs[1]).toContain("uniform vec3 uTint;");
		expect(srcs[0]!.indexOf("layout(std140)")).toBeLessThan(
			srcs[0]!.indexOf("void main"),
		);
	});
	test("the same block in each shader, every one of its own in it as declared, as precise in each", () => {
		const { srcs } = ownBlock("Head", OWN, [VERT, FRAG]);
		expect(blockOf(srcs[0]!)).toBe(blockOf(srcs[1]!));
		const lines = blockOf(srcs[0]!).split("\n").slice(1, -1);
		expect(lines).toEqual([
			"\thighp vec4 uAt;",
			"\thighp mat3 uTurn;",
			"\thighp int uRow;",
			"\thighp vec4 uRig[17];",
			"\thighp float uIris[2];",
		]);
	});
	test("knows which are whole numbers and which so many of them", () => {
		const { block } = ownBlock("Head", OWN, [VERT, FRAG]);
		expect(block.own).toEqual([
			{ name: "uAt", int: false, array: false },
			{ name: "uTurn", int: false, array: false },
			{ name: "uRow", int: true, array: false },
			{ name: "uRig", int: false, array: true },
			{ name: "uIris", int: false, array: true },
		]);
	});
});

// (The card as far as laying out a block goes: uSkin a vec3 at 0, uHeat a
// float packed in after it at 12, uGrown a vec4 at 16, uTurn a mat3 at 32
// (a column each 16), uIris two floats at 80 (each 16).)
const LAID = {
	uSkin: { at: 0, size: 1, type: "vec3", array: 0, matrix: 0 },
	uHeat: { at: 12, size: 1, type: "float", array: 0, matrix: 0 },
	uGrown: { at: 16, size: 1, type: "vec4", array: 0, matrix: 0 },
	uTurn: { at: 32, size: 1, type: "mat3", array: 0, matrix: 16 },
	uIris: { at: 80, size: 2, type: "float", array: 16, matrix: 0 },
} as const;
const fakeCard = () => {
	const names = Object.keys(LAID) as (keyof typeof LAID)[];
	const K = {
		INVALID_INDEX: 0xffffffff,
		UNIFORM_BLOCK_DATA_SIZE: 1,
		UNIFORM_OFFSET: 2,
		UNIFORM_ARRAY_STRIDE: 3,
		UNIFORM_MATRIX_STRIDE: 4,
		UNIFORM_SIZE: 5,
		UNIFORM_TYPE: 6,
		UNIFORM_BUFFER_OFFSET_ALIGNMENT: 7,
		FLOAT_MAT2: 10,
		FLOAT_MAT3: 11,
		FLOAT_MAT4: 12,
	};
	const of = (i: number) => LAID[names[i]!];
	return {
		...K,
		getUniformBlockIndex: () => 0,
		uniformBlockBinding: () => {},
		getActiveUniformBlockParameter: () => 112,
		getUniformIndices: (_p: unknown, ns: string[]) =>
			ns.map((n) => names.indexOf(n.replace("[0]", "") as keyof typeof LAID)),
		getActiveUniforms: (_p: unknown, list: number[], pname: number) =>
			list.map((i) => {
				const u = of(i);
				return pname === K.UNIFORM_OFFSET
					? u.at
					: pname === K.UNIFORM_ARRAY_STRIDE
						? u.array
						: pname === K.UNIFORM_MATRIX_STRIDE
							? u.matrix
							: pname === K.UNIFORM_SIZE
								? u.size
								: u.type === "mat3"
									? K.FLOAT_MAT3
									: 0;
			}),
		getParameter: () => 256,
		createBuffer: () => ({}),
	} as unknown as WebGL2RenderingContext;
};

describe("a head's own, put in his block", () => {
	test("each where the card lays it out, the next head's a whole step on", () => {
		const { block } = ownBlock(
			"Head",
			["uSkin", "uHeat", "uGrown", "uTurn", "uIris"],
			[
				"uniform vec3 uSkin;\nuniform float uHeat;\nuniform vec4 uGrown;\nuniform mat3 uTurn;\nuniform float uIris[2];\n",
			],
		);
		const rows = ownRows(fakeCard(), {} as WebGLProgram, block, 2)!;
		expect(rows.step).toBe(256);
		ownPut(rows, 1, "uTurn", [1, 2, 3, 4, 5, 6, 7, 8, 9], 3);
		ownPut(rows, 1, "uIris", [0.5, 0.25], 1);
		const f = rows.f.subarray(64);
		expect([...f.subarray(8, 20)]).toEqual([
			1, 2, 3, 0, 4, 5, 6, 0, 7, 8, 9, 0,
		]);
		expect(f[20]).toBe(0.5);
		expect(f[24]).toBe(0.25);
	});
	test("no more of it than it has: a color with its alpha leaves what is after it alone", () => {
		const { block } = ownBlock(
			"Head",
			["uSkin", "uHeat", "uGrown"],
			["uniform vec3 uSkin;\nuniform float uHeat;\nuniform vec4 uGrown;\n"],
		);
		const rows = ownRows(fakeCard(), {} as WebGLProgram, block, 2)!;
		ownPut(rows, 0, "uGrown", [0.1, 0.1, 0.1, 2]);
		ownOne(rows, 0, "uHeat", 0.3);
		ownPut(rows, 0, "uSkin", [0.8, 0.6, 0.5, 1], 3);
		expect([...rows.f.subarray(0, 8)].map((v) => +v.toFixed(3))).toEqual([
			0.8, 0.6, 0.5, 0.3, 0.1, 0.1, 0.1, 2,
		]);
	});
});
