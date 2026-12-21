import { describe, expect, test } from "vitest";
import { compileSoon, readFrom, stillMaking } from "./gl.ts";

// A card that makes programs while it goes on drawing (see compileSoon), or
// one that can't say (each made when it is first asked for): the programs
// asked of it, and those made.
const card = (parallel = true) => {
	const asked: object[] = [];
	const made = new Set<object>();
	const DONE = 0x91b1;
	const gl = {
		VERTEX_SHADER: 1,
		FRAGMENT_SHADER: 2,
		LINK_STATUS: 3,
		getExtension: (name: string) =>
			parallel && name === "KHR_parallel_shader_compile"
				? { COMPLETION_STATUS_KHR: DONE }
				: null,
		createProgram: () => {
			const p = {};
			asked.push(p);
			return p;
		},
		createShader: () => ({}),
		shaderSource: () => {},
		compileShader: () => {},
		attachShader: () => {},
		bindAttribLocation: () => {},
		linkProgram: () => {},
		getProgramParameter: (p: object, what: number) =>
			what === DONE ? made.has(p) : true,
		getUniformLocation: () => null,
	};
	return { gl: gl as unknown as WebGL2RenderingContext, asked, made };
};

describe("programs still being made", () => {
	test("told till the card has made each of them", () => {
		const { gl, asked, made } = card();
		expect(stillMaking(gl)).toBe(false);
		const a = compileSoon(gl, "", "");
		compileSoon(gl, "", "");
		expect(stillMaking(gl)).toBe(true);
		expect(a()).toBeUndefined();
		made.add(asked[0]!);
		expect(a()).toBeDefined();
		expect(stillMaking(gl)).toBe(true);
		made.add(asked[1]!);
		expect(stillMaking(gl)).toBe(false);
	});

	test("never, where the card can't say", () => {
		const { gl } = card(false);
		compileSoon(gl, "", "");
		expect(stillMaking(gl)).toBe(false);
	});

	test("each card its own", () => {
		const one = card();
		const two = card();
		compileSoon(one.gl, "", "");
		expect(stillMaking(one.gl)).toBe(true);
		expect(stillMaking(two.gl)).toBe(false);
	});
});

describe("something read out of a picture on the card", () => {
	test("bound for drawing too meanwhile, both as they were after", () => {
		const canvas = null;
		const soft = {};
		const at: Record<string, unknown> = { draw: soft, read: canvas };
		const gl = {
			FRAMEBUFFER: "both",
			DRAW_FRAMEBUFFER: "draw",
			READ_FRAMEBUFFER: "read",
			DRAW_FRAMEBUFFER_BINDING: "draw",
			READ_FRAMEBUFFER_BINDING: "read",
			getParameter: (what: string) => at[what],
			bindFramebuffer: (to: string, fb: unknown) => {
				for (const k of to === "both" ? ["draw", "read"] : [to]) {
					at[k] = fb;
				}
			},
		};
		const fb = {};
		let during = {};
		readFrom(gl as unknown as WebGL2RenderingContext, fb as never, () => {
			during = { ...at };
		});
		expect(during).toEqual({ draw: fb, read: fb });
		expect(at).toEqual({ draw: soft, read: canvas });
	});
});
