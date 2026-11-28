import { describe, expect, test } from "vitest";
import { MESH_PAINT } from "../meshGl.ts";
import { PAINT_COMMON, PAINT_HEAD, SCULPT_AT } from "../sculptGl.ts";
import { owned, rowed } from "./men.ts";

const count = (s: string, of: string) => s.split(of).length - 1;

describe("the men's shaders, made to read all the men's numbers at once", () => {
	test("each read of the masses' table is read from his own layer", () => {
		const src = `${PAINT_COMMON}${SCULPT_AT}`;
		const reads = [...src.matchAll(/texelFetch\(\s*uM\s*,/g)].length;
		const out = rowed(src);
		expect(reads).toBeGreaterThan(0);
		expect(out).not.toMatch(/texelFetch\(\s*uM\s*,/);
		expect(count(out, "texelFetch(uMA, ivec3(")).toBe(reads);
		expect(count(out, "texelFetch(")).toBe(count(src, "texelFetch("));
		expect(rowed("float a = texelFetch(uM, ivec2(c, f(i)), 0)[j & 3];")).toBe(
			"float a = texelFetch(uMA, ivec3(ivec2(c, f(i)), uMRow), 0)[j & 3];",
		);
		expect(rowed("vec4 b = texelFetch(uBones, ivec2(1, 2), 0);")).toBe(
			"vec4 b = texelFetch(uBones, ivec2(1, 2), 0);",
		);
	});

	test("what is his alone is told once, in one block, the same each time", () => {
		const a = owned(`${PAINT_HEAD}${PAINT_COMMON}${MESH_PAINT}`);
		const b = owned(`${PAINT_HEAD}${PAINT_COMMON}${SCULPT_AT}`);
		expect(count(a, "uniform Own {")).toBe(1);
		expect(a).not.toMatch(/^uniform\s+vec4\s+uP\[/m);
		expect(a).not.toMatch(/^uniform\s+vec4\s+uMK\[/m);
		expect(a).not.toMatch(/^uniform\s+int\s+uN;/m);
		const block = (s: string) =>
			s.slice(
				s.indexOf("layout(std140)"),
				s.indexOf("};", s.indexOf("layout(std140)")),
			);
		expect(block(a)).toBe(block(b));
		for (const name of [
			"uP[",
			"uT[",
			"uN;",
			"uMK[",
			"uFoot[",
			"uTex0;",
			"uSee;",
		]) {
			expect(block(a)).toContain(` ${name}`);
		}
	});
});
