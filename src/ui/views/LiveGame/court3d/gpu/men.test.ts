import { describe, expect, test } from "vitest";
import { MESH_PAINT } from "../meshGl.ts";
import { PAINT_COMMON, PAINT_HEAD, SCULPT_AT } from "../sculptGl.ts";
import { HANDS_FRAG, menPrograms, menVert, owned, rowed } from "./men.ts";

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
			"float a = texelFetch(uMA, ivec3(ivec2(c, f(i)), uMTable), 0)[j & 3];",
		);
		expect(rowed("vec4 b = texelFetch(uBones, ivec2(1, 2), 0);")).toBe(
			"vec4 b = texelFetch(uBones, ivec2(1, 2), 0);",
		);
	});

	test("his hands in the rest of him's shade: his rods read from his own row of the men's numbers", () => {
		const out = owned(rowed(HANDS_FRAG));
		// (Each end of each rod, and what is his alone on his row: none of
		// them made a read of the masses' table.)
		expect(count(out, "texelFetch(uBones, ivec2(")).toBe(2);
		expect(count(HANDS_FRAG, "texelFetch(uBones, ivec2(")).toBe(2);
		for (const read of out.matchAll(/texelFetch\(uBones, ivec2\(([^)]*)\)/g)) {
			expect(read[1]).toMatch(/, uMRow$/);
		}
		// (Worked out for his hands and his nails, and only lit as a render
		// has him.)
		expect(out).toMatch(/handShade\(\s*P,/);
		expect(out.indexOf("vec2 handShade(")).toBeLessThan(
			out.search(/handShade\(\s*P,/),
		);
		expect(out.indexOf("#ifdef REAL_HANDS")).toBeLessThan(
			out.search(/handShade\(\s*P,/),
		);
		expect(
			`${PAINT_COMMON}${SCULPT_AT}`.split("#ifdef REAL_HANDS")[0],
		).not.toContain("handShade(");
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
		for (const name of ["uP[", "uT[", "uN;", "uMK[", "uTex0;", "uSee;"]) {
			expect(block(a)).toContain(` ${name}`);
		}
	});

	test("each way he is drawn: what its program hands on is what is painted with it", () => {
		const decl = (src: string, kw: "in" | "out") =>
			new Set(
				[
					...src.matchAll(
						new RegExp(String.raw`^(?:flat )?${kw} \w+ (\w+);`, "gm"),
					),
				].map((m) => m[1]!),
			);
		for (const { vert, frag } of menPrograms()) {
			const outs = decl(vert, "out");
			expect(decl(frag, "in").size).toBeGreaterThan(0);
			for (const v of decl(frag, "in")) {
				expect(outs.has(v)).toBe(true);
			}
		}
	});

	test("each way he is drawn works out no more than it draws", () => {
		const body = menVert("body");
		const shine = menVert("shine");
		const plain = menVert("plain");
		const old = menVert("old");
		// (His own shade: on him alone.)
		expect(body).toMatch(/occluded\(\s*p \+ moved,/);
		expect(old).toMatch(/occluded\(\s*p \+ moved,/);
		expect(shine).not.toContain("occluded(");
		expect(plain).not.toContain("occluded(");
		// (What he is painted with: not his edge or shadows.)
		expect(plain).not.toMatch(/out vec3 vP;/);
		expect(plain).toMatch(/flat out vec3 vMan;/);
		// (Him and his reflection read what is his alone from his block, not
		// for each point from his row: only his pieces - and his cloth's, for
		// its own points: how much of each way, and the ways - are.)
		for (const src of [body, shine]) {
			expect(src).toContain("layout(std140) uniform Own {");
			expect(src).toContain("return uMe[j];");
			expect(src).toContain("return uCaps[k * 2 + e];");
			expect(src.match(/texelFetch\(/g)).toHaveLength(3);
		}
		// (The batched ways, and the old: from his row.)
		// (And drawn plainly, his reflection's one color there.)
		for (const [src, n] of [
			[plain, 6],
			[old, 5],
		] as const) {
			expect(src).not.toContain("uniform Own");
			expect(src.match(/texelFetch\(/g)).toHaveLength(n);
		}
	});

	test("him and his reflection: the same block of his own as what paints him", () => {
		const block = (src: string) =>
			src.slice(src.indexOf("layout(std140) uniform Own {")).split("};")[0];
		const [body, , shine] = menPrograms();
		for (const { vert, frag } of [body!, shine!]) {
			expect(block(vert)).toBe(block(frag));
			expect(block(vert)).toContain(" uMe[");
			expect(block(vert)).toContain(" uCaps[");
		}
	});
});
