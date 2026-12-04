import { describe, expect, test } from "vitest";
import { splitParts } from "./runLog.ts";

describe("the 3D log in parts", () => {
	const head = ["3D log", "build 1"];
	const run = (k: number, n: number) => [
		`== run ${k}`,
		...Array.from({ length: n }, (_, i) => `+${i}s ${"x".repeat(60)}`),
	];

	test("short: one part, no part line", () => {
		const parts = splitParts(head, [run(1, 3)], 24_000);
		expect(parts).toHaveLength(1);
		expect(parts[0]).not.toMatch(/part 1 of/);
		expect(parts[0]!.startsWith("3D log\nbuild 1\n\n== run 1")).toBe(true);
	});

	test("long: each part under the limit, the head atop each, every line once, in order", () => {
		const blocks = [run(1, 300), run(2, 300), run(3, 50), run(4, 300)];
		const parts = splitParts(head, blocks, 24_000);
		expect(parts.length).toBeGreaterThan(1);
		for (const [i, p] of parts.entries()) {
			expect(p.length).toBeLessThanOrEqual(24_000);
			expect(
				p.startsWith(`3D log\nbuild 1\npart ${i + 1} of ${parts.length}\n`),
			).toBe(true);
		}
		const body = parts
			.flatMap((p) => p.split("\n").slice(3))
			.filter((l) => l !== "");
		expect(body).toEqual(blocks.flat());
		// (A run that fits in a part is not cut.)
		expect(parts.filter((p) => p.includes("== run 3"))).toHaveLength(1);
		expect(parts.find((p) => p.includes("== run 3"))).toContain("+49s");
	});
});
