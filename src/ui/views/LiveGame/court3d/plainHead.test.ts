import { expect, test, vi } from "vitest";
import { CAST, CAST_POINTS } from "./castLook.ts";
import { loadPlain, plainHead } from "./plainHead.ts";

test("a head to stand in for his own: in his skin and his hair's color, one for all in the same", async () => {
	const fs = await import(/* @vite-ignore */ "node:fs" as string);
	expect(plainHead("#8d5524", "#272421")).toBeUndefined();
	vi.stubGlobal(
		"fetch",
		async (url: string) =>
			new Response(fs.readFileSync(`public${url.split("?")[0]}`)),
	);
	await loadPlain();
	vi.unstubAllGlobals();
	const { w, h } = CAST.pic;
	const at = (skin: string, hair: string | undefined, up: number) => {
		const { cast } = plainHead(skin, hair)!;
		expect(cast!.points.length).toBe(CAST_POINTS * 4);
		const o = (Math.round(h * up) * w + w / 2) * 4;
		return [...cast!.pic.subarray(o, o + 4)];
	};
	// (Mid cheek, and the top of him.)
	const near = (a: number[], b: number[], by: number) => {
		for (const k of [0, 1, 2]) {
			expect(Math.abs(a[k]! - b[k]!)).toBeLessThan(by);
		}
	};
	near(at("#8d5524", undefined, 0.1), [141, 85, 36], 30);
	near(at("rgb(240, 200, 170)", undefined, 0.1), [240, 200, 170], 30);
	expect(at("#8d5524", undefined, 0.1)[3]).toBe(255);
	const [r, g, b, skin] = at("#f0c8aa", "#cc2200", 0.1);
	expect(r).toBeGreaterThan(g! * 2);
	expect(g).toBeGreaterThan(b!);
	expect(skin).toBeLessThan(80);
	expect(plainHead("#8d5524", "#272421")).toBe(plainHead("#8d5524", "#272421"));
});
