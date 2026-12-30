import { expect, test } from "vitest";
import { barnCourt, barnMark } from "./barnCourt.ts";

test("Minnesota floor art requires the school and the documented season", () => {
	const home = { abbrev: "MIN", region: "Minnesota" };
	expect(barnCourt(home, 0, 2027)).toBe(true);
	expect(barnCourt(home, undefined, 2027)).toBe(false);
	expect(barnCourt(home, 3, 2026)).toBe(false);
	expect(barnCourt({ ...home, region: "Other" }, 3, 2027)).toBe(false);
	expect(barnCourt({ ...home, abbrev: "OTHER" }, 3, 2027)).toBe(false);
	expect(barnCourt(undefined, 3, 2027)).toBe(false);
});

test("Minnesota center art is a self-contained image for the floor texture", async () => {
	const response = await fetch(barnMark);
	expect(response.headers.get("content-type")).toContain("image/svg+xml");
	const svg = await response.text();
	expect(svg).toContain("<path");
	expect(svg).not.toContain("href=");
});
