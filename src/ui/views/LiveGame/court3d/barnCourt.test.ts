import { expect, test } from "vitest";
import { barnCourt, barnMark } from "./barnCourt.ts";

test("Minnesota floor art requires the school and the documented seasons", () => {
	const home = { abbrev: "MIN", region: "Minnesota" };
	expect(barnCourt(home, 0, 2027)).toBe(true);
	expect(barnCourt(home, undefined, 2027)).toBe(false);
	expect(barnCourt(home, 3, 2026)).toBe(true);
	expect(barnCourt(home, 3, 2025)).toBe(false);
	expect(barnCourt(home, 3, 2028)).toBe(false);
	expect(barnCourt({ ...home, region: "Minneapolis" }, 24, 2026)).toBe(false);
	expect(barnCourt({ ...home, region: "Other" }, 3, 2027)).toBe(false);
	expect(barnCourt({ ...home, abbrev: "OTHER" }, 3, 2027)).toBe(false);
	expect(barnCourt(undefined, 3, 2027)).toBe(false);
});

test("Minnesota center art is a self-contained image for the floor texture", () => {
	const url = new URL(barnMark);
	expect(url.protocol).toBe("data:");
	const comma = url.pathname.indexOf(",");
	expect(url.pathname.slice(0, comma)).toBe("image/svg+xml");
	const svg = decodeURIComponent(url.pathname.slice(comma + 1));
	expect(svg).toContain("<path");
	expect(svg).not.toContain("href=");
});
