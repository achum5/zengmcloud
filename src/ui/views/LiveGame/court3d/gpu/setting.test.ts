import { expect, test } from "vitest";
import { HAIR3D } from "../hair3d.ts";
import { LOOK } from "./look.ts";
import { HEADS, setHeads } from "./setting.ts";

// Global Settings, "3D Heads": his head built round his drawing - with
// depth, its hair as drawn, not in 3D of its own - or the drawing of his
// face, as ever.
test("the heads' setting builds his head round his drawing, its hair as drawn", () => {
	const was = HEADS.on;
	setHeads(true);
	expect(LOOK.head3d).toBe(true);
	expect(HEADS.drawn).toBe(true);
	expect(HAIR3D.on).toBe(false);
	setHeads(false);
	expect(LOOK.head3d).toBe(false);
	expect(HEADS.drawn).toBe(false);
	setHeads(was);
});
