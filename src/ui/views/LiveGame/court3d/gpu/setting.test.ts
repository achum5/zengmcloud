import { expect, test } from "vitest";
import { HAIR3D } from "../hair3d.ts";
import { LOOK } from "./look.ts";
import { HEADS } from "./setting.ts";

// His head built round his drawing, on every device, whatever it kept from
// when "3D Heads" was a setting - its hair as drawn, not in 3D of its own.
test("every device builds his head round his drawing, its hair as drawn", () => {
	expect(HEADS.on).toBe(true);
	expect(LOOK.head3d).toBe(true);
	expect(HEADS.drawn).toBe(true);
	expect(HAIR3D.on).toBe(false);
});
