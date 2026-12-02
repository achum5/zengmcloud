import { expect, test } from "vitest";
import { HAIR3D } from "../hair3d.ts";
import { LOOK } from "./look.ts";
import { HEADS, setHeads } from "./setting.ts";

// Global Settings, "3D Heads": the sculpted heads and their hair in 3D on
// together, or both off - the drawing of his face, as ever.
test("the heads' setting turns the sculpted heads and their hair on and off together", () => {
	const was = HEADS.on;
	setHeads(true);
	expect(LOOK.head3d).toBe(true);
	expect(HAIR3D.on).toBe(true);
	setHeads(false);
	expect(LOOK.head3d).toBe(false);
	expect(HAIR3D.on).toBe(false);
	setHeads(was);
});
