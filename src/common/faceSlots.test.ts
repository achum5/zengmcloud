import { generate } from "facesjs";
import { assert, test } from "vitest";
import { completeFace, FACE_SLOTS } from "./faceSlots.ts";

test("a whole face is handed back as it is", () => {
	const face = generate();
	assert.strictEqual(completeFace(face), face);
});

test("a face with no jersey slot gets one, so the team's jersey can go on it", () => {
	const face: Record<string, any> = structuredClone(generate());
	delete face.jersey;
	const done = completeFace(face);
	assert.notStrictEqual(done, face);
	assert.deepStrictEqual(done.jersey, { id: "jersey" });
	// (What it had, kept.)
	assert.deepStrictEqual(done.hair, face.hair);
	assert.isUndefined(face.jersey);
});

test("every slot, fatness and colors filled; a slot that isn't an object counts as missing", () => {
	const done: Record<string, any> = completeFace({
		jersey: "jersey2",
		head: null,
	});
	for (const slot of FACE_SLOTS) {
		assert.isObject(done[slot], slot);
		assert.isString(done[slot].id, slot);
	}
	assert.isNumber(done.fatness);
	assert.lengthOf(done.teamColors, 3);
});

test("hair faces.js no longer has is filled in as the one that took its place", () => {
	const face = generate();
	face.hair.id = "locs-long";
	face.hairBg.id = "locs-long";
	const done = completeFace(face);
	assert.strictEqual(done.hair.id, "cornrows");
	assert.strictEqual(done.hairBg.id, "none");
	assert.strictEqual(done.hair.color, face.hair.color);
});
