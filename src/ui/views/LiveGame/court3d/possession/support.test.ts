import { assert, test } from "vitest";
import { supportLoad } from "./support.ts";

const ramp = (i: number) => ({ x: -3 * i, y: 2 * i });

test("braking and cutting share the exact contact interval", () => {
	const a = supportLoad(112, 284, 100, 400, 25, ramp);
	assert.closeTo(a.x, -11.76, 1e-10);
	assert.closeTo(a.y, 7.84, 1e-10);
});

test("crossing a grid boundary adds only the extra time under load", () => {
	const early = supportLoad(0, 199.99, 0, 500, 25, ramp);
	const late = supportLoad(0, 200.01, 0, 500, 25, ramp);
	assert.closeTo(early.x - late.x, 0.0012, 1e-10);
});

test("a final short cell reaches its endpoint and a set foot reads instantaneous load", () => {
	const a = supportLoad(50, 57, 0, 57, 25, ramp);
	assert.equal(a.x, -7.5);
	assert.equal(supportLoad(57, 57, 0, 57, 25, ramp).x, -9);
});

test("airborne time contributes no ground force", () => {
	const constant = () => ({ x: 12, y: -6 });
	assert.equal(supportLoad(-50, 50, 0, 100, 25, constant).x, 6);
	assert.equal(supportLoad(50, 150, 0, 100, 25, constant).y, -3);
	assert.equal(supportLoad(101, 120, 0, 100, 25, constant).x, 0);
	assert.equal(supportLoad(0, 0, 0, 0, 25, constant).x, 0);
});
