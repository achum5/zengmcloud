import { assert, test } from "vitest";
import { offPose } from "../court3d/gpu/heads3d.ts";
import { skeleton } from "../court3d/poses.ts";
import { gridironBody, gridironState } from "./gridiron.ts";
import type { Move } from "./poses.ts";
import type { FieldPlayerState } from "./sprite.ts";

const body = gridironBody(75, 230);
const man = (
	move: Move,
	more: Partial<FieldPlayerState> = {},
): FieldPlayerState => ({
	id: 5,
	team: 0,
	x: 100,
	y: 80,
	z: 0,
	yaw: 0,
	move,
	phase: 0,
	bare: true,
	...more,
});
// (As it is on his head: its middle, and a unit of it so many feet.)
const S = 0.0019;
const onHead = (st: FieldPlayerState) => {
	const { head } = skeleton(body, gridironState(st, body).posed!);
	return new Float32Array([head.f, head.s, head.u, 0, S, 0, 0, 0, -S, S, 0, 0]);
};
const poseOf = (st: FieldPlayerState) =>
	offPose(gridironState(st, body).offHead!, onHead(st));
// (A point of it, in his frame.)
const at = (p: Float32Array, [x, y, z]: readonly number[]) =>
	[0, 1, 2].map(
		(i) => p[i]! + p[3 + i]! * x! + p[6 + i]! * y! + p[9 + i]! * z!,
	);
const CROWN = [0, -250, -10];

test("on his head, nothing of it is anywhere else", () => {
	assert.isUndefined(
		gridironState(man("stand", { bare: undefined }), body).offHead,
	);
});

test("stood: hung from his left hand by its bars, his fingers round them", () => {
	const st = man("stand");
	const { offHead, grips, posed } = gridironState(st, body);
	assert.equal(offHead!.hand, "L");
	assert.equal(grips![1], "hook");
	const { end, tip = end } = skeleton(body, posed!).armL;
	const { at: held } = offHead!;
	assert.isBelow(
		Math.hypot(held.f - tip.f, held.s - tip.s, held.u - tip.u),
		0.5,
	);
	// Under his hand, clear of the turf, its crown out from his leg.
	const [, side, up] = at(poseOf(st), CROWN);
	assert.isBelow(up!, held.u);
	assert.isAbove(up!, 0.5);
	assert.isAbove(side!, held.s);
});

test("sat: stood on the turf by his foot", () => {
	const { offHead } = gridironState(man("sit"), body);
	assert.isUndefined(offHead!.hand);
	const p = poseOf(man("sit"));
	assert.closeTo(at(p, [0, 157, 0])[2]!, 0, 0.01);
	assert.isAbove(at(p, CROWN)[2]!, 0.6);
});

test("held up high: over his hand, the right way up", () => {
	const st = man("leap", { phase: 0.5 });
	const { offHead, posed } = gridironState(st, body);
	const { end } = skeleton(body, posed!).armL;
	assert.isAbove(end.u, 5);
	assert.isAbove(at(poseOf(st), CROWN)[2]!, offHead!.at.u);
});

test("pulled off with both hands and down in his left, never a jump", () => {
	let was: number[] | undefined;
	let top = 0;
	for (let k = 0; k <= 66; k++) {
		const phase = k / 66;
		const st = man("helmetOff", {
			phase,
			...(phase < 0.5 && { bare: undefined }),
		});
		const { offHead } = gridironState(st, body);
		const p = offHead ? offPose(offHead, onHead(st)) : onHead(st);
		const now = at(p, [0, -34, -6]);
		if (was) {
			// (A frame of sixty a second: no faster than 24 feet a second.)
			assert.isBelow(
				Math.hypot(...now.map((v, i) => v - was![i]!)),
				24 / 60,
				String(phase),
			);
		}
		was = now;
		top = Math.max(top, now[2]!);
	}
	assert.isAbove(top, 6);
	assert.isBelow(was![2]!, 3);
});
