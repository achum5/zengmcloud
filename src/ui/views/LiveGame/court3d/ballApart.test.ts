import { assert, test } from "vitest";
import { ballOffBodies } from "./ballApart.ts";
import { BALL_R, bodyPoint, type PlayerState } from "./evaluate.ts";
import type { Pt3 } from "./geometry.ts";
import { bodyOf, pose, skeleton } from "./poses.ts";

// THE BALL GOES ROUND A MAN, NOT THROUGH HIM (see ballApart.ts).
const body = bodyOf();
const sk = skeleton(body, pose({}));
const st = { pid: 1, x: 0, y: 0, z: 0, yaw: 0 } as PlayerState;
const still = () => ({ x: 0, y: 0 });
// The ball by him along a straight way, looked at 120 times a second.
const by = (from: Pt3, v: Pt3, s: number, free = Infinity) => {
	const out: { raw: Pt3; at: Pt3 }[] = [];
	for (let t = 0; t <= s; t += 1 / 120) {
		const raw = {
			x: from.x + v.x * t,
			y: from.y + v.y * t,
			z: from.z + v.z * t,
		};
		const ball = { ...raw };
		ballOffBodies(
			ball,
			v,
			free,
			[st],
			still,
			() => body,
			() => sk,
		);
		out.push({ raw, at: ball });
	}
	return out;
};
const off = (a: Pt3, b: Pt3) => Math.hypot(a.x - b.x, a.y - b.y, a.z - b.z);

test("down by his head it goes to the side of it, and is back on its way after", () => {
	const head = bodyPoint(st, sk.head);
	const way = by(
		{ x: head.x, y: head.y + 0.5, z: head.z + 3 },
		{ x: 0, y: 0, z: -15 },
		0.2,
	);
	const nearest = Math.min(...way.map(({ at }) => off(at, head)));
	const was = Math.min(...way.map(({ raw }) => off(raw, head)));
	assert.isBelow(was, 0.55);
	assert.isAtLeast(nearest, 0.92 * body.headR + BALL_R - 0.05);
	assert.isBelow(off(way[0]!.at, way[0]!.raw), 1e-3);
	// (Eased over: never far from one look to the next.)
	for (let i = 1; i < way.length; i++) {
		const a = way[i - 1]!;
		const b = way[i]!;
		const go = {
			x: b.at.x - b.raw.x - a.at.x + a.raw.x,
			y: b.at.y - b.raw.y - a.at.y + a.raw.y,
			z: b.at.z - b.raw.z - a.at.z + a.raw.z,
		};
		assert.isBelow(Math.hypot(go.x, go.y, go.z), 0.1);
	}
});

test("nowhere near him, or in a man's hands that moment, it is as it was", () => {
	for (const { raw, at } of by(
		{ x: -3, y: 2.5, z: 4 },
		{ x: 30, y: 0, z: 0 },
		0.2,
	)) {
		assert.deepEqual(at, raw);
	}
	for (const { raw, at } of by(
		{ x: -3, y: 0.3, z: 4 },
		{ x: 30, y: 0, z: 0 },
		0.2,
		0,
	)) {
		assert.deepEqual(at, raw);
	}
});

test("never into the floor", () => {
	for (const { at } of by(
		{ x: 0.2, y: -2, z: 0.6 },
		{ x: 0, y: 14, z: 0 },
		0.3,
	)) {
		assert.isAtLeast(at.z, BALL_R - 1e-9);
	}
});
