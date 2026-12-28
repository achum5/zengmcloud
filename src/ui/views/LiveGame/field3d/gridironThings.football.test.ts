import { assert, beforeAll, test } from "vitest";
import { cameraAt } from "../court3d/camera.ts";
import { mouthOf, skeleton } from "../court3d/poses.ts";
import { compileField, type FieldTimeline } from "./director.ts";
import { momentAt } from "./evaluate.ts";
import { gridironBall, gridironBody, gridironState } from "./gridiron.ts";
import { pressMen } from "./gridironSideline.ts";
import { BALL, FLOATS } from "./gridironSolids.ts";
import {
	type Things,
	thingsKey,
	thingsMesh,
	thingsOf,
	thingsSeen,
} from "./gridironThings.ts";
import { photographersFor } from "./media.ts";
import type { Move } from "./poses.ts";
import type { FieldPlayerState } from "./sprite.ts";
import { simGames } from "./testGames.ts";

let tl: FieldTimeline;
beforeAll(async () => {
	const [game] = await simGames([23]);
	tl = compileField({
		events: game!.events,
		players: game!.roster,
		gid: 23,
		nfl: true,
	});
}, 60_000);
const body = gridironBody(74, 210);
const at = (t: number) => {
	const m = momentAt(tl, t);
	return thingsOf(m, m.players, () => body);
};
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
	...more,
});
const has = (st: FieldPlayerState) =>
	thingsOf(momentAt(tl, tl.plays[0]!.t0), [st], () => body).held[0];
const whole = (th: Things) => {
	const { v, solid, clear } = thingsMesh(th);
	assert.isTrue(v.every((x) => Number.isFinite(x)));
	const n = v.length / FLOATS;
	assert.isTrue([...solid, ...clear].every((i) => i < n));
	return { v, faces: solid.length / 3 };
};

test("the ball kicked off a tee, or a held one: stood on it, laces out ahead", () => {
	let tees = 0;
	let holds = 0;
	for (const p of tl.plays) {
		const k = p.ball.findIndex((b) => b.kind === "spot" && b.stood);
		const seg = p.ball[k];
		const kick = p.ball[k + 1];
		if (seg?.kind !== "spot" || !kick) {
			continue;
		}
		const m = momentAt(tl, kick.t0 - 20);
		const ball = gridironBall(m, new Map())!;
		assert.deepEqual(ball.axis, { x: 0, y: 0, z: 1 });
		assert.equal(ball.laces.x, p.dir);
		const { lying } = thingsOf(m, [], () => body);
		if (seg.stood === "tee") {
			tees += 1;
			assert.isAbove(ball.at.z, BALL.half + 0.1);
			assert.deepEqual(
				lying.map((q) => q.what),
				["tee"],
			);
			// (And lying there by its spot, the ball gone.)
			const after = at(kick.t0 + 1000).lying;
			assert.lengthOf(after, 1);
			assert.isBelow(Math.abs(after[0]!.at.x - seg.at.x), 3);
		} else {
			holds += 1;
			assert.closeTo(ball.at.z, BALL.half, 0.01);
			assert.lengthOf(lying, 0);
		}
	}
	assert.isAbove(tees, 3);
	assert.isAbove(holds, 1);
});

test("the ball never down in the turf", () => {
	for (const p of tl.plays.slice(0, 40)) {
		for (let t = p.t0; t < p.t1; t += 170) {
			const ball = gridironBall(momentAt(tl, t), new Map());
			if (ball) {
				const { x, y, z } = ball.axis;
				const flat = Math.hypot(x, y) / Math.hypot(x, y, z);
				assert.isAtLeast(ball.at.z + 1e-6, BALL.round * flat, `${p.i}`);
			}
		}
	}
});

test("a flag streams through the air and lies where it fell till the play is done", () => {
	let flags = 0;
	for (const p of tl.plays) {
		for (const f of p.flags) {
			flags += 1;
			const air = at((f.t0 + f.t1) / 2).lying.filter((q) => q.what === "flag");
			assert.isTrue(air.some((q) => q.up === 1 && q.at.z > 2));
			whole({ held: [], lying: air });
			const down = at(Math.min(f.t1 + 400, p.t1 - 1)).lying;
			const lies = down.find(
				(q) => Math.hypot(q.at.x - f.to.x, q.at.y - f.to.y) < 0.1,
			)!;
			assert.equal(lies.up, 0);
			const { v } = whole({ held: [], lying: [lies] });
			for (let i = 0; i < v.length; i += FLOATS) {
				assert.isAtLeast(v[i + 2]!, 0);
				assert.isBelow(v[i + 2]!, 0.4);
			}
		}
	}
	assert.isAbove(flags, 3);
});

test("a drink: the bottle in his hand all along, its spout to his mouth", () => {
	for (const phase of [0.1, 0.4, 0.7, 0.9]) {
		const st = man("drink", { phase });
		const b = has(st)!;
		assert.equal(b.piece, "bottle");
		const as = gridironState(st, body);
		const sk = skeleton(body, as.posed!);
		const gap = (v: { f: number; s: number; u: number }) =>
			Math.hypot(b.o.x - st.x - v.f, b.o.y - st.y + v.s, b.o.z - as.z - v.u);
		assert.isBelow(gap(sk.armR.end), 0.6);
		assert.equal(as.grips![0], "hook");
		if (phase === 0.4 || phase === 0.7) {
			const m = mouthOf(body, sk.head);
			const spout = {
				x: b.o.x + b.Z.x * 0.32,
				y: b.o.y + b.Z.y * 0.32,
				z: b.o.z + b.Z.z * 0.32,
			};
			assert.isBelow(
				Math.hypot(
					spout.x - st.x - m.f,
					spout.y - st.y + m.s,
					spout.z - as.z - m.u,
				),
				0.75,
			);
			// (Tipped down to it.)
			assert.isBelow(b.Z.z, -0.6);
		}
	}
	assert.isUndefined(has(man("stand")));
});

test("each man with the thing he is at", () => {
	const what = (st: FieldPlayerState) => has(st)?.piece;
	const arms = (move: Move) => man("stand", { arms: { move, phase: 0 } });
	assert.equal(what(arms("carryWater")), "carrier");
	assert.equal(what(arms("shoulderCam")), "tv");
	assert.equal(what(man("tablet")), "tablet");
	assert.equal(what(man("callIn")), "sheet");
	for (const st of [arms("carryWater"), arms("shoulderCam"), man("tablet")]) {
		whole({ held: [has(st)!], lying: [] });
	}
});

test("a photographer's camera up to his eye and down again, never in a jump", () => {
	const men = photographersFor(23);
	const p = tl.plays.find((q) => q.kind === "run" || q.kind === "pass")!;
	let raised = 0;
	let was: Things["held"] | undefined;
	for (let t = p.snap - 1200; t < p.whistle + 4000; t += 33) {
		const m = momentAt(tl, t);
		const { held } = thingsOf(m, pressMen(men, m), () => body);
		assert.lengthOf(held, men.length);
		for (const [k, { o }] of held.entries()) {
			const q = was?.[k]?.o;
			if (q && m.play?.i === p.i) {
				assert.isBelow(Math.hypot(o.x - q.x, o.y - q.y, o.z - q.z), 0.6);
				raised += Math.abs(o.z - q.z) > 0.05 ? 1 : 0;
			}
		}
		was = m.play?.i === p.i ? held : undefined;
	}
	assert.isAbove(raised, 10);
});

test("only what a camera sees, and plain from far off", () => {
	const th = {
		held: [has(man("stand", { arms: { move: "shoulderCam", phase: 0 } }))!],
		lying: [],
	};
	const from = (d: number, x = 100) =>
		thingsSeen(
			th,
			cameraAt(
				{ x: 100, y: 80 + d, z: 10 },
				{ x, y: 80, width: d, z: 4 },
				800,
				400,
				false,
				{ narrow: 0.5, wide: 0.5 },
			),
		);
	const near = from(20);
	const far = from(200);
	assert.isUndefined(near.held[0]!.plain);
	assert.isTrue(far.held[0]!.plain);
	assert.isBelow(whole(far).faces * 3, whole(near).faces);
	assert.notEqual(thingsKey(near), thingsKey(far));
	assert.lengthOf(from(200, 600).held, 0);
});
