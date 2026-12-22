import { assert, describe, test } from "vitest";
import { makeCamera, project } from "./camera.ts";
import {
	BASKETS,
	between,
	filmed,
	held,
	lookFor,
	seenOf,
	settling,
	steady,
	type Seen,
	type Walls,
} from "./camerawork.ts";
import { shotOf, type Cam } from "./draftStage.ts";
import type { PlayerState } from "./evaluate.ts";
import type { Pt3 } from "./geometry.ts";
import { bodyOf } from "./poses.ts";

const SHAPES = [
	{ narrow: false, w: 640, h: 360 },
	{ narrow: true, w: 360, h: 270 },
] as const;
type Shape = (typeof SHAPES)[number];
// Where a point is in a picture, shares of it across and down.
const inPicture = (cam: Cam, { w, h }: Shape, at: Pt3) => {
	const { shot, rig } = shotOf(cam);
	const p = project(makeCamera(shot, w, h, rig), at);
	return { x: p.x / w, y: p.y / h };
};
const man = (
	pid: number,
	x: number,
	y: number,
	more: Partial<Seen> & { z?: number } = {},
): Seen => ({
	pid,
	head: { x, y, z: more.z ?? 6 },
	r: 0.62,
	fx: 0,
	fy: 1,
	worth: 1,
	...more,
});
// Along y at them, from so far off.
const at = (x: number, y: number, z: number, width: number) => (): Cam => ({
	at: { x, y: 24, z: 6 },
	look: { x, y, z },
	width,
});
const LOOP = 60_000;
const none = { unit: 1, pos: new Int16Array(), index: new Uint16Array() };

const shotOfAt = (cameraAt: ReturnType<typeof filmed>) => cameraAt(1000, false);

describe("the cameraman", () => {
	test("puts the eyes of whoever he is on a third of the way down, on a phone and a wide screen", () => {
		for (const s of SHAPES) {
			for (const width of [5, 9, 14]) {
				const cam: Cam = {
					at: { x: 0, y: 20, z: 6 },
					look: { x: 0, y: 0, z: lookFor(6.2, width, s.narrow) },
					width,
				};
				const p = inPicture(cam, s, { x: 0, y: 0, z: 6.2 });
				assert.closeTo(p.y, 0.37, 0.03, `${s.w}, ${width} wide`);
			}
		}
	});

	test("knows where his head is, and which way his face is turned", () => {
		const st = {
			pid: 7,
			x: 3,
			y: 4,
			z: 1,
			yaw: 0,
			look: 90,
			anim: "easy",
			phase: 0,
		};
		const seen = seenOf(st as unknown as PlayerState, bodyOf(78, 215));
		assert.closeTo(seen.head.x, 3, 0.6);
		assert.closeTo(seen.head.y, 4, 0.6);
		assert.isAbove(seen.head.z, 6.4);
		assert.closeTo(seen.fx, 0, 1e-9);
		assert.closeTo(seen.fy, 1, 1e-9);
	});

	test("cuts nobody's head with the side or the top of the picture", () => {
		// (One of the two right on its edge as it was asked for, a phone's
		// and a wide one's; and both too high in it.)
		const two = [man(1, 0, 0), man(2, 2.7, 0)];
		const film = filmed(
			[{ ms: 1, cam: at(0, 0, 4.4, 5.6), stay: true }],
			LOOP,
			() => two,
		);
		for (const s of SHAPES) {
			for (let t = 0; t < LOOP; t += 5000) {
				for (const m of two) {
					const side = (dx: number, dz: number) =>
						inPicture(film(t, s.narrow), s, {
							x: m.head.x + dx * m.r * 0.7,
							y: 0,
							z: m.head.z + dz * m.r,
						});
					const xs = [side(-1, 0).x, side(1, 0).x];
					const cut = Math.min(...xs) < 0 !== Math.max(...xs) < 0;
					const cut1 = Math.min(...xs) > 1 !== Math.max(...xs) > 1;
					assert.isFalse(cut || cut1, `${m.pid} at ${t}, ${s.w} wide: ${xs}`);
					if (xs[0]! > 0 && xs[1]! < 1) {
						assert.isAbove(side(0, 1).y, 0, `${m.pid}'s crown at ${t}`);
					}
				}
			}
		}
	});

	test("cuts a long shot in two: the second part close on one of them, his whole head in it", () => {
		const men = [man(1, -6, 0), man(2, 0, 1), man(3, 6, 0)];
		const takes = [
			{ ms: 1, cam: at(-4, 0, 5, 24) },
			{ ms: 1, cam: at(0, 0, 5, 24) },
			{ ms: 1, cam: at(4, 0, 5, 24) },
		];
		const film = filmed(takes, LOOP, () => men);
		for (const s of SHAPES) {
			const on: number[] = [];
			for (let i = 0; i < 3; i++) {
				const wide = film(i * 20_000 + 5000, s.narrow);
				const close = film(i * 20_000 + 16_000, s.narrow);
				assert.isAbove(wide.width, 14);
				assert.isBelow(close.width, 6.5);
				const his = men.filter((m) => {
					const p = inPicture(close, s, m.head);
					return p.x > 0.15 && p.x < 0.85 && p.y > 0.25 && p.y < 0.5;
				});
				assert.lengthOf(his, 1);
				on.push(his[0]!.pid);
			}
			// (Somebody else each time.)
			assert.lengthOf(new Set(on), 3, `${on}`);
		}
	});

	test("goes in close on nobody turned away, on his way, not worth it - nor through a wall", () => {
		const long = [{ ms: 1, cam: at(0, 0, 5, 24) }];
		const cutTo = (people: (t: number) => Seen[], walls?: Walls) =>
			filmed(long, LOOP, people, walls)(55_000, false).width < 7;
		assert.isTrue(cutTo(() => [man(1, 0, 0)]));
		assert.isFalse(cutTo(() => [man(1, 0, 0, { fy: -1 })]));
		assert.isFalse(cutTo(() => [man(1, 0, 0, { worth: 0 })]));
		assert.isFalse(cutTo((t) => [man(1, t / 2000 - 20, 0)]));
		assert.isFalse(
			cutTo(() => [man(1, 0, 0)], {
				...none,
				boxes: [
					[
						{ x: -3, y: 10, z: 0 },
						{ x: 3, y: 11, z: 9 },
					],
				],
			}),
		);
	});

	test("goes to the place their faces are seen from, not one with a man's head over another's", () => {
		// (One right in front of the other for the first camera.)
		const men = [man(1, 0, 0), man(2, 0, 3)];
		const from = (x: number) => (): Cam => ({
			at: { x, y: 20, z: 6 },
			look: { x: 0, y: 1.5, z: 5 },
			width: 9,
		});
		for (const narrow of [false, true]) {
			const both = filmed(
				[{ ms: LOOP, cam: [from(0), from(8)], stay: true }],
				LOOP,
				() => men,
				none,
			);
			assert.closeTo(both(1000, narrow).at.x, 8, 0.6);
		}
	});

	test("goes in close from about his own height, not down on him", () => {
		const men = [man(1, 0, 0, { z: 6 })];
		const cam = filmed(
			[
				{
					ms: LOOP,
					cam: () => ({
						at: { x: 0, y: 30, z: 13 },
						look: { x: 0, y: 0, z: 4 },
						width: 40,
					}),
				},
			],
			LOOP,
			() => men,
			none,
		)(LOOP * 0.9, false);
		assert.isBelow(cam.width, 9);
		assert.closeTo(cam.at.z, 7.5, 0.3);
	});

	test("of a few places it could be, one with him in the picture and his face not behind what stands between", () => {
		// Two of them; a post before the first's face from straight on.
		const men = [man(1, 0, 0), man(2, 7, 0)];
		const on = at(0, 0, 6, 8);
		const round = (): Cam => ({
			at: { x: 9, y: 22, z: 6 },
			look: { x: 0, y: 0, z: 6 },
			width: 8,
		});
		const post = [
			{ x: -0.5, y: 10, z: 0 },
			{ x: 0.5, y: 11, z: 9 },
		] as const;
		const seenFrom = (boxes: Walls["boxes"]) =>
			shotOfAt(
				filmed(
					[{ ms: LOOP, stay: true, on: 1, cam: [on, round] }],
					LOOP,
					() => men,
					{ ...none, boxes },
				),
			);
		assert.closeTo(seenFrom([]).at.x, 0, 1);
		assert.isAbove(seenFrom([post]).at.x, 6);
		// And its own man kept in it, not swung round to the other.
		const { look } = shotOfAt(
			filmed(
				[{ ms: LOOP, stay: true, on: 1, cam: at(3, 0, 6, 7) }],
				LOOP,
				() => men,
				none,
			),
		);
		assert.isBelow(look.x, 3.4);
	});

	test("makes no room for a man kept past the walls till he comes on", () => {
		// (A floor twenty feet each way.)
		const room: Walls = {
			unit: 1,
			pos: new Int16Array([
				-20, -20, 0, 0, 30, -20, 0, 0, 30, 30, 0, 0, -20, 30, 0, 0,
			]),
			index: new Uint16Array([0, 1, 2, 0, 2, 3]),
		};
		const take = [{ ms: 1, cam: at(0, 0, 5, 5.6), stay: true as const }];
		const here = man(1, 0, 0);
		const alone = filmed(take, LOOP, () => [here], room)(0, false);
		const away = filmed(
			take,
			LOOP,
			() => [here, man(2, 3.4, -40)],
			room,
		)(0, false);
		assert.deepStrictEqual(away, alone);
	});

	test("sees a wall, a board and a rim between two points, and not past the end of them", () => {
		const wall: Walls = {
			unit: 0.5,
			pos: new Int16Array([-20, 0, 0, 0, 20, 0, 0, 0, 0, 0, 40, 0]),
			index: new Uint16Array([0, 1, 2]),
			boxes: BASKETS,
		};
		const p = (x: number, y: number, z: number) => ({ x, y, z });
		assert.isTrue(between(wall, p(0, 5, 3), p(0, -5, 3)));
		assert.isFalse(between(wall, p(0, 5, 3), p(0, 1, 3)));
		assert.isFalse(between(wall, p(15, 5, 3), p(15, -5, 3)));
		for (const x of [3.9, 90.1]) {
			assert.isTrue(between(wall, p(x, 15, 11), p(x, 35, 11)), `${x}`);
			assert.isFalse(between(wall, p(x, 15, 6), p(x, 20, 6)), `${x}`);
		}
		// (The rim: 5.25 feet in from either baseline.)
		assert.isTrue(between(wall, p(5.25, 20, 10), p(5.25, 30, 10)));
		assert.isTrue(between(wall, p(88.75, 20, 10), p(88.75, 30, 10)));
		assert.isFalse(between(wall, p(7, 20, 10), p(7, 30, 10)));
	});

	test("finds the one thing in the way in a room of many", () => {
		// (Two hundred posts in a row, a foot apart, half a foot wide.)
		const n = 200;
		const pos = new Int16Array(n * 3 * 4);
		const index = new Uint16Array(n * 3);
		for (let i = 0; i < n; i++) {
			pos.set([i * 100, 0, 0, 0, i * 100 + 50, 0, 0, 0], i * 12);
			pos.set([i * 100 + 25, 0, 1000, 0], i * 12 + 8);
			index.set([i * 3, i * 3 + 1, i * 3 + 2], i * 3);
		}
		const walls: Walls = { pos, index, unit: 0.01 };
		for (let i = 0; i < n; i += 7) {
			for (const [x, hit] of [
				[i + 0.25, true],
				[i + 0.75, false],
			] as const) {
				assert.strictEqual(
					between(walls, { x, y: -5, z: 1 }, { x, y: 5, z: 1 }),
					hit,
					`${x}`,
				);
				assert.isFalse(between(walls, { x, y: -5, z: 1 }, { x, y: -1, z: 1 }));
			}
		}
	});

	test("moves as a man does: under way as it is cut to, settling, never quite still - and the same every time", () => {
		assert.strictEqual(settling(0), 0);
		assert.strictEqual(settling(1), 1);
		assert.isAbove(settling(0.1), 0.13);
		assert.isBelow(1 - settling(0.9), 0.04);
		const cam: Cam = {
			at: { x: 0, y: 20, z: 6 },
			look: { x: 0, y: 0, z: 5 },
			width: 8,
		};
		let most = 0;
		for (let t = 0; t < 20_000; t += 50) {
			const a = held(cam, t);
			assert.deepStrictEqual(held(cam, t), a);
			const b = held(cam, t + 16);
			most = Math.max(most, Math.abs(a.look.x));
			// (Not a jerk of it, frame to frame.)
			assert.isBelow(Math.abs(a.look.x - b.look.x), 0.005);
		}
		assert.isAbove(most, 0.01);
		assert.isBelow(most, 0.12);
		// (Up on a stand, it is still.)
		const high = { ...cam, at: { ...cam.at, z: 20 } };
		assert.deepStrictEqual(held(high, 1234), high);
		// (On a man bobbing as he walks: with him, and not up and down.)
		const walk = (t: number) => ({
			x: t / 200,
			y: 0,
			z: 6 + 0.1 * Math.sin((t / 350) * 2 * Math.PI),
		});
		for (let t = 1000; t < 3000; t += 40) {
			const p = steady(walk, t);
			assert.closeTo(p.x, t / 200, 1e-6);
			assert.isBelow(Math.abs(p.z - 6), 0.035);
		}
	});
});
