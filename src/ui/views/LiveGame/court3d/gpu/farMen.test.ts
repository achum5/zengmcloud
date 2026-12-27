import { describe, expect, test } from "vitest";
import { cameraAt } from "../camera.ts";
import type { PlayerState } from "../evaluate.ts";
import type { Look } from "../figure.ts";
import { bodyOf } from "../poses.ts";
import { type FarMan, FarMen, placeAt, sheetHere } from "./farMen.ts";

const body = bodyOf(76, 220);
const look = {} as Look;
const manAt = (pid: number, x: number, y: number, more = {}): FarMan => ({
	pid,
	x,
	y,
	z: 0,
	yaw: Math.PI / 2,
	tall: body.H,
	at: "stand",
	good: Infinity,
	like: "a",
	body,
	look,
	st: () =>
		({
			pid,
			team: 0,
			shown: true,
			x,
			y,
			z: 0,
			yaw: Math.PI / 2,
			anim: "easy",
			phase: 0,
			moving: false,
			holding: false,
		}) as PlayerState,
	...more,
});
// (A line of them across the far side of a field, seen from high over the near
// one.)
const LINE = Array.from({ length: 60 }, (_, i) => manAt(i, i * 2.4, -15));
const camOver = (width: number, x = 72) =>
	cameraAt({ x, y: 230, z: 70 }, { x, y: 40, width, z: 3 }, 1600, 900, false);
const ROOM = 40;

const settle = (far: FarMen, men: FarMan[], cam = camOver(150)) => {
	for (let i = 0; i < 40; i++) {
		if (far.next(men, cam, 0, 22, ROOM).takes.length === 0) {
			return i;
		}
	}
	return Infinity;
};

describe("men far off, each a picture of himself", () => {
	test("every one of them drawn once, so many a frame, and then left be", () => {
		const far = new FarMen(sheetHere());
		const first = far.next(LINE, camOver(150), 0, 22, ROOM);
		const { men, least } = far.sheet;
		expect(first.takes.length).toBeGreaterThanOrEqual(least);
		expect(first.takes.length + first.near.length).toBeLessThanOrEqual(
			men - 22,
		);
		expect(settle(far, LINE)).toBeLessThan(40);
		const { n, takes, near } = far.next(LINE, camOver(150), 0, 22, ROOM);
		expect(n).toBe(LINE.length);
		expect(takes.length + near.length).toBe(0);
	});

	test("nobody on another's place, nor over the edge of the sheet", () => {
		const { size } = sheetHere();
		const rects = Array.from({ length: 144 }, (_, i) =>
			placeAt(sheetHere(), i),
		);
		for (const [i, a] of rects.entries()) {
			expect(a.x + a.w).toBeLessThanOrEqual(size);
			expect(a.y + a.h).toBeLessThanOrEqual(size);
			for (const b of rects.slice(i + 1)) {
				expect(
					a.x + a.w <= b.x ||
						b.x + b.w <= a.x ||
						a.y + a.h <= b.y ||
						b.y + b.h <= a.y,
				).toBe(true);
			}
		}
	});

	test("drawn again once he has turned, is at something else, or looks another way", () => {
		for (const more of [
			{ yaw: Math.PI / 2 + 0.3 },
			{ at: "clap" },
			{ look: {} as Look },
		]) {
			const far = new FarMen(sheetHere());
			settle(far, LINE);
			const men = LINE.map((m) => (m.pid === 30 ? { ...m, ...more } : m));
			const { takes } = far.next(men, camOver(150), 0, 22, ROOM);
			expect(takes.map((t) => t.kept.pid)).toEqual([30]);
		}
	});

	test("one who moves, drawn again as often as his picture is good for", () => {
		const far = new FarMen(sheetHere());
		const men = LINE.map((m) => (m.pid === 30 ? { ...m, good: 80 } : m));
		settle(far, men);
		expect(far.next(men, camOver(150), 40, 22, ROOM).takes.length).toBe(0);
		expect(far.next(men, camOver(150), 90, 22, ROOM).takes.length).toBe(1);
	});

	test("near, he is himself - the biggest first, so many at most", () => {
		const far = new FarMen(sheetHere());
		const cam = cameraAt(
			{ x: 72, y: 40, z: 6 },
			{ x: 72, y: -15, width: 30, z: 3 },
			1600,
			900,
			false,
		);
		const { near } = far.next(LINE, cam, 0, 0, ROOM);
		expect(near.length).toBeGreaterThan(5);
		expect(near.length).toBeLessThanOrEqual(far.sheet.men);
		expect(far.next(LINE, cam, 0, 60, ROOM).near.length).toBe(0);
	});

	test("where he stands in his picture is where he stands", () => {
		const far = new FarMen(sheetHere());
		const cam = camOver(150);
		const { takes } = far.next(LINE, cam, 0, 0, ROOM);
		for (const { cam: his, kept, st } of takes) {
			const at = (c: typeof cam) => {
				const d = { x: st.x - c.pos.x, y: st.y - c.pos.y, z: -c.pos.z };
				const depth = d.x * c.fwd.x + d.y * c.fwd.y + d.z * c.fwd.z;
				return {
					x: c.cx + (c.f * (d.x * c.right.x + d.y * c.right.y)) / depth,
					y:
						c.cy - (c.f * (d.x * c.up.x + d.y * c.up.y + d.z * c.up.z)) / depth,
				};
			};
			// (His feet as the picture has them, as its card has them.)
			const p = at(his);
			const [mx, my, hw, hh] = kept.box;
			const u = (p.x / his.viewW) * 2 - 1;
			const v = 1 - (p.y / his.viewH) * 2;
			expect(mx + hw * u).toBeCloseTo(0, 1);
			expect(my + hh * v).toBeCloseTo(0, 1);
			expect(kept.front).toBeGreaterThan(0.3);
			expect(kept.front).toBeLessThan(3);
		}
	});

	test("one there was no picture of yet stood in for by another like him", () => {
		const far = new FarMen(sheetHere());
		settle(far, LINE);
		const more = [
			...LINE,
			...Array.from({ length: 30 }, (_, i) =>
				manAt(100 + i, i * 4.8, -20, i === 0 ? { like: "b" } : {}),
			),
		];
		const { n, takes } = far.next(more, camOver(150), 0, 26, ROOM);
		const drawn = takes.some((t) => t.kept.pid === 100) ? 0 : 1;
		expect(n).toBe(more.length - drawn);
	});
});
