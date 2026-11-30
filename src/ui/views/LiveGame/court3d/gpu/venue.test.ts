import { describe, expect, test } from "vitest";
import { type Camera, makeCamera } from "../camera.ts";
import { draftVenue, type DraftVenuePaint } from "../draftVenue.ts";
import {
	boardCam,
	type Cam,
	type DraftRoom,
	OPENING,
	OPENING_LOOK,
	OPENING_WIDTH,
	podiumCam,
	shotOf,
} from "../draftStage.ts";
import { Pen } from "./pen.ts";

// DRAFT NIGHT'S ROOM, DRAWN BY THE CARD'S PEN (see gpu/scene.ts venueOn):
// all of it - the floor and all at the back of it, the tables and the people
// round them, the lights over it - something the pen can draw, from every
// kind of camera the night has. Nothing asked of the pen that it doesn't
// have: a property it doesn't know, set or read, is a mistake here (on the
// card it would be drawn wrong, or not at all, without a word).

// A picture of so many pixels (the pen only asks its size).
const pic = (width: number, height: number) =>
	({ width, height }) as unknown as HTMLCanvasElement;

const paint: DraftVenuePaint = {
	wall: pic(640, 160),
	podium: pic(64, 80),
	backdrop: pic(120, 160),
	dots: pic(32, 160),
	fascia: pic(1200, 40),
	board: pic(1184, 320),
	boardIn: pic(1184, 320),
	side: pic(160, 400),
	sideIn: pic(160, 400),
	lightBox: pic(64, 48),
	centerpiece: pic(20, 30),
	bottle: pic(8, 24),
	glows: [pic(64, 64), pic(64, 64)],
	bands: { wall: pic(960, 40), ribbon: pic(960, 30), end: pic(480, 40) },
	sat: pic(800, 400),
	clap: pic(800, 400),
	up: pic(800, 400),
	wave: pic(800, 400),
	guests: [
		{ at: { x: 30, y: 20 }, cell: 0, back: false, his: true, rise: 0.2 },
		{ at: { x: 52, y: 26 }, cell: 3, back: true, his: false, rise: 0.4 },
		{ at: { x: 70, y: 34 }, cell: 5, back: false, his: false, rise: 0.9 },
		{
			at: { x: 40, y: 30 },
			cell: 7,
			back: false,
			his: false,
			rise: 0.5,
			empty: true,
		},
	],
	main: "#c8102e",
	accent: "#1d428a",
};

const room: DraftRoom = {
	families: [
		{
			table: { x: 30, y: 20 },
			chairs: [{ x: 31, y: 22, yaw: -1.2 }],
		} as unknown as DraftRoom["families"][number],
	],
	upAt: (t) => t > 1000,
	clapAt: (t) => t > 1000,
	jetFrom: 500,
	calledAt: 800,
};

const camOf = (c: Cam, w: number, h: number): Camera => {
	const { shot, rig } = shotOf(c);
	return makeCamera(shot, w, h, rig);
};

// Strict: what is asked of it that it doesn't have, thrown.
const strict = (pen: Pen) =>
	new Proxy(pen, {
		get(target, prop, receiver) {
			if (typeof prop === "string" && !(prop in target)) {
				throw new Error(`the pen has no ${prop}`);
			}
			const v = Reflect.get(target, prop, receiver) as unknown;
			return typeof v === "function" ? v.bind(target) : v;
		},
		set(target, prop, value) {
			if (typeof prop === "string" && !(prop in target)) {
				throw new Error(`the pen has no ${prop} to set`);
			}
			return Reflect.set(target, prop, value);
		},
	}) as unknown as CanvasRenderingContext2D;

describe("draft night's room on the card", () => {
	const cams: [string, Cam][] = [
		[
			"the room, down the middle",
			{
				at: OPENING[0][0],
				look: OPENING_LOOK,
				width: OPENING_WIDTH,
			},
		],
		[
			"the room, a corner",
			{
				at: OPENING[-1][1],
				look: OPENING_LOOK,
				width: OPENING_WIDTH,
			},
		],
		["up at the board", boardCam(0, 0.5, 1)],
		["up at the board, from the side", boardCam(1, 0.2, 1)],
		["the podium", podiumCam(1, 0.5, 1)],
		[
			"in at a table",
			{
				at: { x: 34, y: 26, z: 5.8 },
				look: { x: 30, y: 20, z: 3.2 },
				width: 10,
			},
		],
	];
	for (const [name, c] of cams) {
		for (const [w, h] of [
			[1200, 675],
			[390, 520],
		] as const) {
			test(`${name}, ${w} wide: all of it on the pen`, () => {
				const cam = camOf(c, w, h);
				const venue = draftVenue(paint, room);
				for (const t of [0, 900, 2500]) {
					const pen = new Pen();
					const ctx = strict(pen);
					pen.begin(0.9, [0, 0, w, h]);
					venue.floor(ctx, cam, t);
					for (const it of venue.items(ctx, cam, t)) {
						pen.begin(0.5, [0, 0, w, h]);
						it.draw();
					}
					pen.begin(-1, [0, 0, w, h]);
					venue.over?.(ctx, cam, t);
					expect(pen.n).toBeGreaterThan(100);
					expect(pen.n % 3).toBe(0);
					for (let i = 0; i < pen.n * 8; i++) {
						expect(Number.isFinite(pen.data[i])).toBe(true);
					}
				}
			});
		}
	}

	test("the lights are added to what is under them", () => {
		const cam = camOf(boardCam(0, 0.5, 1), 1200, 675);
		const venue = draftVenue(paint, room);
		const pen = new Pen();
		pen.begin(-1, [0, 0, 1200, 675]);
		venue.over?.(strict(pen), cam, 600);
		const tris = pen.ops.filter((o) => o.kind === "tris");
		expect(tris.some((o) => o.add)).toBe(true);
	});
});
