import { describe, expect, test } from "vitest";
import { type Camera, makeCamera } from "../camera.ts";
import { farGuests, hallItems, type HallDrawn } from "../draftHall.ts";
import {
	boardCam,
	type Cam,
	type DraftRoom,
	SEAT_R,
	seatAt,
	seatsOf,
	TABLES,
	OPENING,
	OPENING_LOOK,
	OPENING_WIDTH,
	podiumCam,
	shotOf,
} from "../draftStage.ts";
import { parseRoom } from "../teamDay/room.ts";
import { Pen } from "./pen.ts";

// DRAFT NIGHT'S ROOM, DRAWN BY THE CARD'S PEN (see gpu/scene.ts venueOn):
// all the pen draws in it - the people at the far tables, the lights over
// it, the smoke - something it can draw, from every kind of camera the night
// has. Nothing asked of the pen that it doesn't
// have: a property it doesn't know, set or read, is a mistake here (on the
// card it would be drawn wrong, or not at all, without a word).

// A picture of so many pixels (the pen only asks its size).
const pic = (width: number, height: number) =>
	({ width, height }) as unknown as HTMLCanvasElement;

const drawn: HallDrawn = {
	guests: pic(1520, 280),
	beams: [pic(64, 128), pic(64, 128)],
};

const room: DraftRoom = {
	families: [{ table: { x: 40, y: 20 }, guests: [] }],
	near: [{ x: 54, y: 20 }],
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
				const items = hallItems(drawn, room, "2026");
				for (const t of [0, 900, 2500]) {
					const pen = new Pen();
					const ctx = strict(pen);
					pen.begin(-1, [0, 0, w, h]);
					for (const it of items(ctx, cam, t)) {
						expect(it.depth).toBeGreaterThan(0);
						pen.begin(0.5, [0, 0, w, h]);
						it.draw();
					}
					if (name.startsWith("the room")) {
						expect(pen.n).toBeGreaterThan(500);
					}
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
		const pen = new Pen();
		pen.begin(-1, [0, 0, 1200, 675]);
		for (const it of hallItems(drawn, room, "2026")(strict(pen), cam, 600)) {
			it.draw();
		}
		const tris = pen.ops.filter((o) => o.kind === "tris");
		expect(tris.some((o) => o.add)).toBe(true);
	});

	test("pictures of people only at the tables nobody is at in the flesh, each in a chair the hall has", async () => {
		// (As the game fetches it: see tools/team-day/draft.py.)
		const importNode = (name: string) => import(/* @vite-ignore */ name);
		const fs = await importNode("node:fs");
		const zlib = await importNode("node:zlib");
		const raw: Uint8Array = zlib.gunzipSync(
			fs.readFileSync("public/img/team-day/draft.bin"),
		);
		const hall = parseRoom(
			raw.buffer.slice(
				raw.byteOffset,
				raw.byteOffset + raw.byteLength,
			) as ArrayBuffer,
		);
		const far = farGuests(room, "2026");
		expect(far.length).toBeGreaterThan(150);
		for (const t of [...room.near!, room.families[0]!.table]) {
			expect(
				far.some((g) => Math.hypot(g.at.x - t.x, g.at.y - t.y) < SEAT_R + 0.1),
			).toBe(false);
		}
		// (Everybody's chair, in the flesh or not: there, and facing in. The
		// hall's y is Blender's, the other way from the court's.)
		for (const table of TABLES) {
			for (const a of seatsOf(table)) {
				const at = seatAt(table, a);
				const chair = hall.spots.find(
					(s) => Math.hypot(s.x - at.x, s.y - at.y) < 0.05,
				);
				expect(chair, `${table.x},${table.y} ${a}`).toBeDefined();
				expect(Math.cos(chair!.angle - at.yaw)).toBeGreaterThan(0.999);
			}
		}
	});
});
