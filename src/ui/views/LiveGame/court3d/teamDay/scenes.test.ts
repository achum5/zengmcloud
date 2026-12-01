import { assert, beforeAll, describe, test } from "vitest";
import type { TeamDay } from "../../../../../common/teamDay.ts";
import { bodyOf } from "../poses.ts";
import {
	LOCKER_STYLE,
	lockerLook,
	stageLocker,
	stallsOf,
	VISITORS_STYLE,
	type LockerPlayer,
} from "./lockerScene.ts";
import { PLANE_STYLE, seatsOf, stagePlane } from "./planeScene.ts";
import { coveLight, parseRoom, type Room, type RoomStyle } from "./room.ts";
import { sceneOf } from "./scenes.ts";
import { stageShootaround } from "./shootaroundScene.ts";
import { DAY_LOOP, type Staged } from "./stageKit.ts";

// The rooms as the game fetches them (see tools/team-day/roomkit.py).
const importNode = (name: string) => import(/* @vite-ignore */ name);
const roomOf = async (name: string): Promise<Room> => {
	const fs = await importNode("node:fs");
	const zlib = await importNode("node:zlib");
	const raw: Uint8Array = zlib.gunzipSync(
		fs.readFileSync(`public/img/team-day/${name}.bin`),
	);
	return parseRoom(
		raw.buffer.slice(
			raw.byteOffset,
			raw.byteOffset + raw.byteLength,
		) as ArrayBuffer,
	);
};

const players: LockerPlayer[] = Array.from({ length: 15 }, (_, i) => ({
	pid: 100 + i,
	name: `First${i} Last${i}`,
	jerseyNumber: `${(i * 7) % 45}`,
	age: 20 + i,
	ovr: 40 + i * 2,
	hurt: i === 14,
}));
const team = {
	region: "Dallas",
	name: "Testers",
	abbrev: "DAL",
	colors: ["#00538c", "#002b5e", "#b8c4ca"] as [string, string, string],
};

const whole = (room: Room, style: RoomStyle) => {
	assert.isAbove(room.points, 1000);
	assert.strictEqual(room.pos.length, room.points * 4);
	assert.strictEqual(room.uv.length, room.points * 2);
	assert.strictEqual(room.lm.length, room.points * 2);
	assert.strictEqual(room.index.length % 3, 0);
	let top = 0;
	for (const i of room.index) {
		top = Math.max(top, i);
	}
	assert.isBelow(top, room.points);
	// Every material it is made of has a color, and every point one of them.
	for (const name of room.materials) {
		assert.property(style.albedo, name);
	}
	const mats = new Uint8Array(room.pos.buffer);
	for (let i = 0; i < room.points; i++) {
		assert.isBelow(mats[i * 8 + 6]!, room.materials.length);
	}
	// Its pictures each in the atlas, none over another.
	for (const [i, a] of room.slots.entries()) {
		assert.isAtMost(a.x + a.w, room.atlas[0]);
		assert.isAtMost(a.y + a.h, room.atlas[1]);
		for (const b of room.slots.slice(i + 1)) {
			assert.isTrue(
				a.x + a.w <= b.x ||
					b.x + b.w <= a.x ||
					a.y + a.h <= b.y ||
					b.y + b.h <= a.y,
			);
		}
	}
};

// Round the loop: everybody somewhere real, the camera too - and the end
// of the loop where its start is (it goes round without a jump).
const goesRound = (staged: Staged) => {
	const body = bodyOf(78, 215);
	const at = (t: number) => staged.moment(t, () => body).players;
	for (let t = 0; t < DAY_LOOP; t += 1500) {
		for (const p of [...at(t), ...(staged.castAt?.(t) ?? [])]) {
			for (const v of [p.x, p.y, p.z, p.yaw, p.phase]) {
				assert.isTrue(Number.isFinite(v), `${p.pid} at ${t}`);
			}
		}
		for (const narrow of [false, true]) {
			const { shot, rig } = staged.aim(t, narrow, {
				t,
				players: [],
				ball: { x: 0, y: 0, z: 0 },
			});
			for (const v of [shot.x, shot.y, shot.width, rig.at!.x, rig.at!.z]) {
				assert.isTrue(Number.isFinite(v));
			}
		}
	}
	const start = at(0);
	const end = at(DAY_LOOP - 1);
	for (const [i, p] of start.entries()) {
		assert.closeTo(p.x, end[i]!.x, 0.2, `${p.pid}`);
		assert.closeTo(p.y, end[i]!.y, 0.2, `${p.pid}`);
	}
};

describe("the team's plane", () => {
	let room: Room;
	beforeAll(async () => {
		room = await roomOf("plane");
	});
	test("is all there", () => {
		whole(room, PLANE_STYLE);
		assert.strictEqual(seatsOf(room).length, 36);
		assert.strictEqual(
			seatsOf(room).filter((s) => s.kind === "club").length,
			8,
		);
	});
	test("seats each man once, the same way every time", () => {
		const stage = () =>
			stagePlane({ seats: seatsOf(room), players, team, seed: "1|plane|7" });
		const a = stage();
		assert.strictEqual(new Set(a.seated).size, a.seated.length);
		assert.strictEqual(a.seated.length, players.length);
		assert.deepStrictEqual(stage().seated, a.seated);
		goesRound(a);
	});
});

// A locker room: a chair, a plate and a jersey to a stall - and each
// stall's jersey a group of the room's, to leave out of a stall nobody has.
const stalled = (room: Room, style: RoomStyle) => {
	whole(room, style);
	const n = room.spots.filter((s) => s.kind === 0).length;
	assert.strictEqual(n, 20);
	assert.strictEqual(room.spots.filter((s) => s.kind === 1).length, n);
	for (const kind of ["jersey", "nameplate"] as const) {
		assert.deepStrictEqual(
			room.slots
				.filter((s) => s.kind === kind)
				.map((s) => s.index)
				.toSorted((a, b) => a - b),
			Array.from({ length: n }, (_, i) => i),
		);
	}
	assert.strictEqual(room.slots.filter((s) => s.kind === "board").length, 1);
	assert.strictEqual(room.slots.filter((s) => s.kind === "screen").length, 1);
	// (Where a man goes for a drink.)
	assert.strictEqual(room.spots.filter((s) => s.kind === 6).length, 1);
	const jersey = room.materials.indexOf("jersey");
	const bytes = new Uint8Array(room.pos.buffer);
	const groups = new Set<number>();
	for (let i = 0; i < room.points; i++) {
		const group = bytes[i * 8 + 7]!;
		assert.isAtMost(group, n);
		if (bytes[i * 8 + 6] === jersey) {
			assert.isAbove(group, 0);
			groups.add(group);
		}
	}
	assert.strictEqual(groups.size, n);
};

describe("the visitors' locker room", () => {
	let room: Room;
	beforeAll(async () => {
		room = await roomOf("visitors");
	});
	test("is all there", () => {
		stalled(room, VISITORS_STYLE);
	});
	test("has them in it, round the loop", () => {
		goesRound(stageLocker({ room, players, team, seed: "1|lockerRoom|9" }));
	});
});

describe("the locker room", () => {
	let room: Room;
	beforeAll(async () => {
		room = await roomOf("locker");
	});
	test("is all there", () => {
		stalled(room, LOCKER_STYLE);
	});
	test("leaves the stalls nobody has empty", () => {
		const look = lockerLook({
			room,
			team,
			players,
			logo: undefined,
			home: true,
			seed: "1|lockerRoom|7",
		});
		// (Fifteen men, twenty stalls: the last five's groups left out.)
		assert.strictEqual(look.hide, 2 ** 20 - 2 ** 15);
	});
	test("has a man go for a drink and come back, round the logo", () => {
		const staged = stageLocker({ room, players, team, seed: "1|lockerRoom|7" });
		const body = bodyOf(78, 215);
		const drinks = room.spots.find((s) => s.kind === 6)!;
		let nearest = Infinity;
		for (let t = 0; t < DAY_LOOP; t += 250) {
			for (const p of staged.moment(t, () => body).players) {
				nearest = Math.min(nearest, Math.hypot(p.x - drinks.x, p.y - drinks.y));
				if (p.anim === "walk") {
					assert.isAbove(Math.hypot(p.x, p.y), 3.7, `${p.pid} at ${t}`);
				}
			}
		}
		assert.isBelow(nearest, 0.1);
	});
	test("gives the stalls out by number", () => {
		const by = stallsOf(players, 20).map((p) => Number(p.jerseyNumber));
		assert.deepStrictEqual(
			by,
			by.toSorted((a, b) => a - b),
		);
	});
	test("has men in their own chairs, the coach at the board", () => {
		const staged = stageLocker({ room, players, team, seed: "1|lockerRoom|7" });
		assert.isAtLeast(staged.seated.length, 6);
		assert.strictEqual(new Set(staged.seated).size, staged.seated.length);
		assert.isTrue(staged.cast!.some((m) => m.pid === -11));
		const coach = staged.castAt!(0).find((s) => s.pid === -11)!;
		const board = room.spots.find((s) => s.kind === 2)!;
		assert.isBelow(Math.hypot(coach.x - board.x, coach.y - board.y), 5);
		// (Sat: at his own stall's chair.)
		const body = bodyOf(78, 215);
		const chairs = room.spots.filter((s) => s.kind === 0);
		const mine = new Map(stallsOf(players, 20).map((p, i) => [p.pid, i]));
		const sat = staged
			.moment(0, () => body)
			.players.filter((p) => p.anim !== "walk" && p.z > 0);
		assert.isAtLeast(sat.length, 4);
		for (const p of sat) {
			const c = chairs[mine.get(p.pid)!]!;
			assert.isBelow(Math.hypot(p.x - c.x, p.y - c.y), 0.5);
		}
		goesRound(staged);
	});
});

describe("which place a day is seen in", () => {
	const day = (kind: TeamDay["kind"], homeTid = 3): TeamDay => ({
		kind,
		tid: 3,
		game: {
			gid: 1,
			at: 5,
			homeTid,
			awayTid: homeTid === 3 ? 4 : 3,
			played: false,
		},
	});
	test("none off, its own on, the one asked for testing", () => {
		assert.isUndefined(sceneOf(day("plane"), "off"));
		assert.strictEqual(sceneOf(day("plane"), "on"), "plane");
		assert.strictEqual(sceneOf(day("lockerRoom"), "on"), "locker");
		assert.strictEqual(sceneOf(day("lockerRoom", 4), "on"), "visitors");
		assert.isUndefined(sceneOf(day("practice"), "on"));
		assert.strictEqual(sceneOf(day("practice"), "locker"), "locker");
		assert.strictEqual(sceneOf(day("shootaround"), "on"), "shootaround");
	});
});

describe("the shootaround", () => {
	const staged = stageShootaround({
		players: players.map((p, i) => ({
			pid: p.pid,
			pos: ["PG", "SG", "SF", "PF", "C"][i % 5]!,
			hurt: !!p.hurt,
		})),
		team,
		seed: "1|shootaround|7",
	});
	const body = bodyOf(78, 215);
	test("has everybody fit out on the floor, the coaches under the rims", () => {
		assert.strictEqual(staged.seated.length, 14);
		assert.notInclude(staged.seated, 114);
		const seen = new Set<number>();
		for (let t = 0; t < DAY_LOOP; t += 2000) {
			const m = staged.moment(t, () => body);
			for (const p of m.players) {
				assert.isAtLeast(p.pid, 0);
				assert.isTrue(Number.isFinite(p.x) && Number.isFinite(p.y));
				seen.add(p.pid);
			}
			// (A ball to a group, and those left lying about.)
			assert.isAtLeast((m.balls?.length ?? 0) + 1, 6);
			const cast = staged.castAt!(t);
			assert.deepStrictEqual(
				cast.map((c) => c.pid).toSorted((a, b) => a - b),
				[-64, -63, -62, -61, -11],
			);
			// (Each assistant near his basket.)
			for (const c of cast.filter((c) => c.pid !== -11)) {
				assert.isBelow(Math.min(c.x, 94 - c.x), 22, `${c.pid} at ${t}`);
			}
		}
		assert.strictEqual(seen.size, 14);
	});
	test("has a camera on it all the way round", () => {
		for (let t = 0; t < DAY_LOOP; t += 1500) {
			for (const narrow of [false, true]) {
				const { shot, rig } = staged.aim(
					t,
					narrow,
					staged.moment(t, () => body),
				);
				for (const v of [shot.x, shot.y, shot.width, rig.at!.x, rig.at!.z]) {
					assert.isTrue(Number.isFinite(v));
				}
			}
		}
	});
});

describe("a cove's light", () => {
	test("is made up for a deep color, not past what a light gives", () => {
		const lum = ([r, g, b]: number[]) =>
			0.2126 * r! + 0.7152 * g! + 0.0722 * b!;
		const red = lum(coveLight("#c8102e"));
		const white = lum(coveLight("#ffffff"));
		assert.isAbove(red, 0.2);
		assert.isBelow(red, white);
		assert.closeTo(white, 1, 1e-6);
	});
});
