import { assert, beforeAll, describe, test } from "vitest";
import type { TeamDay } from "../../../../../common/teamDay.ts";
import { bodyOf } from "../poses.ts";
import {
	GYM_STYLE,
	gymDayOf,
	gymLook,
	stageGym,
	type GymPlayer,
} from "./gymScene.ts";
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
	// (A room with fewer stalls than chairs - the plane's cabin, as a
	// phone once staged the locker room in it, the day after a flight: each
	// man with a stall has both, nobody without a stall to go to.)
	test("never sends a man to a stall it hasn't", async () => {
		const cabin = await roomOf("plane");
		for (const seed of ["1|lockerRoom|5", "2|lockerRoom|7", "3|lockerRoom|9"]) {
			goesRound(stageLocker({ room: cabin, players, team, seed }));
			lockerLook({
				room: cabin,
				team,
				players,
				logo: undefined,
				home: true,
				seed,
			});
		}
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
		assert.isUndefined(sceneOf(day("tradeDeadline"), "on"));
		assert.strictEqual(sceneOf(day("practice"), "locker"), "locker");
		assert.strictEqual(sceneOf(day("shootaround"), "on"), "shootaround");
	});
	test("its own gym for practice, workouts and a season over", () => {
		for (const kind of [
			"practice",
			"trainingCamp",
			"workouts",
			"allStarBreak",
			"seasonOver",
		] as const) {
			assert.strictEqual(sceneOf(day(kind), "on"), "gym", kind);
		}
		assert.strictEqual(gymDayOf("practice"), "practice");
		assert.strictEqual(gymDayOf("trainingCamp"), "practice");
		assert.strictEqual(gymDayOf("workouts"), "workout");
		assert.strictEqual(gymDayOf("allStarBreak"), "workout");
		assert.strictEqual(gymDayOf("seasonOver"), "empty");
	});
});

describe("the practice gym", () => {
	let room: Room;
	beforeAll(async () => {
		room = await roomOf("gym");
	});
	const men: GymPlayer[] = players.map((p, i) => ({
		pid: p.pid,
		pos: ["PG", "SG", "SF", "PF", "C"][i % 5]!,
		hurt: !!p.hurt,
	}));
	const body = bodyOf(78, 215);
	// The camera in the hall and under its lamps, all the way round (the
	// drills start again on a cut), everybody somewhere real.
	const inside = (staged: Staged) => {
		for (let t = 0; t < DAY_LOOP; t += 1500) {
			for (const p of [
				...staged.moment(t, () => body).players,
				...staged.castAt!(t),
			]) {
				for (const v of [p.x, p.y, p.z, p.yaw, p.phase]) {
					assert.isTrue(Number.isFinite(v), `${p.pid} at ${t}`);
				}
			}
		}
		const [x0, x1, y0, y1] = GYM_STYLE.floor!.hall(room.anchors).box;
		const top = GYM_STYLE.floor!.hall(room.anchors).lamps.z;
		for (let t = 0; t < DAY_LOOP; t += 500) {
			for (const narrow of [false, true]) {
				const { rig } = staged.aim(
					t,
					narrow,
					staged.moment(t, () => body),
				);
				const at = rig.at!;
				assert.isTrue(at.x > x0 + 1 && at.x < x1 - 1, `x at ${t}`);
				assert.isTrue(at.y > y0 + 1 && at.y < y1 - 1, `y at ${t}`);
				assert.isTrue(at.z > 1 && at.z < top - 3, `z at ${t}`);
			}
		}
	};
	test("is all there", () => {
		whole(room, GYM_STYLE);
		assert.strictEqual(room.spots.filter((s) => s.kind === 0).length, 14);
		for (const kind of [1, 2, 3]) {
			assert.strictEqual(room.spots.filter((s) => s.kind === kind).length, 1);
		}
		assert.deepStrictEqual(
			room.slots
				.filter((s) => s.kind === "banner")
				.map((s) => s.index)
				.toSorted((a, b) => a - b),
			Array.from({ length: 10 }, (_, i) => i),
		);
		for (const kind of ["screen", "plate", "board"] as const) {
			assert.strictEqual(room.slots.filter((s) => s.kind === kind).length, 1);
		}
		// (Each banner a group of its own, and nothing else in one.)
		const banner = room.materials.indexOf("banner");
		const bytes = new Uint8Array(room.pos.buffer);
		const groups = new Set<number>();
		for (let i = 0; i < room.points; i++) {
			const group = bytes[i * 8 + 7]!;
			assert.isAtMost(group, 10);
			if (bytes[i * 8 + 6] === banner) {
				assert.isAbove(group, 0);
				groups.add(group);
			}
		}
		assert.strictEqual(groups.size, 10);
		// (Its floor, and what shows in it, are the room's own.)
		const floor = GYM_STYLE.floor!;
		for (const name of [
			floor.material,
			floor.pad,
			floor.wall,
			floor.window,
			floor.lamp,
			floor.roof,
		]) {
			assert.include(room.materials, name);
		}
		const hall = floor.hall(room.anchors);
		assert.isBelow(hall.box[0], 0);
		assert.isAbove(hall.box[1], 94);
		assert.isBelow(hall.box[2], 0);
		assert.isAbove(hall.box[3], 50);
		assert.strictEqual(hall.lamps.nx * hall.lamps.ny, 90);
	});
	test("hangs a banner for each season it won, no more", () => {
		const look = (titles: number[], day: "practice" | "empty" = "practice") =>
			gymLook({
				room,
				team,
				logo: undefined,
				titles,
				day,
				seed: "1|practice|7",
			});
		assert.strictEqual(look([]).hide, 2 ** 10 - 1);
		assert.strictEqual(look([1990, 1991, 2003]).hide, 2 ** 10 - 2 ** 3);
		assert.strictEqual(
			look(Array.from({ length: 14 }, (_, i) => 1960 + i)).hide,
			0,
		);
		// (Its lamps off, the season over.)
		assert.isUndefined(look([]).lights);
		assert.isBelow(look([], "empty").lights!, 0.2);
	});
	test("has everybody fit at practice, the hurt sat watching", () => {
		const staged = stageGym({
			room,
			players: men,
			team,
			day: "practice",
			seed: "1|practice|7",
		});
		assert.strictEqual(staged.seated.length, 15);
		assert.strictEqual(new Set(staged.seated).size, 15);
		const chairs = room.spots.filter((s) => s.kind === 0);
		const seen = new Set<number>();
		for (let t = 0; t < DAY_LOOP; t += 2000) {
			const m = staged.moment(t, () => body);
			for (const p of m.players) {
				seen.add(p.pid);
			}
			// (The hurt man in a chair, off the court.)
			const hurt = m.players.find((p) => p.pid === 114)!;
			assert.isBelow(
				Math.min(...chairs.map((c) => Math.hypot(c.x - hurt.x, c.y - hurt.y))),
				0.5,
			);
			assert.isAbove(hurt.z, 0);
			assert.deepStrictEqual(
				staged.castAt!(t)
					.map((c) => c.pid)
					.toSorted((a, b) => a - b),
				[-66, -65, -64, -63, -62, -61, -11],
			);
		}
		assert.strictEqual(seen.size, 15);
		inside(staged);
	});
	test("has a few of them working out in the offseason", () => {
		const staged = stageGym({
			room,
			players: men,
			team,
			day: "workout",
			seed: "1|workouts|7",
		});
		assert.isAtLeast(staged.seated.length, 3);
		assert.isAtMost(staged.seated.length, 5);
		assert.notInclude(staged.seated, 114);
		assert.strictEqual(
			staged.moment(0, () => body).players.length,
			staged.seated.length,
		);
		const cast = staged.castAt!(0).map((c) => c.pid);
		assert.notInclude(cast, -11);
		assert.include(cast, -61);
		inside(staged);
	});
	test("has nobody in it, the season over", () => {
		const staged = stageGym({
			room,
			players: men,
			team,
			day: "empty",
			seed: "1|seasonOver|7",
		});
		assert.strictEqual(staged.seated.length, 0);
		const m = staged.moment(1000, () => body);
		assert.strictEqual(m.players.length, 0);
		assert.strictEqual(staged.castAt!(1000).length, 0);
		// (A ball left out on the floor.)
		assert.isBelow(m.ball.z, 0.5);
		inside(staged);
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
