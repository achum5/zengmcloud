import { assert, beforeAll, describe, test } from "vitest";
import type { TeamDay, TeamDayMood } from "../../../../../common/teamDay.ts";
import type { Look } from "../figure.ts";
import { bodyOf } from "../poses.ts";
import { inTeamCloth } from "../realCloth.ts";
import {
	GYM_STYLE,
	gymDayOf,
	gymLook,
	practiceCourt,
	stageGym,
	type GymPlayer,
} from "./gymScene.ts";
import {
	LOCKER_STYLE,
	lockerDress,
	lockerLook,
	OLD_LOCKER_STYLE,
	oldLockerDress,
	postgameDress,
	stageLocker,
	stallsOf,
	VISITORS_STYLE,
	type LockerPlayer,
} from "./lockerScene.ts";
import {
	cardSideOf,
	PLANE_STYLE,
	seatsOf,
	stagePlane,
	tablesHidden,
} from "./planeScene.ts";
import {
	PODIUM_STYLE,
	podiumLook,
	REPORTER_PID,
	stagePodium,
} from "./podiumScene.ts";
import { BUS_STYLE, busSeatsOf, stageBus } from "./busScene.ts";
import { HOTEL_STYLE, hotelHall, hotelLook, stageHotel } from "./hotelScene.ts";
import { coveLight, parseRoom, type Room, type RoomStyle } from "./room.ts";
import {
	hostCourt,
	hostOf,
	ROAD_GYM_STYLE,
	roadGymLook,
} from "./roadGymScene.ts";
import { sceneOf } from "./scenes.ts";
import { practiceDress, stageShootaround } from "./shootaroundScene.ts";
import { DAY_LOOP, type Staged } from "./stageKit.ts";
import { teamUniform } from "../teamUniform.ts";
import {
	stageTraining,
	TRAINING_STYLE,
	trainingLook,
	trainingRoom,
} from "./trainingScene.ts";
import {
	FRONT_PID,
	stageWarRoom,
	WAR_CLAP,
	WAR_STYLE,
	warDayOf,
	warLook,
	warNight,
	type WarDay,
} from "./warRoomScene.ts";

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

const uniform = teamUniform(team, "home", undefined);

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
// (Those on the `move` may start over somewhere else, as the last picture cuts
// to the first: out of the one, if so.)
const goesRound = (staged: Staged, move: readonly number[] = []) => {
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
		if (move.includes(p.pid)) {
			const q = end[i]!;
			for (const narrow of [false, true]) {
				const { shot, rig } = staged.aim(DAY_LOOP - 1, narrow, {
					t: DAY_LOOP - 1,
					players: [],
					ball: { x: 0, y: 0, z: 0 },
				});
				const cam = rig.at!;
				const dx = shot.x - cam.x;
				const dy = shot.y - cam.y;
				const len = Math.hypot(dx, dy);
				const x = q.x - cam.x;
				const y = q.y - cam.y;
				const along = (x * dx + y * dy) / len;
				const aside = Math.abs(x * dy - y * dx) / len;
				assert.isTrue(
					along < 0 || aside > (shot.width * 0.5 * along) / len + 1,
					`${p.pid} seen as he starts over`,
				);
			}
			continue;
		}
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
	test("has its crew aboard, the card game quiet after a loss", () => {
		const body = bodyOf(78, 215);
		const glad = new Set<string>([
			"sitLaugh",
			"sitSmile",
			"sitClap",
			"sitFist",
		]);
		const gladness = (mood: TeamDayMood) => {
			const st = stagePlane({
				seats: seatsOf(room),
				players,
				team,
				seed: "1|plane|7",
				mood,
			});
			let n = 0;
			for (let t = 0; t < DAY_LOOP; t += 250) {
				// (The attendant and the captain stood up front, at the door.)
				const crew = st.castAt!(t).filter((p) => p.pid <= -71);
				assert.strictEqual(crew.length, 2, `${t}`);
				for (const p of crew) {
					assert.strictEqual(p.z, 0);
					assert.isBelow(p.x, 1.5);
					assert.isBelow(Math.abs(p.y), 1.5);
				}
				const ps = st.moment(t, () => body).players;
				n += ps.filter((p) => glad.has(p.anim)).length;
			}
			return n;
		};
		assert.strictEqual(gladness("calm"), 0);
		assert.isAbove(gladness("elated"), gladness("happy"));
	});
	test("lays the cards where the card game sits, more on it after a win", () => {
		const bytes = new Uint8Array(room.pos.buffer);
		const groups = new Set<number>();
		for (let i = 0; i < room.points; i++) {
			groups.add(bytes[i * 8 + 7]!);
		}
		for (let n = 11; n <= 16; n++) {
			assert.isTrue(groups.has(n), `group ${n}`);
		}
		// (Each where it shows: the first of each pair on the game's left.)
		const sideOf = (n: number) => {
			let y = 0;
			for (let i = 0; i < room.points; i++) {
				if (bytes[i * 8 + 7] === n) {
					y += room.pos[i * 4 + 1]!;
				}
			}
			return Math.sign(y);
		};
		for (const n of [11, 13, 15]) {
			assert.strictEqual(sideOf(n), -1, `group ${n}`);
			assert.strictEqual(sideOf(n + 1), 1, `group ${n + 1}`);
		}
		const body = bodyOf(78, 215);
		for (const seed of ["1|plane|7", "4|plane|3", "9|plane|12"]) {
			const side = cardSideOf(seed);
			const oldest = players
				.filter((p) => !p.hurt)
				.toSorted((a, b) => b.age - a.age)[0]!;
			const at = stagePlane({ seats: seatsOf(room), players, team, seed })
				.moment(0, () => body)
				.players.find((p) => p.pid === oldest.pid)!;
			assert.strictEqual(Math.sign(at.y), side, seed);
		}
		const bit = (n: number) => 1 << (n - 1);
		for (const side of [1, -1] as const) {
			const [cards, coaches, spread] = side > 0 ? [12, 13, 16] : [11, 14, 15];
			for (const won of [false, true]) {
				const hide = tablesHidden(side, won);
				const shown = [11, 12, 13, 14, 15, 16].filter(
					(n) => (hide & bit(n)) === 0,
				);
				assert.deepStrictEqual(
					shown,
					[cards, coaches, ...(won ? [spread] : [])].toSorted((a, b) => a - b),
				);
			}
		}
	});
});

describe("the team bus", () => {
	let room: Room;
	beforeAll(async () => {
		room = await roomOf("bus");
	});
	test("is all there", () => {
		whole(room, BUS_STYLE);
		const seats = busSeatsOf(room);
		assert.strictEqual(seats.length, 42);
		assert.strictEqual(seats.filter((s) => s.kind === "row").length, 38);
	});
	test("seats each man once, the coaches up front, the same way every time", () => {
		const stage = () =>
			stageBus({ seats: busSeatsOf(room), players, team, seed: "1|bus|7" });
		const a = stage();
		assert.strictEqual(new Set(a.seated).size, a.seated.length);
		for (const p of players) {
			assert.include(a.seated, p.pid);
		}
		assert.deepStrictEqual(stage().seated, a.seated);
		// (Nobody in a seat something is left on, nobody in another's.)
		const body = bodyOf(78, 215);
		const at = a.moment(0, () => body).players;
		const row = busSeatsOf(room).filter((s) => s.kind === "row");
		const taken = at.map((p) =>
			row.findIndex(
				(s) => Math.abs(s.x - p.x) < 1.2 && Math.abs(s.y - p.y) < 0.6,
			),
		);
		assert.notInclude(taken, -1);
		assert.strictEqual(new Set(taken).size, taken.length);
		goesRound(a);
	});
});

describe("the hotel lobby", () => {
	let room: Room;
	beforeAll(async () => {
		room = await roomOf("hotel");
	});
	test("is all there", () => {
		whole(room, HOTEL_STYLE);
		// (Somewhere for each: the sofas, the elevators, the table, the
		// desk, the hall, the carts, whoever hands the keys out.)
		for (let kind = 0; kind < 7; kind++) {
			assert.isAtLeast(
				room.spots.filter((s) => s.kind === kind).length,
				1,
				`${kind}`,
			);
		}
		// The elevators' hall off the lobby's side.
		const L = hotelHall(room);
		assert.isBelow(L.ly, L.y0);
		assert.isBelow(L.lx0, L.lx1);
		assert.isTrue(L.lx1 < L.x1);
		assert.strictEqual(hotelLook(team.colors).colors?.bag, "#00538c");
		assert.strictEqual(
			hotelLook(["#f4f4f1", "#000000", "#c00000"]).colors?.bag,
			"#2a2b30",
		);
	});
	test("puts each man somewhere, nobody on another, the same way every time", () => {
		const stage = () => stageHotel({ room, players, team, seed: "1|plane|9" });
		const a = stage();
		const body = bodyOf(78, 215);
		const at = a.moment(0, () => body).players;
		assert.strictEqual(at.filter((p) => p.pid >= 100).length, players.length);
		for (const [i, p] of at.entries()) {
			for (const q of at.slice(i + 1)) {
				assert.isAbove(
					Math.hypot(p.x - q.x, p.y - q.y),
					1.2,
					`${p.pid} ${q.pid}`,
				);
			}
		}
		assert.deepStrictEqual(
			stage()
				.moment(0, () => body)
				.players.map((p) => [p.pid, p.x, p.y]),
			at.map((p) => [p.pid, p.x, p.y]),
		);
		// (Inside its walls.)
		const L = hotelHall(room);
		const inside = (p: { x: number; y: number }) =>
			p.x > 0 && p.x < L.x1 && p.y > L.ly && p.y < L.y1;
		// (All but one still to come in from outside.)
		assert.strictEqual(at.filter((p) => !inside(p)).length, 1);
		const last = a.moment(DAY_LOOP - 1, () => body).players;
		assert.isTrue(last.every(inside));
		// Three on their way through it: in for a key, off to an elevator.
		const moved = at
			.filter((p, i) => Math.hypot(p.x - last[i]!.x, p.y - last[i]!.y) > 0.2)
			.map((p) => p.pid);
		assert.isAtMost(moved.length, 3);
		assert.isAtLeast(moved.length, 2);
		goesRound(a, moved);
	});
});

// A locker room: a chair, a plate and a jersey to a stall - and each
// stall's jersey a group of the room's, to leave out of a stall nobody has.
const stalled = (
	room: Room,
	style: RoomStyle,
	{ stalls = 20, screens = 1, groups: more = 0 } = {},
) => {
	whole(room, style);
	const n = room.spots.filter((s) => s.kind === 0).length;
	assert.strictEqual(n, stalls);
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
	assert.strictEqual(
		room.slots.filter((s) => s.kind === "screen").length,
		screens,
	);
	// (Where a man goes for a drink.)
	assert.strictEqual(room.spots.filter((s) => s.kind === 6).length, 1);
	const jersey = room.materials.indexOf("jersey");
	const bytes = new Uint8Array(room.pos.buffer);
	const groups = new Set<number>();
	for (let i = 0; i < room.points; i++) {
		const group = bytes[i * 8 + 7]!;
		assert.isAtMost(group, n + more);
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
	// (Its board out on its wheels by the doors: a camera behind it saw
	// nothing but its back - Alex 2026-12-02.)
	test("never looks from behind its board", () => {
		const board = room.spots.find((s) => s.kind === 2)!;
		const n = { x: Math.cos(board.angle), y: Math.sin(board.angle) };
		const body = bodyOf(78, 215);
		const moods = [undefined, "calm", "happy", "elated"] as const;
		for (const [k, mood] of moods.entries()) {
			for (const seed of [
				"1|lockerRoom|9",
				"2|postgame|4",
				`${k}|postgame|7`,
			]) {
				const staged = stageLocker({
					room,
					players,
					team,
					seed,
					...(mood ? { after: { mood } } : {}),
				});
				for (let t = 0; t < DAY_LOOP; t += 250) {
					const m = staged.moment(t, () => body);
					for (const narrow of [false, true]) {
						const at = staged.aim(t, narrow, m).rig.at!;
						const x = at.x - board.x;
						const y = at.y - board.y;
						const behind = x * n.x + y * n.y < 1;
						const by = Math.abs(-x * n.y + y * n.x) < 4.9;
						assert.isFalse(
							behind && by && at.z < 9.2,
							`${seed} ${mood} at ${t}`,
						);
					}
				}
			}
		}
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
				uniform,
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
			uniform,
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
	// (A day off - Alex 2026-12-02: in hanging out, no game to go over.)
	test("has a few of them in on a day off, nobody at the board", () => {
		const body = bodyOf(78, 215);
		for (const seed of ["1|recovery|7", "2|allStarBreak|9"]) {
			const staged = stageLocker({
				room,
				players,
				team,
				seed,
				dayOff: true,
			});
			assert.deepStrictEqual(staged.cast, []);
			assert.deepStrictEqual(staged.castAt!(0), []);
			const sat = staged.seated.length;
			assert.isAtLeast(sat, 4);
			assert.isBelow(sat, 10);
			for (const p of staged.moment(0, () => body).players) {
				assert.isUndefined(p.towel, `${p.pid}`);
			}
		}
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
			.players.filter((p) => p.anim !== "walk" && p.z !== 0);
		assert.isAtLeast(sat.length, 4);
		for (const p of sat) {
			const c = chairs[mine.get(p.pid)!]!;
			assert.isBelow(Math.hypot(p.x - c.x, p.y - c.y), 0.5);
		}
		goesRound(staged);
	});
});

describe("the locker room after the game", () => {
	let room: Room;
	beforeAll(async () => {
		room = await roomOf("locker");
	});
	test("the whole team back, no coaches, towels, the same day alike", () => {
		const seed = "1|postgame|7";
		const before = stageLocker({ room, players, team, seed });
		const after = (mood: TeamDayMood) =>
			stageLocker({ room, players, team, seed, after: { mood } });
		const won = after("happy");
		const lost = after("calm");
		assert.isAbove(won.seated.length, before.seated.length);
		assert.strictEqual(won.cast!.length, 0);
		const body = bodyOf(78, 215);
		const towels = won.moment(0, () => body).players.filter((p) => p.towel);
		assert.isAtLeast(towels.length, 2);
		// (After a loss: calm - nobody laughing, nobody celebrating.)
		for (let t = 0; t < DAY_LOOP; t += 500) {
			for (const p of lost.moment(t, () => body).players) {
				assert.notInclude(
					[
						"sitLaugh",
						"sitSmile",
						"sitClap",
						"sitFist",
						"clap",
						"cheer",
						"dance",
					],
					p.anim,
					`${p.pid} at ${t}`,
				);
			}
		}
		assert.deepStrictEqual(after("happy").seated, won.seated);
		goesRound(won);
		goesRound(lost);
	});
	test("happier after a playoff win, up celebrating after a series win", () => {
		const seed = "1|postgame|7";
		const after = (mood: TeamDayMood) =>
			stageLocker({ room, players, team, seed, after: { mood } });
		const body = bodyOf(78, 215);
		// (How much of the loop each of them laughs, claps, cheers.)
		const glad = new Set<string>([
			"sitLaugh",
			"sitSmile",
			"sitClap",
			"sitFist",
			"clap",
			"upClap",
			"upFistPump",
			"cheer",
			"celebrate",
			"celebrateBoth",
			"dance",
			"upChestThump",
			"dapHug",
		]);
		const gladness = (st: ReturnType<typeof after>) => {
			let n = 0;
			let all = 0;
			for (let t = 0; t < DAY_LOOP; t += 250) {
				for (const p of st.moment(t, () => body).players) {
					if (p.pid < 0) {
						continue;
					}
					all += 1;
					n += glad.has(p.anim) ? 1 : 0;
				}
			}
			return n / all;
		};
		const happy = gladness(after("happy"));
		const happier = gladness(after("happier"));
		const elated = gladness(after("elated"));
		assert.isBelow(gladness(after("calm")), 0.001);
		assert.isAbove(happier, happy);
		assert.isAbove(elated, happier * 2);
		// After the series: most of them up, the coaches in with them, two
		// of them hugging - and nobody stood on the logo in the middle.
		const series = after("elated");
		assert.isAbove(series.cast!.length, 0);
		const at0 = series.moment(0, () => body).players.filter((p) => p.pid >= 0);
		assert.isAbove(
			at0.filter((p) => p.z <= 0.01).length,
			at0.filter((p) => p.z > 0.01).length,
		);
		let hugged = false;
		for (let t = 0; t < DAY_LOOP; t += 250) {
			const ps = series.moment(t, () => body).players;
			hugged ||= ps.filter((p) => p.anim === "dapHug").length >= 2;
			for (const p of ps) {
				assert.isAbove(Math.hypot(p.x, p.y), 4.8, `${p.pid} at ${t}`);
			}
		}
		assert.isTrue(hugged);
		goesRound(series);
		goesRound(after("happier"));
	});
	test("street clothes on the hangers, the uniform on him", () => {
		const look = lockerLook({
			room,
			team,
			uniform,
			players,
			logo: undefined,
			home: true,
			after: true,
			seed: "1|postgame|7",
		});
		assert.strictEqual(look.hide, 2 ** 20 - 2 ** 15);
	});
});

// (Each man as the court dresses him that night, home or road: his `look`.)
describe("what they wear in the locker room", () => {
	const look = {
		kit: {
			jersey: "#0b7a4b",
			trim: "#ffffff",
			number: "#ffffff",
			numberEdge: "#000000",
			shorts: "#0b7a4b",
			stripe: "#c9a227",
			sock: "#ffffff",
			shoe: "#ffffff",
			sole: "#ffffff",
		},
		kitArt: { id: "their own" },
		jerseyNumber: "7",
		name: "First Last",
		lastName: "Last",
		wordmark: "DALLAS",
		skin: "#8d5524",
		hair: "#111111",
	} as unknown as Look;
	const pids = Array.from({ length: 60 }, (_, i) => i);
	test("the uniform they played in, as they played in it", () => {
		const worn = pids.map((pid) =>
			postgameDress(pid, "1|postgame|7", team, false, look),
		);
		const same = worn.filter((l) => l === look).length;
		assert.isAbove(same, 24);
		assert.isBelow(same, 50);
		assert.notStrictEqual(postgameDress(1, "x", team, true, look), look);
	});
	test("its own shorts under a shooting shirt, before and after", () => {
		for (const dress of [lockerDress, postgameDress]) {
			const over = pids
				.map((pid) => dress(pid, "1|lockerRoom|7", team, false, look))
				.filter((l) => l.outfit?.over);
			assert.isAbove(over.length, 5);
			for (const l of over) {
				assert.strictEqual(l.kitArt, look.kitArt);
				assert.strictEqual(l.kit.shorts, look.kit.shorts);
				assert.strictEqual(l.kit.stripe, look.kit.stripe);
				assert.strictEqual(inTeamCloth(l), l);
			}
		}
	});
});

describe("the old locker room", () => {
	let room: Room;
	beforeAll(async () => {
		room = await roomOf("locker-old");
	});
	test("is all there", () => {
		// (No TV; its pennant a group of its own, after the stalls'.)
		stalled(room, OLD_LOCKER_STYLE, { stalls: 19, screens: 0, groups: 1 });
	});
	test("has its pennant up at home, not on the road", () => {
		const look = (home: boolean) =>
			lockerLook({
				room,
				team,
				uniform,
				players,
				logo: undefined,
				home,
				old: true,
				seed: "1|lockerRoom|7",
			}).hide!;
		// (Fifteen men, nineteen stalls: the last four's groups left out.)
		assert.strictEqual(look(true), 2 ** 19 - 2 ** 15);
		assert.strictEqual(look(false), 2 ** 20 - 2 ** 15);
	});
	test("has them on its benches, nobody on a phone, round the loop", () => {
		for (const seed of ["1|lockerRoom|7", "2|lockerRoom|9", "3|lockerRoom|3"]) {
			const staged = stageLocker({ room, players, team, seed, old: true });
			assert.isAtLeast(staged.seated.length, 6);
			const body = bodyOf(78, 215);
			for (let t = 0; t < DAY_LOOP; t += 1000) {
				for (const p of staged.moment(t, () => body).players) {
					assert.notInclude(String(p.anim), "Phone", `${p.pid} at ${t}`);
				}
			}
			// (The coach in a jacket and tie.)
			const coach = staged.cast!.find((m) => m.pid === -11)!;
			assert.isString(coach.dress.outfit?.tie);
			goesRound(staged);
		}
	});
	test("dresses them as they were then", () => {
		const look = {
			kit: {
				jersey: "#00538c",
				trim: "#ffffff",
				number: "#ffffff",
				numberEdge: "#00538c",
				shorts: "#00538c",
				stripe: "#ffffff",
				sock: "#ffffff",
				shoe: "#ffffff",
				sole: "#ffffff",
			},
			skin: "#8d5524",
		} as unknown as Parameters<typeof oldLockerDress>[3];
		const kinds = new Set<string>();
		for (let pid = 0; pid < 60; pid++) {
			const worn = oldLockerDress(pid, "1|lockerRoom|7", false, look);
			kinds.add(
				worn === look
					? "uniform"
					: worn.outfit?.tie
						? "tie"
						: worn.kit.jersey === "#f1f0ea"
							? "undershirt"
							: "other",
			);
		}
		assert.deepStrictEqual([...kinds].toSorted(), [
			"tie",
			"undershirt",
			"uniform",
		]);
		// (Hurt: in his jacket and tie.)
		assert.isString(oldLockerDress(1, "x", true, look).outfit?.tie);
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
	test("its own, or the one asked for testing", () => {
		assert.strictEqual(sceneOf(day("plane"), "on"), "plane");
		assert.strictEqual(sceneOf(day("lockerRoom"), "on"), "locker");
		assert.strictEqual(sceneOf(day("lockerRoom", 4), "on"), "visitors");
		assert.isUndefined(sceneOf(day("live"), "on"));
		assert.strictEqual(sceneOf(day("practice"), "locker"), "locker");
		assert.strictEqual(sceneOf(day("shootaround"), "on"), "shootaround");
		// (After its game: the room it was in, home or away.)
		assert.strictEqual(sceneOf(day("postgame"), "on"), "locker");
		assert.strictEqual(sceneOf(day("postgame", 4), "on"), "visitors");
		assert.strictEqual(
			sceneOf({ ...day("postgame"), season: 1975 }, "on"),
			"oldLocker",
		);
		// (A day off: its training room, whoever is next - one in three its
		// locker room; the All-Star break, its training room. Before its own
		// facility, its locker room.)
		const gid = (kind: TeamDay["kind"], n: number): TeamDay => ({
			...day(kind),
			game: { ...day(kind).game!, gid: n },
		});
		assert.strictEqual(sceneOf(day("recovery", 4), "on"), "training");
		assert.strictEqual(sceneOf(gid("recovery", 2), "on"), "training");
		assert.strictEqual(sceneOf(gid("recovery", 3), "on"), "locker");
		assert.strictEqual(sceneOf(gid("allStarBreak", 3), "on"), "training");
		for (const kind of ["recovery", "allStarBreak"] as const) {
			assert.strictEqual(sceneOf(day(kind, 4), "on"), "training", kind);
			assert.strictEqual(
				sceneOf({ ...day(kind), season: 1985 }, "on"),
				"locker",
				kind,
			);
			assert.strictEqual(
				sceneOf({ ...day(kind), season: 1975 }, "on"),
				"oldLocker",
				kind,
			);
		}
	});
	test("nothing from before its time", () => {
		const then = (kind: TeamDay["kind"], season: number, homeTid = 3) => ({
			...day(kind, homeTid),
			season,
		});
		assert.strictEqual(sceneOf(then("lockerRoom", 1958), "on"), "oldLocker");
		assert.strictEqual(sceneOf(then("lockerRoom", 1979, 4), "on"), "oldLocker");
		assert.strictEqual(sceneOf(then("lockerRoom", 1980), "on"), "locker");
		assert.strictEqual(sceneOf(then("lockerRoom", 1980, 4), "on"), "visitors");
		for (const kind of ["plane", "practice", "seasonOver"] as const) {
			assert.isUndefined(sceneOf(then(kind, 1989), "on"), kind);
			assert.isDefined(sceneOf(then(kind, 1990), "on"), kind);
		}
		// (Asked for, any day.)
		assert.strictEqual(sceneOf(then("plane", 1958), "plane"), "plane");
	});
	test("the bus on one road game day in three, from when there was one", () => {
		const on = (
			kind: TeamDay["kind"],
			gid: number,
			{ road = true, season = 2025 } = {},
		) =>
			sceneOf(
				{
					...day(kind, road ? 4 : 3),
					game: { ...day(kind, road ? 4 : 3).game!, gid },
					...(road ? { road } : {}),
					season,
				},
				"on",
			);
		assert.strictEqual(on("lockerRoom", 5), "bus");
		assert.strictEqual(on("shootaround", 8), "bus");
		assert.strictEqual(on("lockerRoom", 7), "visitors");
		assert.strictEqual(on("shootaround", 6), "shootaround");
		// (Not at home: it drives itself in.)
		assert.strictEqual(on("lockerRoom", 5, { road: false }), "locker");
		assert.strictEqual(on("lockerRoom", 5, { season: 1989 }), "visitors");
		assert.strictEqual(on("lockerRoom", 5, { season: 1975 }), "oldLocker");
	});
	test("the plane every day of flying", () => {
		const fly = (gid: number, season = 2025) =>
			sceneOf(
				{
					...day("plane", 4),
					game: { ...day("plane", 4).game!, gid },
					season,
				},
				"on",
			);
		assert.strictEqual(fly(6), "plane");
		assert.strictEqual(fly(7), "plane");
		assert.strictEqual(fly(8), "plane");
		assert.isUndefined(fly(6, 1989));
	});
	test("a college's gym for practice on the road", () => {
		const away = (season = 2025) => ({
			...day("practice"),
			road: true,
			city: "Denver",
			season,
		});
		assert.strictEqual(sceneOf(away(), "on"), "roadGym");
		assert.isUndefined(sceneOf(away(1989), "on"));
		assert.strictEqual(sceneOf(day("practice"), "on"), "gym");
		// (Camp and the rest are at home.)
		assert.strictEqual(
			sceneOf({ ...day("trainingCamp"), road: true }, "on"),
			"gym",
		);
	});
	test("its own gym for practice, workouts and a season over", () => {
		for (const kind of [
			"practice",
			"trainingCamp",
			"workouts",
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

describe("the training room", () => {
	let room: Room;
	beforeAll(async () => {
		room = await roomOf("training");
	});
	const body = bodyOf(78, 215);
	test("is all there", () => {
		whole(room, TRAINING_STYLE);
		// (Its tables, recliners, tubs, mat, trainers' places, door,
		// counter, boots' cart, stools.)
		const count = (kind: number) =>
			room.spots.filter((s) => s.kind === kind).length;
		assert.deepStrictEqual(
			[0, 1, 2, 3, 4, 5, 6, 7, 8].map(count),
			[6, 2, 2, 1, 6, 1, 2, 1, 6],
		);
		assert.strictEqual(room.slots.filter((s) => s.kind === "screen").length, 1);
		// The window in the far wall, the tables' tops at a table's height.
		const R = trainingRoom(room);
		assert.isBelow(R.y0, 0);
		assert.isBelow(R.w0, R.w1);
		assert.isTrue(R.sill > 2.5 && R.head < R.h);
		assert.closeTo(R.top, 2.75, 0.01);
		for (const s of room.spots.filter((s) => s.kind === 0)) {
			assert.closeTo(s.z, R.top, 0.05);
		}
		// (The team's colors on the mat and the court's paint and pads.)
		const look = trainingLook({ room, team, logo: undefined });
		for (const name of ["mat", "courtPaint", "gymPad"]) {
			assert.property(look.colors, name);
		}
	});
	test("has whoever is hurt in, a few more, the trainers with them", () => {
		for (const seed of ["1|recovery|7", "2|allStarBreak|9", "5|recovery|3"]) {
			const staged = stageTraining({ room, players, team, seed });
			const at = staged.moment(0, () => body).players;
			const men = at.map((p) => p.pid);
			// (The hurt man in, 5 to 8 of them in all.)
			assert.include(men, 114, seed);
			assert.isAtLeast(men.length, 5, seed);
			assert.isAtMost(men.length, 8, seed);
			// Nobody on another; inside the walls.
			const R = trainingRoom(room);
			const crew = staged.castAt!(0);
			const all = [...at, ...crew];
			for (const [i, p] of all.entries()) {
				assert.isTrue(p.x > R.x0 && p.x < R.x1, `${seed} ${p.pid}`);
				assert.isTrue(p.y > R.y0 && p.y < R.y1, `${seed} ${p.pid}`);
				for (const q of all.slice(i + 1)) {
					assert.isAbove(
						Math.hypot(p.x - q.x, p.y - q.y),
						1.2,
						`${seed} ${p.pid} ${q.pid}`,
					);
				}
			}
			// The hurt man up on a table, his legs out along it, a trainer at
			// his ankle - from the table's side, not from in front of him.
			const tables = room.spots.filter((s) => s.kind === 0);
			const hurt = at.find((p) => p.pid === 114)!;
			assert.isTrue(
				tables.some((s) => Math.hypot(hurt.x - s.x, hurt.y - s.y) < 3),
				seed,
			);
			assert.isAbove(hurt.z, 0.6, seed);
			const his = crew.find((p) => p.tends?.pid === 114)!;
			const dx = his.x - hurt.x;
			const dy = his.y - hurt.y;
			const aside = Math.abs(dy * Math.cos(hurt.yaw) - dx * Math.sin(hurt.yaw));
			assert.isAbove(aside, 1.5, seed);
			assert.isAtLeast(crew.length, 2, seed);
			assert.deepStrictEqual(
				stageTraining({ room, players, team, seed })
					.moment(0, () => body)
					.players.map((p) => [p.pid, p.x, p.y]),
				at.map((p) => [p.pid, p.x, p.y]),
			);
			goesRound(staged);
			// The camera inside the room, all the way round.
			for (let t = 0; t < DAY_LOOP; t += 500) {
				for (const narrow of [false, true]) {
					const cam = staged.aim(
						t,
						narrow,
						staged.moment(t, () => body),
					).rig.at!;
					assert.isTrue(cam.x > R.x0 + 1 && cam.x < R.x1 - 1, `x at ${t}`);
					assert.isTrue(cam.y > R.y0 + 1 && cam.y < R.y1 - 1, `y at ${t}`);
					assert.isTrue(cam.z > 2 && cam.z < R.h - 1, `z at ${t}`);
				}
			}
		}
	});
});

describe("the war room", () => {
	let room: Room;
	beforeAll(async () => {
		room = await roomOf("warroom");
	});
	const days: WarDay[] = ["deadline", "lottery", "draft", "freeAgency"];
	const staged = (day: WarDay) =>
		stageWarRoom({ room, team: { tid: 3, ...team }, day, seed: `3|${day}|7` });
	test("is the war room on the days its work is done there", () => {
		const day = (kind: TeamDay["kind"]): TeamDay => ({ kind, tid: 3 });
		for (const kind of [
			"tradeDeadline",
			"draftLottery",
			"draft",
			"freeAgency",
		] as const) {
			assert.strictEqual(sceneOf(day(kind), "on"), "warRoom", kind);
		}
		assert.strictEqual(warDayOf("tradeDeadline"), "deadline");
		assert.strictEqual(warDayOf("draftLottery"), "lottery");
		assert.strictEqual(warDayOf("draft"), "draft");
		assert.strictEqual(warDayOf("freeAgency"), "freeAgency");
		// (Looked at on any other day, for testing: as it would be then.)
		assert.strictEqual(warDayOf("plane"), "deadline");
		assert.strictEqual(warDayOf("workouts"), "freeAgency");
		assert.isTrue(warNight("draft") && warNight("lottery"));
		assert.isFalse(warNight("deadline") || warNight("freeAgency"));
	});
	test("is all there", () => {
		whole(room, WAR_STYLE);
		const count = (kind: number) =>
			room.spots.filter((s) => s.kind === kind).length;
		assert.deepStrictEqual(
			[0, 1, 2, 3, 4, 5, 6].map(count),
			[14, 4, 2, 1, 1, 1, 1],
		);
		assert.deepStrictEqual(
			room.slots.map((s) => `${s.kind} ${s.index}`).toSorted(),
			["board 0", "screen 0", "screen 1", "screen 2", "screen 3", "sheet 0"],
		);
	});
	test("leaves the caps out but on draft night, the pizza but then and at the deadline", () => {
		const hide = (day: WarDay, season?: number) =>
			warLook({
				room,
				team: { tid: 3, ...team },
				players: [],
				boards: undefined,
				logo: undefined,
				day,
				...(season === undefined ? {} : { season }),
				seed: "3|7",
			}).hide;
		// (The old TV on its cart, group 6, never now.)
		assert.strictEqual(hide("draft"), 32);
		assert.strictEqual(hide("deadline"), 32 + 1);
		assert.strictEqual(hide("lottery"), 32 + 3);
		assert.strictEqual(hide("freeAgency"), 32 + 3);
		// Nothing from after its time: the laptops (group 3) till 1995, the
		// flat TVs (4, 5) till 2000 - the old one then - the phones on the
		// table (7) till 2007.
		assert.strictEqual(hide("draft", 2007), 32);
		assert.strictEqual(hide("draft", 2006), 32 + 64);
		assert.strictEqual(hide("draft", 1999), 4 + 8 + 16 + 64 - 4);
		assert.strictEqual(hide("draft", 1994), 4 + 8 + 16 + 64);
		// (Each of those groups is in the room.)
		const bytes = new Uint8Array(room.pos.buffer);
		const groups = new Set<number>();
		for (let i = 0; i < room.points; i++) {
			groups.add(bytes[i * 8 + 7]!);
		}
		for (const g of [1, 2, 3, 4, 5, 6, 7]) {
			assert.isTrue(groups.has(g), `group ${g}`);
		}
	});
	test("has its front office in it, in the room, nobody on anybody", () => {
		const [hx = 0, hy = 0, h = 0, tx = 0, ty = 0] = room.anchors;
		const body = bodyOf(72, 190);
		for (const day of days) {
			const s = staged(day);
			// (Nobody of the team's men; the coach and the front office.)
			assert.strictEqual(s.seated.length, 0);
			const pids = s.cast!.map((m) => m.pid);
			assert.include(pids, -11);
			assert.include(pids, FRONT_PID);
			assert.isAtLeast(pids.length, day === "draft" ? 12 : 8, day);
			for (let t = 0; t < DAY_LOOP; t += 1000) {
				const at = s.castAt!(t);
				assert.strictEqual(at.length, pids.length);
				for (const [i, p] of at.entries()) {
					for (const v of [p.x, p.y, p.z, p.yaw, p.phase]) {
						assert.isTrue(Number.isFinite(v), `${p.pid} at ${t}`);
					}
					assert.isBelow(Math.abs(p.x), hx - 0.8, `${day} ${p.pid}`);
					assert.isBelow(Math.abs(p.y), hy - 0.8, `${day} ${p.pid}`);
					// (Not on the table.)
					assert.isFalse(
						Math.abs(p.x) < tx + 0.2 && Math.abs(p.y) < ty + 0.2,
						`${day} ${p.pid} at ${t}`,
					);
					for (const q of at.slice(i + 1)) {
						assert.isAbove(
							Math.hypot(p.x - q.x, p.y - q.y),
							1.4,
							`${day} ${p.pid} ${q.pid} at ${t}`,
						);
					}
				}
			}
			// The camera in the room, under its ceiling, all the way round.
			for (let t = 0; t < DAY_LOOP; t += 500) {
				for (const narrow of [false, true]) {
					const { shot, rig } = s.aim(
						t,
						narrow,
						s.moment(t, () => body),
					);
					for (const v of [shot.x, shot.y, shot.width]) {
						assert.isTrue(Number.isFinite(v));
					}
					const c = rig.at!;
					assert.isBelow(Math.abs(c.x), hx - 0.4, `${day} x at ${t}`);
					assert.isBelow(Math.abs(c.y), hy - 0.4, `${day} y at ${t}`);
					assert.isTrue(c.z > 3 && c.z < h - 1, `${day} z at ${t}`);
				}
			}
		}
	});
	test("has the general manager on his phone, but at the table on draft night", () => {
		const gm = (day: WarDay) =>
			staged(day).castAt!(5000).find((p) => p.pid === FRONT_PID)!;
		assert.isBelow(gm("draft").x, -9);
		assert.isAbove(Math.abs(gm("deadline").y), 5);
		assert.isAbove(Math.abs(gm("freeAgency").y), 5);
	});
	test("claps the pick in on draft night, the room as one", () => {
		const s = staged("draft");
		const mid = (WAR_CLAP[0] + WAR_CLAP[1]) / 2;
		for (const p of s.castAt!(mid)) {
			assert.include(["tableClap", "clap"], p.anim, `${p.pid}`);
		}
		for (const p of s.castAt!(WAR_CLAP[0] - 3000)) {
			assert.notInclude(["tableClap", "clap"], p.anim, `${p.pid}`);
		}
		for (const p of staged("deadline").castAt!(mid)) {
			assert.notInclude(["tableClap", "clap"], p.anim, `${p.pid}`);
		}
	});
});

describe("the exit interviews", () => {
	let room: Room;
	beforeAll(async () => {
		room = await roomOf("podium");
	});
	const staged = (n = players.length) =>
		stagePodium({
			room,
			players: players.slice(0, n),
			team: { tid: 3, ...team },
			season: 2026,
			seed: "3|exitInterviews||",
		});
	// (Its two chairs at the table.)
	const chairs = () => room.spots.filter((s) => s.kind === 0);
	const inChair = (p: { x: number; y: number }) =>
		chairs().findIndex((c) => Math.hypot(p.x - c.x, p.y - c.y) < 0.6);
	test("is the press room the morning after its season", () => {
		const day: TeamDay = { kind: "exitInterviews", tid: 3 };
		assert.strictEqual(sceneOf(day, "on"), "podium");
		assert.strictEqual(sceneOf({ kind: "plane", tid: 3 }, "podium"), "podium");
	});
	test("is all there", () => {
		whole(room, PODIUM_STYLE);
		const count = (kind: number) =>
			room.spots.filter((s) => s.kind === kind).length;
		assert.deepStrictEqual(
			[0, 1, 2, 3, 4, 5, 6, 7].map(count),
			[2, 40, 4, 1, 1, 1, 1, 1],
		);
		assert.deepStrictEqual(
			room.slots.map((s) => `${s.kind} ${s.index}`).toSorted(),
			["backdrop 0", "skirt 0"],
		);
		const look = podiumLook({
			room,
			team: { tid: 3, ...team },
			logo: undefined,
		});
		for (const name of ["accent", "backdrop", "skirt", "micFlag"]) {
			assert.match(look.colors[name]!, /^#[\da-f]{6}$/, name);
		}
	});
	test("has its best player at the table, then another, then the general manager and the coach", () => {
		const s = staged();
		const body = bodyOf(78, 215);
		const at = (t: number) => s.moment(t, () => body).players;
		const crewAt = (t: number) => s.castAt!(t);
		const best = players.toSorted((a, b) => b.ovr - a.ovr)[0]!;
		// (Only the two of them of the team's men.)
		assert.strictEqual(s.seated.length, 2);
		assert.include(s.seated, best.pid);
		const sat = (t: number) => [
			...at(t)
				.filter((p) => inChair(p) >= 0)
				.map((p) => p.pid),
			...crewAt(t)
				.filter((p) => inChair(p) >= 0)
				.map((p) => p.pid),
		];
		assert.deepStrictEqual(sat(5000), [best.pid]);
		const second = sat(30_000);
		assert.strictEqual(second.length, 1);
		assert.notStrictEqual(second[0], best.pid);
		assert.include(s.seated, second[0]);
		assert.sameMembers(sat(50_000), [-11, -61]);
		// A man not on yet is out of the room.
		const [hx = 0, hy = 0, h = 0] = room.anchors;
		for (const p of at(50_000)) {
			assert.isBelow(p.y, -hy, `${p.pid}`);
		}
		// Everybody else in the room all the minute, nobody on anybody, the
		// camera in it too.
		for (let t = 0; t < DAY_LOOP; t += 1000) {
			const here = [...at(t), ...crewAt(t)].filter((p) => p.y > -hy);
			for (const [i, p] of here.entries()) {
				for (const v of [p.x, p.y, p.z, p.yaw, p.phase]) {
					assert.isTrue(Number.isFinite(v), `${p.pid} at ${t}`);
				}
				assert.isBelow(Math.abs(p.x), hx - 0.5, `${p.pid}`);
				assert.isBelow(p.y, hy - 0.5, `${p.pid}`);
				for (const q of here.slice(i + 1)) {
					assert.isAbove(
						Math.hypot(p.x - q.x, p.y - q.y),
						1.3,
						`${p.pid} ${q.pid} at ${t}`,
					);
				}
			}
			for (const narrow of [false, true]) {
				const { shot, rig } = s.aim(
					t,
					narrow,
					s.moment(t, () => body),
				);
				assert.isTrue(Number.isFinite(shot.width));
				const c = rig.at!;
				assert.isBelow(Math.abs(c.x), hx - 0.4, `x at ${t}`);
				assert.isBelow(Math.abs(c.y), hy - 0.4, `y at ${t}`);
				assert.isTrue(c.z > 3 && c.z < h - 1, `z at ${t}`);
			}
		}
	});
	test("has the reporters asking, one at a time, the man at the table listening", () => {
		const s = staged();
		const reporters = (t: number) =>
			s.castAt!(t).filter((p) => p.pid <= REPORTER_PID && p.pid > -131);
		assert.isAtLeast(reporters(0).length, 13);
		assert.isAtMost(reporters(0).length, 17);
		let asked = 0;
		for (let t = 0; t < DAY_LOOP; t += 250) {
			const asking = reporters(t).filter((p) => p.anim === "sitTalk");
			assert.isAtMost(asking.length, 1, `at ${t}`);
			if (asking.length > 0) {
				asked += 1;
				const body = bodyOf(78, 215);
				for (const p of [
					...s.moment(t, () => body).players,
					...s.castAt!(t).filter((p) => p.pid === -11 || p.pid === -61),
				]) {
					if (inChair(p) >= 0) {
						assert.match(p.anim, /^sitMic(Listen|Back)$/, `${p.pid} at ${t}`);
					}
				}
			}
		}
		assert.isAtLeast(asked, 20);
	});
	test("still goes round with one player, or none", () => {
		for (const n of [0, 1]) {
			const s = staged(n);
			assert.strictEqual(s.seated.length, n);
			const sat = s.castAt!(55_000)
				.filter((p) => inChair(p) >= 0)
				.map((p) => p.pid);
			assert.sameMembers(sat, [-11, -61]);
		}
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
			assert.notStrictEqual(hurt.z, 0);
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

describe("practice on the road, in a college's gym", () => {
	let room: Room;
	beforeAll(async () => {
		room = await roomOf("roadgym");
	});
	const men: GymPlayer[] = players.map((p, i) => ({
		pid: p.pid,
		pos: ["PG", "SG", "SF", "PF", "C"][i % 5]!,
		hurt: !!p.hurt,
	}));
	const body = bodyOf(78, 215);
	test("is all there", () => {
		whole(room, ROAD_GYM_STYLE);
		assert.strictEqual(room.spots.filter((s) => s.kind === 0).length, 14);
		for (const kind of [1, 2, 3]) {
			assert.strictEqual(room.spots.filter((s) => s.kind === kind).length, 1);
		}
		for (const kind of ["screen", "plate", "mural", "board"] as const) {
			assert.strictEqual(room.slots.filter((s) => s.kind === kind).length, 1);
		}
		const floor = ROAD_GYM_STYLE.floor!;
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
		// (No windows: their band over the roof.)
		assert.isAbove(hall.windows[0], room.anchors[4]!);
	});
	test("has them at practice as at home, the camera in the hall all the way round", () => {
		const staged = stageGym({
			room,
			players: men,
			team,
			day: "practice",
			seed: "1|practice|7",
		});
		assert.strictEqual(staged.seated.length, 15);
		const [x0, x1, y0, y1] = ROAD_GYM_STYLE.floor!.hall(room.anchors).box;
		const top = ROAD_GYM_STYLE.floor!.hall(room.anchors).lamps.z;
		for (let t = 0; t < DAY_LOOP; t += 500) {
			const m = staged.moment(t, () => body);
			for (const p of m.players) {
				for (const v of [p.x, p.y, p.z, p.yaw, p.phase]) {
					assert.isTrue(Number.isFinite(v), `${p.pid} at ${t}`);
				}
			}
			for (const narrow of [false, true]) {
				const at = staged.aim(t, narrow, m).rig.at!;
				assert.isTrue(at.x > x0 + 1 && at.x < x1 - 1, `x at ${t}`);
				assert.isTrue(at.y > y0 + 1 && at.y < y1 - 1, `y at ${t}`);
				assert.isTrue(at.z > 1 && at.z < top - 2, `z at ${t}`);
			}
		}
	});
	test("is the same school in a city every time, its court without names", () => {
		assert.deepStrictEqual(hostOf("Denver"), hostOf("Denver"));
		assert.strictEqual(hostOf("Denver").name, "DENVER");
		const colors = new Set(
			["Denver", "Utah", "Boston", "Miami", "Chicago", "Seattle", "Dallas"].map(
				(c) => hostOf(c).dark,
			),
		);
		assert.isAbove(colors.size, 2);
		// (Never in the visitors' own colors.)
		const theirs = [hostOf("Denver").dark, hostOf("Denver").bright, "#ffffff"];
		const other = hostOf("Denver", theirs as [string, string, string]);
		assert.notStrictEqual(other.dark, hostOf("Denver").dark);
		assert.notStrictEqual(other.bright, hostOf("Denver").bright);
		const court = hostCourt(hostOf("Denver"));
		assert.isTrue(court.hideRailText);
		assert.isString(court.logoURL);
		assert.isUndefined(court.centerText);
		const look = roadGymLook({
			room,
			host: hostOf("Denver"),
			colors: team.colors,
			seed: "1|practice|7",
		});
		assert.strictEqual(look.colors.lower, hostOf("Denver").dark);
		assert.strictEqual(look.colors.band, hostOf("Denver").bright);
	});
});

describe("what they practice in", () => {
	test("says the team's own name, whosever gym it is in", () => {
		const look = {
			kit: {},
			jerseyNumber: "42",
			lastName: "Man",
			wordmark: "MEMPHIS",
		} as unknown as Look;
		const own = { ...team, name: "Celtics", region: "Boston" };
		for (let pid = 1; pid <= 12; pid++) {
			const worn = practiceDress(pid, "1|practice|7", own, look);
			assert.strictEqual(worn.wordmark, "Celtics");
			assert.strictEqual(worn.jerseyNumber, "42");
			assert.strictEqual(worn.lastName, "");
		}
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

describe("the road gym's college court", () => {
	test("is the school's colors on a college floor, none of an arena floor's pictures", () => {
		const c = practiceCourt(
			{
				floorImageURL: "https://example.com/floor.jpg",
				floorLines: "picture",
				sidelineImageURL: "https://example.com/side.png",
				lines: "#ffffff",
			},
			["#007a33", "#ba9653", "#ffffff"],
		);
		assert.isUndefined(c.floorImageURL);
		assert.isUndefined(c.floorLines);
		assert.isUndefined(c.sidelineImageURL);
		assert.strictEqual(c.lines, "#ffffff");
		assert.strictEqual(c.paint, "#007a33");
		assert.strictEqual(c.apron, "#007a33");
	});

	test("keeps a court's own paint and apron", () => {
		const c = practiceCourt({ paint: "#123456", apron: "#654321" }, [
			"#007a33",
			"#ba9653",
			"#ffffff",
		]);
		assert.strictEqual(c.paint, "#123456");
		assert.strictEqual(c.apron, "#654321");
	});

	test("draws white lines over a lane painted the lines' color", () => {
		const c = practiceCourt({ lines: "#7a1f2b" }, [
			"#7a1f2b",
			"#d8b26a",
			"#fff",
		]);
		assert.strictEqual(c.paint, "#7a1f2b");
		assert.isUndefined(c.lines);
	});
});
