import { schoolTid } from "../../../../common/college.ts";
import { BUILT_IN_ABBREVS } from "../../../../common/collegeLogo.ts";
import { COLLEGE_CONFERENCES } from "../../../../common/collegeSchools.ts";
import { gameBowlKey, gameVenueName, homeLeftOf } from "./neutralSite.ts";
import { assert, describe, test, vi } from "vitest";
import { COLLEGE_ARENA_TIERS } from "../../../../common/collegeArenas.ts";
import type { SchoolArena } from "../../../../common/types.ts";
import { fanLooks, paintFanPool, seatCrowd } from "./bowlFans.ts";
import { barnStudents } from "./barnStudents.ts";
import { FLOOR_EDGE, RIBBON_SCORE_FT } from "./arena.ts";
import {
	ARENA_BOWLS,
	arenaBowlKey,
	builtAs,
	COLLEGE_BOWLS,
	buildingColors,
	buildingBoard,
	buildingFloor,
	homeBenchLeft,
	ceilingOver,
	overCeiling,
	roofOver,
	collegeBowlKey,
	collegeBuilding,
	DEFAULT_ARENA,
	BOWL_MATERIALS,
	type BowlMaterial,
	type Bowl,
	bowlEndsBack,
	bowlMatrix,
	bowlProject,
	floorCorner,
	loadBowl,
	loadBowlSeats,
	ownArena,
	parseBowl,
} from "./bowlData.ts";
import { BATTEN_DROP, nearShown, outOfSight, scoreCorners } from "./bowlGl.ts";
import {
	MAIN_RIG,
	makeCamera,
	project,
	REPLAY_RIG,
	type Rig,
	type Shot,
} from "./camera.ts";

describe("the bowl's camera", () => {
	test("puts the floor where the game does, upright or not", () => {
		for (const rig of [MAIN_RIG, REPLAY_RIG]) {
			for (const [w, h] of [
				[536, 302],
				[561, 422],
			] as const) {
				const cam = makeCamera({ x: 30, width: 70, y: 22 }, w, h, rig);
				const m = bowlMatrix(cam);
				const flat = bowlMatrix({ ...cam, upright: false });
				for (const p of [
					{ x: -13, y: -12, z: 0 },
					{ x: 107, y: 62, z: 0 },
					{ x: 47, y: 25, z: 0 },
					{ x: -13, y: 40, z: 0 },
				]) {
					const want = project(cam, p);
					for (const mm of [m, flat]) {
						const got = bowlProject(mm, cam, p);
						assert.closeTo(got.x, want.x, 1e-3);
						assert.closeTo(got.y, want.y, 1e-3);
						assert.closeTo(got.depth, want.depth, 1e-3);
					}
				}
				// (Up off the floor, as the camera has it.)
				const up = { x: 20, y: -30, z: 25 };
				const got = bowlProject(m, cam, up);
				assert.closeTo(got.x, project(cam, up).x, 1e-3);
				assert.closeTo(got.y, project(cam, up).y, 1e-3);
			}
		}
	});
});

// The bowl as bowl.py exports it.
const load = async (file = "bowl.bin") => {
	const fs = await import(/* @vite-ignore */ "node:fs" as string);
	const buf: Uint8Array = fs.readFileSync(`public/img/arena/${file}`);
	return parseBowl(
		buf.buffer.slice(
			buf.byteOffset,
			buf.byteOffset + buf.byteLength,
		) as ArrayBuffer,
	);
};

describe("The Barn", () => {
	test("Minneapolis exhibitions without a gate record keep the school venue", () => {
		const sid = BUILT_IN_ABBREVS.indexOf("MIN");
		assert.isAtLeast(sid, 0);
		const school = COLLEGE_CONFERENCES.flatMap(c => c.schools)[sid]!;
		const home = { ...school, tid: schoolTid(sid) };
		assert.equal(gameBowlKey(home, 2027, undefined), "barn");
		assert.equal(gameBowlKey({ ...school, sid }, 2027, undefined), "barn");
		assert.deepEqual(homeLeftOf(home, { season: 2027 }), { homeLeft: true });
		assert.equal(gameVenueName(home, 2027, undefined)?.city, "Minneapolis");
		assert.equal(gameVenueName(home, 2026, undefined)?.name, "Williams Arena");
		assert.equal(
			gameVenueName(home, 2027, undefined)?.name,
			"The Barn by Blue Cross and Blue Shield of Minnesota",
		);
		assert.isUndefined(gameVenueName(home, 2025, undefined));
		assert.notEqual(gameBowlKey({ ...school, sid: sid + 1 }, 2027, undefined), "barn");
		assert.notEqual(gameBowlKey(school, 2027, undefined), "barn");
		assert.notEqual(arenaBowlKey(home, 2027, { sid, seats: 7201 }), "barn");
	});

	test("press seats stay seated without changing adjacent fans or attendance", async () => {
		const bowl = await load("bowl-barn-deck.bin");
		const seed = "press";
		const looks = fanLooks(undefined, undefined, seed, undefined, false);
		const pool = paintFanPool(looks);
		const regular = seatCrowd(bowl, looks, pool, seed, false);
		const home = seatCrowd(bowl, looks, pool, seed, false, undefined, undefined, true);
		assert.deepEqual(home.wants, regular.wants);
		let press = 0;
		for (let i = 0; i < bowl.seat.length; i += 4) {
			const x = bowl.seat[i]! * bowl.unit;
			const y = bowl.seat[i + 1]! * bowl.unit;
			const z = bowl.seat[i + 2]! * bowl.unit;
			if (z < bowl.anchors.upperFront) continue;
			// The baked aisle leaves x-y = -9 clear across these rows.
			if (x < 0 && y < 0 && x - y < -9 && bowl.seat[i + 3] === 8192) {
				press++;
				assert.equal(home.seat[i + 2], 65535);
				assert.equal(home.seat[i + 3]! & 12, 0);
				const person = looks[home.seat[i]!]!;
				assert.isFalse(person.homeFan || !!person.roadFan || person.kid);
			} else {
				assert.deepEqual(home.seat.slice(i, i + 4), regular.seat.slice(i, i + 4));
			}
		}
		assert.equal(press, 115);
	});

	test("both Barn lofts have low guards and stepped seating above the gallery", async () => {
		for (const file of ["bowl-barn.bin", "bowl-barn-deck.bin"]) {
			const bowl = await load(file);
			for (const side of [-1, 1]) {
				const backs = new Set<number>();
				let guard = false;
				for (let i = 0; i < bowl.points; i++) {
					const depth = side * (bowl.pos[3 * i + 1]! * bowl.unit - 25);
					const z = bowl.pos[3 * i + 2]! * bowl.unit;
					if (depth < 99.9 || z < 50) continue;
					const mat = BOWL_MATERIALS[bowl.lightMat[4 * i + 3]!];
					if (mat === "rail" && Math.abs(depth - 100) < 0.1) {
						assert.isAtMost(z, 54 + bowl.unit);
						guard = true;
					}
					if (mat === "trim" && depth > 102 && depth < 104.9) {
						backs.add(Math.round(2 * z) / 2);
					}
					assert.notEqual(mat, "glass");
				}
				assert.isTrue(guard);
				assert.isTrue(backs.has(54) && backs.has(55.5));
			}
		}
	});

	test("the raised floor retains the flat bowl's seat locations, headings and tiers", async () => {
		const flat = await load("bowl-barn.bin");
		const raised = await load("bowl-barn-deck.bin");
		assert.equal(raised.unit, flat.unit);
		assert.equal(raised.anchors.upperFront, flat.anchors.upperFront);
		assert.equal(raised.seats, flat.seats);
		assert.isTrue(raised.seat.every((value, i) => value === flat.seat[i]));
		for (let i = 3; i < raised.seatLight.length; i += 4) {
			assert.equal(raised.seatLight[i], flat.seatLight[i]);
		}
	});

	test("the Barnyard draws home supporters only in the lower student end", async () => {
		const bowl = await load("bowl-barn.bin");
		const looks = [false, true, true, false].map(homeFan => ({ homeFan, kid: false }));
		const child = { homeFan: true, kid: true };
		const mixed = barnStudents(bowl, [child, ...looks, child], true);
		const pick = barnStudents(bowl, looks, false);
		const playoff = barnStudents(bowl, looks, true);
		let students = 0;
		for (let i = 0; i < bowl.seat.length; i += 4) {
			const x = bowl.seat[i]! * bowl.unit;
			const z = bowl.seat[i + 2]! * bowl.unit;
			const angle = bowl.seat[i + 3]!;
			const facing = Math.cos((angle / 32767) * Math.PI);
			const section = Math.abs(angle) === 32767 && z < bowl.anchors.upperFront;
			if (section) {
				students++;
				assert.equal(mixed(0, x, z, facing), 2);
				assert.equal(mixed(5, x, z, facing), 3);
			}
			assert.strictEqual(pick(0, x, z, facing), section ? 1 : 0);
			assert.strictEqual(playoff(0, x, z, facing), section ? 1 : 0);
			assert.strictEqual(playoff(3, x, z, facing), section ? 2 : 3);
		}
		assert.isAbove(students, 0);
	});

	test("both midcourt blocks span the center line between the aisles", async () => {
		const bowl = await load("bowl-barn.bin");
		const rows = [new Map<number, Set<number>>(), new Map<number, Set<number>>()];
		for (let i = 0; i < bowl.seats; i++) {
			if (bowl.seatLight[4 * i + 3] !== 3) {
				continue;
			}
			const x = bowl.seat[4 * i]! * bowl.unit - 47;
			const y = bowl.seat[4 * i + 1]! * bowl.unit - 25;
			const z = bowl.seat[4 * i + 2]!;
			const bank = rows[y < 0 ? 0 : 1]!;
			const row = bank.get(z) ?? new Set<number>();
			row.add(x);
			bank.set(z, row);
		}
		for (const bank of rows) {
			assert.strictEqual(bank.size, 7);
			assert.isTrue([...bank.values()].some((row) => row.has(0)));
			for (const row of bank.values()) {
				for (const x of row) {
					assert.isTrue(row.has(-x));
				}
			}
		}
	});

	test("the seat picker and game fetch the revised student end together", async () => {
		const fs = await import(/* @vite-ignore */ "node:fs" as string);
		const key = arenaBowlKey({ abbrev: "MIN", region: "Minnesota" }, 2026, {
			seats: 14625,
		});
		const asked: string[] = [];
		vi.stubGlobal("fetch", async (url: string) => {
			asked.push(url);
			const bytes = fs.readFileSync(`public${url.split("?")[0]}`);
			return { ok: true, arrayBuffer: async () => new Uint8Array(bytes).buffer };
		});
		try {
			const picker = await loadBowlSeats(key);
			const game = await loadBowl(key);
			const bin = "/img/arena/bowl-barn-deck.bin?v=3";
			assert.deepEqual(asked, [bin, bin]);
			assert.strictEqual(
				game?.light,
				"/img/arena/bowl-barn-deck-light.webp?v=3",
			);
			assert.strictEqual(game?.seats, picker.seats);
			// The game groups seats into draw chunks. Compare locations
			// and directions independently of the order on the card.
			const places = (seat: Int16Array) =>
				Array.from({ length: seat.length / 4 }, (_, i) =>
					seat.subarray(i * 4, i * 4 + 4).join(","),
				).sort();
			assert.deepEqual(places(game!.seat), places(picker.seat));
			assert.isTrue(game?.homeLeft);
		} finally {
			vi.unstubAllGlobals();
		}
	});

	test("limits the last two student rows to the outer wedges", async () => {
		const bowl = await load("bowl-barn.bin");
		const rows = new Set<number>();
		const rear = [new Set<number>(), new Set<number>()];
		for (let i = 0; i < bowl.seats; i++) {
			const x = bowl.seat[4 * i]! * bowl.unit;
			const y = bowl.seat[4 * i + 1]! * bowl.unit - 25;
			const z = bowl.seat[4 * i + 2]! * bowl.unit;
			// Only the lower end bank faces straight back toward midcourt.
			const angle = (bowl.seat[4 * i + 3]! / 32767) * Math.PI;
			if (x > 94 && z < bowl.anchors.upperFront && Math.cos(angle) < -0.99) {
				rows.add(Math.round(z * 10));
				if (x > 47 + 129) {
					assert.isAbove(Math.abs(y), 30);
					rear[y < 0 ? 0 : 1]!.add(Math.round(z * 10));
				}
			}
		}
		assert.strictEqual(rows.size, 34);
		assert.deepEqual(rear.map((bank) => bank.size), [2, 2]);
	});

	test("keeps Minnesota’s college building separate from the pro team and custom venues", () => {
		const home = { abbrev: "MIN", region: "Minnesota" };
		const school = { seats: 14625, sid: 3 };
		assert.strictEqual(arenaBowlKey(home, 2026, school), "barn");
		assert.strictEqual(arenaBowlKey(home, 2026), "minnesota");
		assert.strictEqual(
			arenaBowlKey(home, 2026, {
				...school,
				own: { building: "knight", paint: { boxFront: "#164235" } },
			}).split("|")[0],
			"knight",
		);
		assert.notStrictEqual(collegeBowlKey(14625, 3), "barn");
		assert.isTrue(homeBenchLeft("barn"));
		assert.strictEqual(buildingBoard("barn"), "barn");
		assert.strictEqual(buildingFloor("barn")?.side, 7.5);
	});

	test("keeps Minnesota gallery spectators clear of the four steel posts", async () => {
		const bowl = await load("bowl-barn.bin");
		let closest = Infinity;
		for (let i = 0; i < bowl.seats; i++) {
			const z = bowl.seat[4 * i + 2]! * bowl.unit;
			if (z <= bowl.anchors.upperFront) {
				continue;
			}
			const x = bowl.seat[4 * i]! * bowl.unit;
			const y = bowl.seat[4 * i + 1]! * bowl.unit;
			const dx = Math.abs(x - 47) - 120;
			const dy = Math.abs(y - 25) - 67;
			closest = Math.min(closest, Math.hypot(dx, dy));
		}
		// Post radius plus half a bench pitch, allowing for packed coordinates.
		assert.isAtLeast(closest, 0.6 + 1.55 / 2 - bowl.unit);
		assert.isBelow(closest, Infinity);
	});

	test("loads both banks with room for the floor and gallery", async () => {
		const bowl = await load("bowl-barn.bin");
		const { x0, x1, y0, y1, corner, upperFront } = bowl.anchors;
		let above = 0;
		for (let i = 0; i < bowl.seats; i++) {
			const x = bowl.seat[4 * i]! * bowl.unit;
			const y = bowl.seat[4 * i + 1]! * bowl.unit;
			const z = bowl.seat[4 * i + 2]! * bowl.unit;
			if (z > upperFront) {
				above++;
			}
			// The front turns around the four corners of the floor.
			const dx = Math.max(x0 + corner - x, x - (x1 - corner), 0);
			const dy = Math.max(y0 + corner - y, y - (y1 - corner), 0);
			assert.isAtLeast(Math.hypot(dx, dy), corner);
		}
		assert.isAbove(above, 0);
		assert.isBelow(above, bowl.seats);
		assert.isAbove(ceilingOver(bowl), bowl.anchors.upperTop);
	});
});

describe("the suites", () => {
	test("lit from in them, every room as wide as a real one round the corners too", async () => {
		const bowl = await load();
		const of = (m: BowlMaterial) => BOWL_MATERIALS.indexOf(m);
		// (The light a point has, as the card draws it.)
		const light = (i: number) =>
			((bowl.lightMat[i * 4]! / 255) ** 2 +
				(bowl.lightMat[i * 4 + 1]! / 255) ** 2 +
				(bowl.lightMat[i * 4 + 2]! / 255) ** 2) *
			(bowl.brightest / 3);
		const sum = new Map<number, [number, number]>();
		const lamps: [number, number, number][] = [];
		for (let i = 0; i < bowl.points; i++) {
			const m = bowl.lightMat[i * 4 + 3]!;
			assert.isBelow(m, BOWL_MATERIALS.length);
			const [t, n] = sum.get(m) ?? [0, 0];
			sum.set(m, [t + light(i), n + 1]);
			if (m === of("suiteLight")) {
				lamps.push([
					bowl.pos[i * 3]! * bowl.unit,
					bowl.pos[i * 3 + 1]! * bowl.unit,
					bowl.pos[i * 3 + 2]! * bowl.unit,
				]);
			}
		}
		const mean = (m: BowlMaterial) => {
			const [t, n] = sum.get(of(m)) ?? [0, 0];
			return n ? t / n : 0;
		};
		// (Their floors, walls and counters lit by their own lights: before,
		// each was baked from behind, dark.)
		for (const m of [
			"suiteFloor",
			"suiteWall",
			"counter",
			"counterTop",
		] as const) {
			assert.isAbove(mean(m), 0.05, m);
		}
		// Each downlight has another a room's width away at most - none of
		// the corners' rooms ten times as wide as the rest.
		assert.isAbove(lamps.length, 500);
		let widest = 0;
		for (const a of lamps) {
			let near = Infinity;
			for (const b of lamps) {
				if (Math.abs(a[2] - b[2]) > 1) {
					continue;
				}
				const d = Math.hypot(a[0] - b[0], a[1] - b[1]);
				if (d > 1.5 && d < near) {
					near = d;
				}
			}
			widest = Math.max(widest, near);
		}
		assert.isBelow(widest, 9);
	});
});

describe("the score on the ribbon", () => {
	test("out of sight of the game's camera, in sight of the looks round the building", async () => {
		const bowl = await load();
		const corners = scoreCorners(bowl, RIBBON_SCORE_FT);
		const sight = (shot: Shot, rig: Rig) => {
			const cam = makeCamera(shot, 753, 566, rig);
			return !outOfSight(bowlMatrix({ ...cam, upright: false }), corners);
		};
		for (const x of [20, 47, 74]) {
			assert.isFalse(sight({ x, width: 46, y: 24 }, MAIN_RIG));
		}
		// (As scene.ts arenaAim has them: the whole arena from up high, and
		// low in the seats looking up.)
		assert.isTrue(sight({ x: 47, width: 158, y: -27 }, MAIN_RIG));
		assert.isTrue(
			sight(
				{ x: 47, width: 90, y: -14, z: 16 },
				{ back: 60, high: 22, slide: 0.5, upright: false },
			),
		);
	});
});

describe("the bowl all round", () => {
	test("its near side last, there for a camera that can see it", async () => {
		const bowl = await load();
		assert.isAbove(bowl.near.opaque, 1000);
		assert.isAbove(bowl.near.seats, 1000);
		assert.isBelow(bowl.near.seats, bowl.seats);
		// (The near side's triangles past its stands' front; the rest not -
		// all but the odd one: each face goes by its middle, and a triangle
		// of one along that line can have its middle either side.)
		const y = (i: number) => bowl.pos[i * 3 + 1]! * bowl.unit;
		const past = (from: number, to: number) => {
			let n = 0;
			for (let k = from; k < to; k += 3) {
				const cy =
					(y(bowl.index[k]!) + y(bowl.index[k + 1]!) + y(bowl.index[k + 2]!)) /
					3;
				n += cy > bowl.anchors.y1 + 0.5 ? 1 : 0;
			}
			return n / ((to - from) / 3);
		};
		const far = bowl.opaque - bowl.near.opaque;
		assert.isBelow(past(0, far), 0.01);
		assert.isAbove(past(far, bowl.opaque), 0.97);
		const seatY = (i: number) => bowl.seat[i * 4 + 1]! * bowl.unit;
		// (Each to the nearest sixteenth of a foot: one just past it can be
		// stored on it.)
		for (let i = 0; i < bowl.seats; i++) {
			if (i >= bowl.seats - bowl.near.seats) {
				assert.isAtLeast(seatY(i), bowl.anchors.y1 + 0.5);
			} else {
				assert.isAtMost(seatY(i), bowl.anchors.y1 + 0.5);
			}
		}
		// The broadcast's camera, up in the near stands looking out over the
		// floor, has none of it; one on the floor looking back at it does,
		// and one over them looking down at them.
		const main = makeCamera({ x: 47, width: 60, y: 24 }, 753, 566, MAIN_RIG);
		assert.isFalse(nearShown(main, bowl));
		const back = makeCamera({ x: 0, y: 25, z: 9, width: 40 }, 1280, 720, {
			back: 0,
			high: 0,
			slide: 1,
			upright: false,
			at: { x: 30, y: 2, z: 4 },
		});
		assert.isTrue(nearShown(back, bowl));
		const over = makeCamera({ x: 47, y: 75, z: 10, width: 60 }, 753, 566, {
			back: 0,
			high: 0,
			slide: 0,
			upright: false,
			at: { x: 47, y: 74, z: 80 },
		});
		assert.isTrue(nearShown(over, bowl));
	});

	test("the stands' light baked into a picture, the seats modeled", async () => {
		const bowl = await load();
		const lm = bowl.lm!;
		assert.strictEqual(lm.length, bowl.points * 2);
		const of = (m: BowlMaterial) => BOWL_MATERIALS.indexOf(m);
		let on = 0;
		for (let i = 0; i < bowl.points; i++) {
			const m = bowl.lightMat[i * 4 + 3]!;
			const none = lm[i * 2] === 65535;
			if (m === of("steel") || m === of("roof") || m === of("glass")) {
				assert.isTrue(none);
			}
			on += none ? 0 : 1;
		}
		assert.isAbove(on, bowl.points / 3);
		const sm = bowl.seatModel!;
		assert.strictEqual(sm.index.length % 3, 0);
		assert.isAbove(sm.index.length / 3, 12);
		for (const k of sm.index) {
			assert.isBelow(k, sm.pos.length / 3);
		}
		// (Its light about the seat's own - the probe at a fan's chest.)
		const mean =
			[...sm.shade].reduce((a, b) => a + b, 0) / sm.shade.length / 127.5;
		assert.isAbove(mean, 0.3);
		assert.isBelow(mean, 1.6);
	});
});

describe("the building round the stands", () => {
	test("a tunnel at the foot of every upper section, EXIT in each and in each lower tunnel, the banners' pipe where their cables end", async () => {
		const bowl = await load();
		const a = bowl.anchors;
		const of = (m: BowlMaterial) => BOWL_MATERIALS.indexOf(m);
		const at = (i: number) =>
			[0, 1, 2].map((k) => bowl.pos[i * 3 + k]! * bowl.unit) as [
				number,
				number,
				number,
			];
		const signs: [number, number, number][] = [];
		const lights: [number, number, number][] = [];
		let pipeTop = -Infinity;
		const banners = a.y0 - a.balcony - 18;
		for (let i = 0; i < bowl.points; i++) {
			const m = bowl.lightMat[i * 4 + 3]!;
			const p = at(i);
			if (
				m === of("exitSign") &&
				!signs.some((s) => Math.hypot(s[0] - p[0], s[1] - p[1]) < 2)
			) {
				signs.push(p);
			}
			if (m === of("tunnelLight")) {
				lights.push(p);
			}
			if (
				m === of("steel") &&
				Math.abs(p[1] - banners) < 0.3 &&
				p[2] > a.roof - 17 &&
				p[2] < a.roof - 15
			) {
				pipeTop = Math.max(pipeTop, p[2]);
			}
		}
		const upper = signs.filter((s) => s[2] > a.upperFront && s[2] < a.upperTop);
		const tunnels = signs.filter((s) => s[2] < a.ribbon1Bottom);
		assert.isAtLeast(upper.length, 24);
		assert.strictEqual(tunnels.length, 6);
		// (None up at the top of the upper deck: its way out is down at the
		// foot of it, as it is in the lower bowl.)
		assert.strictEqual(signs.filter((s) => s[2] >= a.upperTop).length, 0);
		// (Each hung just inside its tunnel's mouth, a tunnel's height over
		// the walkway along the front, its light strip down the ceiling
		// behind it.)
		for (const s of upper) {
			assert.closeTo(s[2], a.upperFront + 7.15, 0.3);
			assert.isTrue(
				lights.some(
					(d) =>
						Math.hypot(d[0] - s[0], d[1] - s[1]) < 12 &&
						d[2] > s[2] &&
						d[2] < s[2] + 1,
				),
			);
		}
		assert.closeTo(pipeTop, a.roof - BATTEN_DROP, 0.1);
	});

	test("the upper deck's rows unbroken but for their aisles, round the corners too", async () => {
		const bowl = await load();
		const u = bowl.unit;
		const rows = new Map<number, [number, number][]>();
		for (let i = 0; i < bowl.seats; i++) {
			if (bowl.seatLight[i * 4 + 3] !== 2) {
				continue;
			}
			const z = Math.round(bowl.seat[i * 4 + 2]! * u * 2);
			const row = rows.get(z) ?? [];
			row.push([bowl.seat[i * 4]! * u, bowl.seat[i * 4 + 1]! * u]);
			rows.set(z, row);
		}
		assert.isAtLeast(rows.size, 18);
		const low = [...rows.keys()].sort((p, q) => p - q).slice(0, 4);
		for (const [z, row] of rows) {
			row.sort(
				(p, q) =>
					Math.atan2(p[1] - 25, p[0] - 47) - Math.atan2(q[1] - 25, q[0] - 47),
			);
			let widest = 0;
			row.forEach((p, k) => {
				const q = row[(k + 1) % row.length]!;
				widest = Math.max(widest, Math.hypot(q[0] - p[0], q[1] - p[1]));
			});
			// (An aisle is under 7.5 ft between the seats either side of it,
			// a tunnel through the four rows at the foot of a section under
			// 12.5 - round the corners too: none sat on another there either.)
			assert.isBelow(widest, low.includes(z) ? 12.5 : 7.5);
			assert.isAbove(
				Math.min(
					...row.map((p, k) => {
						const q = row[(k + 1) % row.length]!;
						return Math.hypot(q[0] - p[0], q[1] - p[1]);
					}),
				),
				1.5,
			);
		}
	});
});

// A seat out on the floor behind a basket, inside the stands' front.
const onTheFloor = (bowl: Bowl, i: number) => {
	const x = bowl.seat[i * 4]! * bowl.unit;
	const y = bowl.seat[i * 4 + 1]! * bowl.unit;
	const a = bowl.anchors;
	const c = a.corner;
	const dx = Math.max(0, a.x0 + c - x, x - (a.x1 - c));
	const dy = Math.max(0, a.y0 + c - y, y - (a.y1 - c));
	return (x < 0 || x > 94) && Math.hypot(dx, dy) < c - 0.5;
};

describe("the real buildings", () => {
	test("the team that plays in one gets it, and in its older seasons; everyone else the first one built", () => {
		const bos = { abbrev: "BOS", region: "Boston" };
		assert.strictEqual(arenaBowlKey(bos, 2026), "garden");
		assert.strictEqual(arenaBowlKey(bos, 1996), "garden");
		assert.strictEqual(arenaBowlKey(bos, 1995), "bostonGarden84");
		assert.strictEqual(arenaBowlKey(bos, 1983), "bostonGarden");
		assert.strictEqual(arenaBowlKey(bos, 1969), "bostonGarden47");
		const chi = { abbrev: "CHI", region: "Chicago" };
		assert.strictEqual(arenaBowlKey(chi, 1995), "chicago");
		assert.strictEqual(arenaBowlKey(chi, 1994), "chicagoStadium");
		assert.strictEqual(arenaBowlKey(chi, 1985), "chicagoStadium76");
		assert.strictEqual(arenaBowlKey(chi, 1975), "chicagoStadium47");
		assert.strictEqual(
			arenaBowlKey({ abbrev: "CHS", region: "Chicago" }, 1948),
			"chicagoStadium47",
		);
		const lal = { abbrev: "LAL", region: "Los Angeles" };
		assert.strictEqual(arenaBowlKey(lal, 2000), "losangeles");
		assert.strictEqual(arenaBowlKey(lal, 1999), "forum");
		assert.strictEqual(arenaBowlKey(lal, 1991), "forum85");
		assert.strictEqual(arenaBowlKey(lal, 1984), "forum68");
		assert.strictEqual(
			arenaBowlKey({ abbrev: "LAC", region: "Los Angeles" }, 1995),
			"losangeles",
		);
		assert.strictEqual(
			arenaBowlKey({ abbrev: "BOS", region: "Elsewhere" }, 2026),
			DEFAULT_ARENA,
		);
		assert.strictEqual(
			arenaBowlKey({ abbrev: "NYK", region: "New York" }, 2026),
			"newyork",
		);
		assert.strictEqual(
			arenaBowlKey({ abbrev: "NYK", region: "New York" }, 2013),
			"newyork",
		);
		for (const [abbrev, season, key] of [
			["LAL", 2026, "losangeles"],
			["LAL", 1970, "forum68"],
			["LAC", 1985, "losangeles"],
			["LAC", 2024, "losangeles"],
			// (In a building of their own since.)
			["LAC", 2025, "clippers"],
		] as const) {
			assert.strictEqual(
				arenaBowlKey({ abbrev, region: "Los Angeles" }, season),
				key,
			);
		}
		for (const [abbrev, region, season, key] of [
			["GSW", "Golden State", 2020, "goldenstate"],
			["GSW", "Golden State", 2019, "oracleArena"],
			["GSW", "Golden State", 2012, "oracleArena98"],
			["GSW", "Golden State", 1997, "oracleArena98"],
			["GSW", "Golden State", 1996, "oaklandColiseum94"],
			["GS", "Golden State", 1975, "oaklandColiseum"],
			["GS", "Golden State", 1963, "oaklandColiseum"],
			["CLE", "Cleveland", 1995, "cleveland"],
			["CLE", "Cleveland", 1994, "richfield86"],
			["CLE", "Cleveland", 1986, "richfield86"],
			["CLE", "Cleveland", 1985, "richfield"],
			["CLE", "Cleveland", 1975, "richfield"],
			["CLE", "Cleveland", 1974, "richfield"],
			["PHI", "Philadelphia", 2026, "philadelphia"],
			["PHI", "Philadelphia", 1997, "philadelphia"],
			["PHI", "Philadelphia", 1996, "spectrum"],
			["PHI", "Philadelphia", 1983, "spectrum83"],
			["PHI", "Philadelphia", 1982, "spectrum73"],
			["PHI", "Philadelphia", 1970, "spectrum68"],
			["MIA", "Miami", 1999, "miamiArena"],
			["MIA", "Miami", 1989, "miamiArena"],
			["CHQ", "Charlotte", 2026, "charlotte"],
			["CHA", "Charlotte", 2006, "charlotte"],
			["CHA", "Charlotte", 2005, "charlotteColiseum"],
			["CHH", "Charlotte", 2002, "charlotteColiseum"],
			["CHQ", "Charlotte", 1995, "charlotteColiseum"],
			["CHH", "Charlotte", 1989, "charlotteColiseum"],
			// (The same team in another town: not the new town's.)
			["PHV", "Philadelphia", 1950, DEFAULT_ARENA],
			["SDC", "San Diego", 1980, DEFAULT_ARENA],
			["SF", "San Francisco", 2026, "goldenstate"],
			["CHI", "Chicago", 2026, "chicago"],
			["CHI", "Chicago", 1995, "chicago"],
			["DAL", "Dallas", 2026, "dallas"],
			["DEN", "Denver", 2026, "denver"],
			["DEN", "Denver", 2000, "denver"],
			["DEN", "Denver", 1999, "mcnichols96"],
			["DEN", "Denver", 1996, "mcnichols96"],
			["DEN", "Denver", 1995, "mcnichols87"],
			["DEN", "Denver", 1987, "mcnichols87"],
			["DEN", "Denver", 1986, "mcnichols"],
			["DNN", "Denver", 1976, "mcnichols"],
			["PHX", "Phoenix", 2026, "phoenix"],
			["PHX", "Phoenix", 1993, "phoenix"],
			["PHO", "Phoenix", 1992, "phoenixColiseum"],
			["PHX", "Phoenix", 1989, "phoenixColiseum"],
			["PHO", "Phoenix", 1988, "sunsColiseum82"],
			["PHO", "Phoenix", 1982, "sunsColiseum82"],
			["PHO", "Phoenix", 1981, "sunsColiseum"],
			["PHO", "Phoenix", 1969, "sunsColiseum"],
			["SAS", "San Antonio", 2026, "sanantonio"],
			["SAS", "San Antonio", 1993, "hemisfair87"],
			["SAS", "San Antonio", 1987, "hemisfair87"],
			["SAS", "San Antonio", 1986, "hemisfair79"],
			["SAS", "San Antonio", 1979, "hemisfair79"],
			["SAS", "San Antonio", 1978, "hemisfair"],
			["SAS", "San Antonio", 1974, "hemisfair"],
			["SA", "San Antonio", 1990, "sanantonio"],
			["UTA", "Utah", 1980, "saltPalace"],
			["UTA", "Utah", 1985, "saltPalace"],
			["UTA", "Utah", 1991, "saltPalace"],
			["UTA", "Utah", 1992, "utah"],
			["TOR", "Toronto", 2026, "toronto"],
			["TOR", "Toronto", 1997, "toronto"],
			["MIL", "Milwaukee", 2026, "milwaukee"],
			["MIL", "Milwaukee", 1989, "milwaukee"],
			["OKC", "Oklahoma City", 2026, "oklahomacity"],
			["NOK", "New Orleans/Oklahoma City", 2006, "oklahomacity"],
			["HOU", "Houston", 2026, "houston"],
			["HOU", "Houston", 1975, "summit"],
			["MIN", "Minnesota", 2026, "minnesota"],
			["MIN", "Minneapolis", 1995, "minnesota"],
			["DET", "Detroit", 2026, "detroit"],
			["DET", "Detroit", 2018, "detroit"],
			["DET", "Detroit", 2017, "palace16"],
			["DET", "Detroit", 2015, "palace15"],
			["DET", "Detroit", 2008, "palace"],
			["DET", "Detroit", 2004, "palace00"],
			["DET", "Detroit", 1989, "palace89"],
			["SAC", "Sacramento", 2026, "sacramento"],
			["SAC", "Sacramento", 2017, "sacramento"],
			["SAC", "Sacramento", 2016, "arco"],
			["SAC", "Sacramento", 2002, "arco"],
			["SAC", "Sacramento", 2001, "arco92"],
			["SAC", "Sacramento", 1989, "arco89"],
			["MIL", "Milwaukee", 1969, "milwaukeeArena"],
			["MIL", "Milwaukee", 1974, "milwaukeeArena"],
			["MIL", "Milwaukee", 1975, "mecca"],
			["MIL", "Milwaukee", 1988, "mecca"],
			["HOU", "Houston", 1976, "summit"],
			["HOU", "Houston", 1986, "summit"],
			["HOU", "Houston", 1987, "summit87"],
			["HOU", "Houston", 1998, "summit87"],
			["HOU", "Houston", 1999, "compaq99"],
			["HOU", "Houston", 2003, "compaq99"],
			["HOU", "Houston", 2004, "houston"],
			["IND", "Indiana", 1975, "marketSquare"],
			["IND", "Indiana", 1984, "marketSquare"],
			["IND", "Indiana", 1985, "marketSquare85"],
			["IND", "Indiana", 1995, "marketSquare85"],
			["IND", "Indiana", 1996, "marketSquare96"],
			["IND", "Indiana", 1999, "marketSquare96"],
			["IND", "Indiana", 2000, "indiana"],
			["DAL", "Dallas", 1981, "reunion"],
			["DAL", "Dallas", 1991, "reunion"],
			["DAL", "Dallas", 1992, "reunion92"],
			["DAL", "Dallas", 1993, "reunion92"],
			["DAL", "Dallas", 1994, "reunion94"],
			["DAL", "Dallas", 2001, "reunion94"],
			["DAL", "Dallas", 2002, "dallas"],
			["POR", "Portland", 1971, "memorialColiseum"],
			["POR", "Portland", 1989, "memorialColiseum"],
			["POR", "Portland", 1990, "memorialColiseum90"],
			["POR", "Portland", 1995, "memorialColiseum90"],
			["POR", "Portland", 1996, "portland"],
			["SEA", "Seattle", 1968, "seattleColiseum"],
			["SEA", "Seattle", 1978, "seattleColiseum"],
			["SEA", "Seattle", 1986, "seattleColiseum86"],
			["SEA", "Seattle", 1994, "seattleColiseum86"],
			["SEA", "Seattle", 1996, "keyArena96"],
			["SEA", "Seattle", 2003, "keyArena96"],
			["SEA", "Seattle", 2008, "keyArena"],
			["IND", "Indiana", 2026, "indiana"],
			["IND", "Indiana", 2000, "indiana"],
			["ATL", "Atlanta", 2026, "atlanta"],
			["ATL", "Atlanta", 1970, "omni"],
			["ATL", "Atlanta", 1973, "omni"],
			["ATL", "Atlanta", 1984, "omni"],
			["ATL", "Atlanta", 1985, "omni85"],
			["ATL", "Atlanta", 1990, "omni85"],
			["ATL", "Atlanta", 1996, "omni96"],
			["ATL", "Atlanta", 1997, "omni96"],
			["ATL", "Atlanta", 1998, "atlanta"],
			["ORL", "Orlando", 2026, "orlando"],
			["ORL", "Orlando", 1996, "orlando"],
			["MEM", "Memphis", 2026, "memphis"],
			["MEM", "Memphis", 2003, "memphis"],
			["BKN", "Brooklyn", 2026, "brooklyn"],
			["BRK", "Brooklyn", 2013, "brooklyn"],
			["WAS", "Washington", 2027, "washington"],
			["WAS", "Washington", 1998, "washington"],
			["CAP", "Capital", 1974, "capitalCentre"],
			["WSB", "Washington", 1975, "capitalCentre"],
			["WSB", "Washington", 1990, "capitalCentre"],
			["WSB", "Washington", 1997, "capitalCentre"],
			["UTA", "Utah", 2027, "utah"],
		] as const) {
			assert.strictEqual(arenaBowlKey({ abbrev, region }, season), key);
		}
		assert.strictEqual(
			arenaBowlKey({ abbrev: "MIA", region: "Miami" }, 2026),
			"miami",
		);
		assert.strictEqual(
			arenaBowlKey({ abbrev: "MIA", region: "Miami" }, 2000),
			"miami",
		);
		assert.strictEqual(
			arenaBowlKey({ abbrev: "SEA", region: "Seattle" }, 2026),
			DEFAULT_ARENA,
		);
		assert.strictEqual(arenaBowlKey(undefined, 2026), DEFAULT_ARENA);
		assert.isDefined(ARENA_BOWLS[DEFAULT_ARENA]);
	});

	test("an older building of a team's own, once built, is its for its seasons", () => {
		const home = (from: number, to?: number) => ({
			homes: [{ abbrev: "AA", region: "Town", from, to }],
		});
		const arenas = { now: home(2020), old: home(1972, 2010) };
		const at = (season?: number, region = "Town") =>
			ownArena(arenas, { abbrev: "AA", region }, season);
		assert.strictEqual(at(1960), "old");
		assert.strictEqual(at(1972), "old");
		assert.strictEqual(at(2010), "old");
		assert.strictEqual(at(2011), "now");
		assert.strictEqual(at(2030), "now");
		assert.strictEqual(at(), "now");
		assert.isUndefined(at(1980, "Elsewhere"));
		// (Moved out, its next not built: none.)
		assert.isUndefined(
			ownArena({ old: arenas.old }, { abbrev: "AA", region: "Town" }, 2015),
		);
	});

	test("each built, its light baked, its seats in it", async () => {
		const fs = await import(/* @vite-ignore */ "node:fs" as string);
		for (const key of new Set(Object.keys(ARENA_BOWLS).map(builtAs))) {
			assert.isTrue(fs.existsSync(`public/img/arena/bowl-${key}-light.webp`));
			const bowl = await load(`bowl-${key}.bin`);
			assert.isDefined(bowl.lm);
			// (The Bucks' first held 10,938, the Spurs' under its first roof 10,146, with
			// its floor full of chairs for it.)
			assert.isAbove(bowl.seats, key === "hemisfair" ? 7800 : 9900);
			// (The Forum's hangs from its rim, lowest over the floor: under where its
			// last rows sit. So does Oakland's.)
			assert.isAbove(
				bowl.anchors.roof,
				["forum", "oaklandColiseum", "oracleArena"].includes(key)
					? 55
					: bowl.anchors.upperTop,
			);
		}
	});

	test("a school plays in the college building its seats put it in", () => {
		const school = (seats: number) =>
			arenaBowlKey({ abbrev: "DUR", region: "Durham" }, 2026, { seats });
		assert.strictEqual(school(22090), "college1");
		assert.strictEqual(school(16000), "college2");
		assert.strictEqual(school(13000), "college3");
		assert.strictEqual(school(11000), "college4");
		assert.strictEqual(school(9314), "college5");
		// (Smaller ones, until built: one of the nearest that is.)
		const sizes = Object.values(COLLEGE_BOWLS).map((b) => b.tier);
		assert.strictEqual(
			COLLEGE_BOWLS[collegeBowlKey(900)]!.tier,
			Math.max(...sizes),
		);
		assert.strictEqual(collegeBowlKey(3000), "gersten");
		assert.sameMembers(
			[0, 1, 2, 3].map((sid) => collegeBowlKey(6150, sid)),
			["spanos", "reese", "mccarthey", "finneran"],
		);
		assert.sameMembers(
			[0, 1].map((sid) => collegeBowlKey(4000, sid)),
			["reilly", "smith"],
		);
		assert.strictEqual(COLLEGE_BOWLS[school(7201)]!.tier, 6);
		// A size with two buildings: its schools spread over both by sid.
		const four = new Set<string>();
		for (let sid = 0; sid < 40; sid++) {
			const key = collegeBowlKey(11000, sid);
			assert.strictEqual(COLLEGE_BOWLS[key]!.tier, 4);
			four.add(key);
		}
		assert.sameMembers(
			[...four],
			["college4", "chaifetz", "moody", "oconnell", "knight"],
		);
	});

	test("a school's own building, from School Info: the game's, or its branded copy from the file", () => {
		const school = (own: SchoolArena) =>
			arenaBowlKey({ abbrev: "XX", region: "Anywhere" }, 2026, {
				seats: 900,
				sid: 3,
				own,
			});
		// The game's own copy, whatever its seats.
		assert.strictEqual(school({ building: "college2" }), "college2");
		assert.strictEqual(collegeBuilding("college2")!.board, "campus");
		// Its branded copy: a key of its own, that building's boards.
		const key = school({
			building: "chaifetz",
			bin: "https://example.com/bowl-x.bin",
			light: "https://example.com/bowl-x-light.webp",
		});
		assert.notStrictEqual(key, "chaifetz");
		assert.strictEqual(collegeBuilding(key)!.board, "corners");
		// (And its colors, where they are its own.)
		const foster = school({
			building: "foster",
			bin: "https://example.com/bowl-y.bin",
			light: "https://example.com/bowl-y-light.webp",
		});
		assert.strictEqual(buildingColors(foster), COLLEGE_BOWLS.foster!.colors);
		// (And what the school paints of it, the rest the building's.)
		const painted = school({
			building: "gersten",
			bin: "https://example.com/bowl-z.bin",
			light: "https://example.com/bowl-z-light.webp",
			paint: { boxFront: "#1557a0" },
		});
		assert.strictEqual(buildingColors(painted)!.boxFront, "#1557a0");
		assert.strictEqual(
			buildingColors(painted)!.plaster,
			COLLEGE_BOWLS.gersten!.colors!.plaster,
		);
		// (Its paint alone, without files of its own: the game's copy in its
		// colors.)
		const only = school({
			building: "breslin",
			paint: { boxFront: "#164235" },
		});
		assert.strictEqual(collegeBuilding(only)!.board, "swell");
		assert.strictEqual(buildingColors(only)!.boxFront, "#164235");
		assert.strictEqual(
			buildingColors("breslin")!.boxFront,
			COLLEGE_BOWLS.breslin!.colors!.boxFront,
		);
		// One the game doesn't have: the one its seats put it in.
		assert.strictEqual(
			school({ building: "nowhere", bin: "https://example.com/a.bin" }),
			collegeBowlKey(900, 3),
		);
	});

	test("a building in a school's paint: the game's own files, for its seats as well", async () => {
		const key = arenaBowlKey(undefined, 2026, {
			seats: 14_000,
			own: { building: "breslin", paint: { boxFront: "#164235" } },
		});
		const asked: string[] = [];
		vi.stubGlobal("fetch", async (url: string) => {
			asked.push(url.split("?")[0]!);
			return { ok: false, status: 404 };
		});
		try {
			await loadBowlSeats(key).catch(() => undefined);
			await loadBowl(key);
		} finally {
			vi.unstubAllGlobals();
		}
		assert.deepEqual(asked.slice(0, 2), [
			"/img/arena/bowl-breslin.bin",
			"/img/arena/bowl-breslin.bin",
		]);
	});

	test("each college building built, its light baked, bigger as the tier goes up", async () => {
		const fs = await import(/* @vite-ignore */ "node:fs" as string);
		// (The biggest of the size above's: each of this size's smaller. Not the
		// smallest, two real buildings either side of a line can be 300 seats
		// apart: Allen Fieldhouse is just over 15,000.)
		let last = Infinity;
		let most = Infinity;
		let at = 0;
		const all = Object.entries(COLLEGE_BOWLS).sort(
			(a, b) => a[1].tier - b[1].tier,
		);
		for (const [key, { tier }] of all) {
			assert.isTrue(fs.existsSync(`public/img/arena/bowl-${key}-light.webp`));
			const bowl = await load(`bowl-${key}.bin`);
			assert.isDefined(bowl.lm);
			// (Those that are out in the photos: a gym's own count has its folded
			// bleachers in it too, Gersten Pavilion's 3,900 over a third more.)
			assert.isAbove(bowl.seats, COLLEGE_ARENA_TIERS[tier - 1]! * 0.6);
			// (Assembly Hall's hangs from side to side, lowest over the floor.)
			assert.isAbove(
				bowl.anchors.roof + (key === "assembly" ? 12 : 0),
				bowl.anchors.upperTop,
			);
			// (Room over the catwalk - or a flat ceiling it is let into.)
			assert.isAbove(
				bowl.anchors.roof,
				bowl.anchors.catwalk + (bowl.anchors.roof < 40 ? 0 : 10),
			);
			if (tier !== at) {
				last = most;
				most = 0;
				at = tier;
			}
			// (Each one's rows counted off photos, not its seats set: the Reilly
			// Center's come out a tenth more than Reese Court's.)
			assert.isBelow(bowl.seats, last * 1.15);
			most = Math.max(most, bowl.seats);
		}
	});

	test("a low building's ceiling over the floor, for a camera stood higher than it", async () => {
		const robins = ceilingOver(await load("bowl-robins.bin"));
		assert.isAbove(robins, 50);
		assert.isBelow(robins, 58);
		assert.isAbove(ceilingOver(await load("bowl-garden.bin")), 70);
	});

	test("a ceiling that comes down over the stands, for a camera out there over it", async () => {
		// Hinkle Fieldhouse's cloth: from over the ends of its floor down to the walls.
		const hinkle = await load("bowl-hinkle.bin");
		const roof = roofOver(hinkle);
		assert.isTrue(
			MAIN_RIG.high > roof(-36, 25) && MAIN_RIG.high > roof(130, 90),
		);
		assert.isAbove(roof(-36, 25), roof(-48, 25));
		assert.isBelow(MAIN_RIG.high, roof(47, 25));
		assert.isBelow(MAIN_RIG.high, roof(47, 120));
		// (Nobody in the seats is over it, the underside of another deck not one.)
		for (const file of [
			"bowl-hinkle.bin",
			"bowl-garden.bin",
			"bowl-smith.bin",
		]) {
			const bowl = await load(file);
			const over = roofOver(bowl);
			for (let i = 0; i < bowl.seats * 4; i += 4) {
				const [x, y, z] = [0, 1, 2].map((k) => bowl.seat[i + k]! * bowl.unit);
				assert.isAtLeast(over(x!, y!), z!);
			}
		}
	});

	test("a low building's roof is in pieces of its own, all of it over the seats", async () => {
		const reilly = await load("bowl-reilly.bin");
		const roof = reilly.chunks.filter((ch) => ch.roof);
		assert.isTrue(roof.some((ch) => ch.near) && roof.some((ch) => !ch.near));
		for (const ch of roof) {
			assert.isAtLeast(ch.box[2]!, reilly.anchors.catwalk);
			assert.strictEqual(ch.seat[1], 0);
		}
		assert.isTrue(overCeiling(MAIN_RIG.high, ceilingOver(reilly)));
		const garden = await load("bowl-garden.bin");
		assert.isFalse(garden.chunks.some((ch) => ch.roof));
		// (Over that roof, nothing hung under it is left between a camera and
		// the floor.)
		const gersten = await load("bowl-gersten.bin");
		assert.isTrue(gersten.chunks.some((ch) => ch.roof));
		for (const ch of gersten.chunks) {
			for (let t = ch.tri[0]; !ch.roof && t < ch.tri[0] + ch.tri[1]; t += 3) {
				const at = [0, 1, 2].map((k) => gersten.index[t + k]! * 3);
				const [x, y, z] = [0, 1, 2].map((c) =>
					at.map((p) => gersten.pos[p + c]! * gersten.unit),
				) as [number[], number[], number[]];
				assert.isFalse(
					Math.min(...z) > 16 &&
						Math.min(...x) > 0 &&
						Math.max(...x) < 94 &&
						Math.min(...y) > 0 &&
						Math.max(...y) < 50,
				);
			}
		}
	});

	test("TD Garden: the Loge's 23 rows behind two on the floor's risers, the Balcony's 15, the boxes, the Rafters out over the Balcony under their canopy, the roof's vaults", async () => {
		const bowl = await load("bowl-garden.bin");
		const a = bowl.anchors;
		const u = bowl.unit;
		const lowerRows = new Set<number>();
		const upperRows = new Set<number>();
		let over = 0;
		for (let i = 0; i < bowl.seats; i++) {
			const z = bowl.seat[i * 4 + 2]! * u;
			const deck = bowl.seatLight[i * 4 + 3];
			if (deck === 0 && onTheFloor(bowl, i)) {
				// (The floor seats behind the baskets: see below.)
				continue;
			} else if (deck === 0) {
				lowerRows.add(Math.round(z * 2));
			} else if (deck !== 2) {
				continue;
			} else if (z > a.upperTop + 2) {
				over++;
			} else {
				upperRows.add(Math.round(z * 2));
			}
		}
		assert.strictEqual(lowerRows.size, 25);
		assert.strictEqual(upperRows.size, 15);
		// (The bar's stools and the Rafters' benches, round all but the near
		// side.)
		assert.isAbove(over, 300);
		// Where each of the building's own is, how high (and for the
		// Rafters', how far out: over the Balcony's back rows, not behind).
		const at: Partial<Record<BowlMaterial, number[]>> = {};
		for (let i = 0; i < bowl.points; i++) {
			const m = BOWL_MATERIALS[bowl.lightMat[i * 4 + 3]!]!;
			(at[m] ??= []).push(i);
		}
		const zs = (m: BowlMaterial) =>
			(at[m] ?? []).map((i) => bowl.pos[i * 3 + 2]! * u);
		for (const m of [
			"boxFront",
			"column",
			"green",
			"pilaster",
			"slats",
			"tanEdge",
			"leather",
		] as const) {
			assert.isAbove(zs(m).length, 100, m);
		}
		// The boxes' fronts at the top of the Loge, their columns up both
		// box levels; the green at the Balcony's front and the Rafters'.
		assert.isBelow(Math.max(...zs("boxFront")), a.ribbon1Bottom);
		assert.isAbove(Math.max(...zs("column")), a.ribbon1Top);
		assert.isBelow(Math.max(...zs("column")), a.upperFront);
		assert.isAbove(Math.min(...zs("slats")), a.upperTop + 15);
		assert.isBelow(Math.max(...zs("slats")), a.roof - 14);
		const ceiling = BOWL_MATERIALS.indexOf("ceiling");
		let vault = 0;
		for (let i = 0; i < bowl.points; i++) {
			if (bowl.lightMat[i * 4 + 3] === ceiling) {
				assert.isAbove(bowl.pos[i * 3 + 2]! * u, a.roof - 6);
				vault++;
			}
		}
		assert.isAbove(vault, 1000);
	});

	test("TD Garden: behind each basket, rows of chairs on the floor, then the Loge 53 ft back", async () => {
		const bowl = await load("bowl-garden.bin");
		const a = bowl.anchors;
		const u = bowl.unit;
		assert.closeTo(a.x0, -53, 0.01);
		assert.closeTo(a.x1, 94 + 53, 0.01);
		// (The court's own floor stops at the low wall: square at its corners,
		// laid under what is in front of it.)
		assert.isTrue(bowlEndsBack(bowl, FLOOR_EDGE.x0));
		assert.strictEqual(floorCorner(bowl, FLOOR_EDGE.x0), 0);
		const ends = [0, 0];
		const rows = new Set<number>();
		let loge = Infinity;
		for (let i = 0; i < bowl.seats; i++) {
			const z = bowl.seat[i * 4 + 2]! * u;
			if (bowl.seatLight[i * 4 + 3] !== 0) {
				continue;
			}
			if (!onTheFloor(bowl, i)) {
				loge = Math.min(loge, z);
				continue;
			}
			const x = bowl.seat[i * 4]! * u;
			ends[x < 0 ? 0 : 1]!++;
			// Behind the low wall, each facing the court.
			assert.isAbove(x < 0 ? -x : x - 94, FLOOR_EDGE.x1 - 94);
			const angle = (bowl.seat[i * 4 + 3]! / 32767) * Math.PI;
			assert.closeTo(Math.abs(Math.cos(angle)), 1, 0.01);
			rows.add(Math.round(z * 10));
		}
		// Twelve rows and the tables', each end, all of them low - under the
		// Loge's first row.
		assert.strictEqual(rows.size, 13);
		for (const n of ends) {
			assert.isAbove(n, 350);
		}
		assert.isBelow(Math.max(...rows) / 10, loge + 1);
		// (Not the made-up bowl: its floor is the court's, round at the
		// corners as its stands are.)
		const made = await load();
		assert.isFalse(bowlEndsBack(made, FLOOR_EDGE.x0));
		assert.strictEqual(floorCorner(made, FLOOR_EDGE.x0), made.anchors.corner);
	});
});

describe("the ribbon boards", () => {
	// (Round a corner too, however far out from the path it is on: a word
	// there was drawn out to nine times as wide.)
	test("as many feet of their picture as they are long, all the way round", async () => {
		const fs = await import(/* @vite-ignore */ "node:fs" as string);
		const ribbon = BOWL_MATERIALS.indexOf("ribbon");
		for (const file of ["bowl", "bowl-garden", "bowl-college1"]) {
			const buf: Uint8Array = fs.readFileSync(`public/img/arena/${file}.bin`);
			const bowl = parseBowl(
				buf.buffer.slice(
					buf.byteOffset,
					buf.byteOffset + buf.byteLength,
				) as ArrayBuffer,
			);
			const round = bowl.anchors.ribbonRound;
			assert.isAbove(round, 0, file);
			const at = (k: number, c: number) => bowl.pos[k * 3 + c]! * bowl.unit;
			const feet = (k: number) => (bowl.uv[k * 2]! / 65535) * round;
			let seen = 0;
			for (let i = 0; i < bowl.opaque; i += 3) {
				const t = [0, 1, 2].map((j) => bowl.index[i + j]!);
				if (bowl.lightMat[t[0]! * 4 + 3] !== ribbon) {
					continue;
				}
				for (const [a, b] of [
					[t[0]!, t[1]!],
					[t[1]!, t[2]!],
					[t[2]!, t[0]!],
				] as const) {
					const long = Math.hypot(at(a, 0) - at(b, 0), at(a, 1) - at(b, 1));
					assert.closeTo(Math.abs(feet(a) - feet(b)), long, 0.15, file);
					seen += 1;
					// (The middle of the far side at the middle of a picture.)
					if (at(a, 1) < 0 && Math.abs(at(a, 0) - 47) < 0.05) {
						assert.closeTo(feet(a) % 174, 87, 0.1, file);
					}
				}
			}
			assert.isAbove(seen, 100, file);
		}
	});
});
