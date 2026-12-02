import { assert, beforeAll, describe, test } from "vitest";
import { bodyOf } from "./poses.ts";
import {
	ANCHORS,
	AT_PODIUM,
	besideOf,
	CHAIR_GROUP,
	EXEC_PID,
	hideOf,
	LECTERN_GROUP,
	lineupOf,
	planOf,
	PODIUM,
	RISER,
	ROOM,
	SEAT_XS,
	seatsOf,
	seatXs,
	stagePress,
	TABLE_GROUP,
	tableFor,
	tableOf,
	TABLES,
	takeOf,
	type PressMade,
	type PressTake,
} from "./pressStage.ts";
import { parseRoom, type Room } from "./teamDay/room.ts";

// The room as the game fetches it (see tools/team-day/press.py).
const importNode = (name: string) => import(/* @vite-ignore */ name);
const pressRoom = async (): Promise<Room> => {
	const fs = await importNode("node:fs");
	const zlib = await importNode("node:zlib");
	const raw: Uint8Array = zlib.gunzipSync(
		fs.readFileSync("public/img/team-day/press.bin"),
	);
	return parseRoom(
		raw.buffer.slice(
			raw.byteOffset,
			raw.byteOffset + raw.byteLength,
		) as ArrayBuffer,
	);
};

const made = (eid: number, n: number): PressMade => ({
	eid,
	season: 2026,
	team: {
		tid: eid % 30,
		region: "Dallas",
		name: "Testers",
		abbrev: "DAL",
		colors: ["#1d428a", "#ffc72c", "#000000"],
	},
	players: Array.from({ length: n }, (_, i) => ({
		pid: 1000 + eid * 10 + i,
		hgt: 74 + ((eid + i) % 12),
	})),
});
const EIDS = Array.from({ length: 160 }, (_, i) => i + 1);
const onRiser = (p: { x: number; y: number }) =>
	p.x >= RISER.x0 && p.x <= RISER.x1 && p.y >= RISER.y0 && p.y <= RISER.y1;

describe("the press conference's take", () => {
	test("is the same each time for the same move and team", () => {
		for (const eid of EIDS.slice(0, 20)) {
			assert.deepEqual(takeOf(eid, 3), takeOf(eid, 3));
		}
	});

	test("is not the same from one move to the next", () => {
		const takes = EIDS.map((eid) => takeOf(eid, eid % 30));
		const seen = (f: (t: PressTake) => unknown) =>
			new Set(takes.map((t) => JSON.stringify(f(t)))).size;
		assert.equal(
			seen((t) => t.order),
			2,
		);
		assert.equal(
			seen((t) => t.talkAt),
			2,
		);
		assert.equal(
			seen((t) => t.balls),
			2,
		);
		assert.equal(
			seen((t) => t.hold),
			2,
		);
		assert.equal(
			seen((t) => t.edition),
			2,
		);
		assert.equal(
			seen((t) => t.backdrop),
			4,
		);
		assert.isAtLeast(
			seen((t) => [...t.left, ...t.right]),
			4,
		);
		assert.isAtLeast(
			seen((t) => t.shots),
			8,
		);
	});
});

describe("its timing", () => {
	test("the pictures and the talk one after the other, the jersey up in the pictures", () => {
		for (const eid of EIDS) {
			const take = takeOf(eid, eid % 30);
			const P = planOf(take);
			const [a, b] =
				P.photo.t0 < P.talk.t0 ? [P.photo, P.talk] : [P.talk, P.photo];
			assert.equal(a.t0, 0);
			assert.equal(a.t1, b.t0);
			assert.equal(P.ms, b.t1);
			assert.isAbove(P.held, P.up);
			assert.isBelow(P.held, P.photo.t1 - 3000, `eid ${eid}`);
			assert.isAtLeast(P.gmTalk[0], P.talk.t0);
			assert.isBelow(P.gmTalk[1], P.himTalk[0]);
			assert.isAtMost(P.himTalk[1], P.talk.t1);
			assert.isAtLeast(P.himTalk[1] - P.himTalk[0], 2500, `eid ${eid}`);
		}
	});
});

describe("where they stand", () => {
	test("in a row on the riser for the pictures, not on top of each other", () => {
		for (const eid of EIDS) {
			const take = takeOf(eid, eid % 30);
			for (let n = 1; n <= 4; n++) {
				const row = lineupOf(
					take,
					Array.from({ length: n }, (_, i) => i + 1),
				);
				assert.equal(row.length, n + take.left.length + take.right.length);
				for (const r of row) {
					assert.isTrue(onRiser(r), `eid ${eid}: ${r.x}`);
				}
				for (let i = 1; i < row.length; i++) {
					assert.isAtLeast(row[i]!.x - row[i - 1]!.x, 2.6);
				}
				// (The best of them in the middle of the players.)
				const players = row.filter((r) => !r.exec);
				const mid = players[Math.floor((players.length - 1) / 2)]!;
				assert.equal(mid.pid, 1, `n ${n}`);
			}
		}
	});

	test("either side of the podium, clear of it and of each other", () => {
		for (const eid of EIDS) {
			const take = takeOf(eid, eid % 30);
			const b = besideOf(take, [1, 2, 3, 4]);
			const spots = [
				AT_PODIUM,
				...b.players.map((p) => p.at),
				...b.rest.map((p) => p.at),
			];
			for (const s of spots) {
				assert.isTrue(onRiser(s));
			}
			for (let i = 0; i < spots.length; i++) {
				for (let j = i + 1; j < spots.length; j++) {
					const d = Math.hypot(
						spots[i]!.x - spots[j]!.x,
						spots[i]!.y - spots[j]!.y,
					);
					assert.isAtLeast(d, 2.8);
				}
			}
			// (Stood behind it, not in it.)
			assert.isBelow(AT_PODIUM.y, PODIUM.y - PODIUM.d / 2 - 0.4);
			for (const s of spots.slice(1)) {
				assert.isAtLeast(Math.abs(s.x - PODIUM.x), PODIUM.w / 2 + 1.2);
			}
			assert.equal(b.gm, EXEC_PID.gm);
		}
	});
});

describe("the room", () => {
	let room: Room;
	beforeAll(async () => {
		room = await pressRoom();
	});

	test("is the one press.py built: its anchors the same", () => {
		assert.equal(room.anchors.length, ANCHORS.length);
		ANCHORS.forEach((a, i) => {
			assert.closeTo(room.anchors[i]!, a, 1e-4, `anchor ${i}`);
		});
	});

	test("has each of its chairs, tables and the lectern to show or leave out", () => {
		const bytes = new Uint8Array(room.pos.buffer);
		const groups = new Set<number>();
		for (let i = 0; i < room.points; i++) {
			groups.add(bytes[i * 8 + 7]!);
		}
		for (let i = 0; i < SEAT_XS.length; i++) {
			assert.isTrue(groups.has(CHAIR_GROUP + i), `chair ${i}`);
		}
		for (let i = 0; i < TABLES.length; i++) {
			assert.isTrue(groups.has(TABLE_GROUP + i), `table ${i}`);
		}
		assert.isTrue(groups.has(LECTERN_GROUP));
	});

	test("the pictures with none of them; at the table it and its chairs; at the lectern it", () => {
		const shown = (hide: number) => {
			const out: number[] = [];
			for (let g = CHAIR_GROUP; g <= LECTERN_GROUP; g++) {
				if (((hide >>> (g - 1)) & 1) === 0) {
					out.push(g);
				}
			}
			return out;
		};
		assert.deepEqual(shown(hideOf("photo")), []);
		assert.deepEqual(shown(hideOf("podium")), [LECTERN_GROUP]);
		// (Nothing else of the room ever left out.)
		for (const set of ["photo", "podium", 2, 3, 4, 5, 6] as const) {
			assert.equal(hideOf(set) & (2 ** (CHAIR_GROUP - 1) - 1), 0);
		}
		for (let n = 2; n <= 6; n++) {
			const want = [
				...seatXs(n).map((x) => CHAIR_GROUP + SEAT_XS.indexOf(x as never)),
				TABLE_GROUP + tableFor(n),
			].toSorted((a, b) => a - b);
			assert.deepEqual(shown(hideOf(n)), want, `${n} at it`);
		}
	});

	test("the chairs at the table where the room has them, the table long enough for them", () => {
		for (let n = 2; n <= 6; n++) {
			const xs = seatXs(n);
			for (const x of xs) {
				assert.isTrue(
					SEAT_XS.some((s) => Math.abs(s - x) < 1e-9),
					`${n} at it: ${x}`,
				);
			}
			const half = TABLES[tableFor(n)];
			assert.isAtLeast(half - Math.max(...xs), 1.2, `${n} at it`);
			assert.isAtMost(half, RISER.x1 - 1.5);
		}
		for (const eid of EIDS.slice(0, 40)) {
			const take = takeOf(eid, eid % 30);
			for (let n = 1; n <= 4; n++) {
				const seats = seatsOf(
					take,
					Array.from({ length: n }, (_, i) => i + 1),
				);
				const table = tableOf(seats);
				for (const s of seats) {
					assert.isTrue(onRiser(s));
					assert.isBelow(s.y, table.y0);
					assert.isAbove(s.x, table.x0);
					assert.isBelow(s.x, table.x1);
				}
			}
		}
	});
});

describe("the scene", () => {
	let room: Room;
	beforeAll(async () => {
		room = await pressRoom();
	});
	const at = (eid: number, n = 2) => {
		const m = made(eid, n);
		const scene = stagePress(m);
		const moment = (t: number) => scene.moment(t, () => bodyOf(78, 215));
		return { m, scene, moment };
	};

	test("jerseys held up only through the pictures; the table or the podium only through the talk", () => {
		for (const eid of EIDS.slice(0, 60)) {
			const { m, scene, moment } = at(eid);
			const P = scene.plan;
			for (let t = 0; t < P.ms; t += 400) {
				moment(t);
				const inPhoto = t >= P.photo.t0 && t < P.photo.t1;
				assert.equal(
					scene.seen.jerseys(t).length,
					inPhoto ? m.players.length : 0,
				);
				assert.equal(
					scene.seen.table(t),
					!inPhoto && scene.take.talkAt === "table",
				);
				assert.equal(
					scene.seen.podium(t),
					!inPhoto && scene.take.talkAt === "podium",
				);
				if (!inPhoto) {
					assert.equal(scene.seen.balls(t).length, 0);
				}
			}
		}
	});

	test("his jersey held out in front of him by its shoulders, its straps about a foot apart", () => {
		for (const eid of EIDS.slice(0, 40)) {
			const { scene, moment } = at(eid, 1);
			const P = scene.plan;
			const t = Math.max(P.held + 500, P.photo.t0 + 200);
			const m = moment(t);
			const me = m.players[0]!;
			const [j] = scene.seen.jerseys(t);
			assert.isDefined(j);
			const { r, l } = j!.hands;
			const apart = Math.hypot(r.x - l.x, r.y - l.y);
			assert.isAbove(apart, 0.6, `eid ${eid}`);
			assert.isBelow(apart, 1.7, `eid ${eid}`);
			assert.isBelow(Math.abs(r.z - l.z), 0.3);
			// (Toward the cameras, and up at his chest or higher.)
			assert.isAbove((r.y + l.y) / 2, me.y + 0.5);
			assert.isAbove((r.z + l.z) / 2, me.z + 3.4);
		}
	});

	test("nobody eased from sat at the table to stood for the pictures across the cut", () => {
		for (const eid of EIDS.slice(0, 60)) {
			const { scene, moment } = at(eid, 2);
			const P = scene.plan;
			const cut = Math.max(P.photo.t0, P.talk.t0);
			const sat = (anim: string) => anim.startsWith("sit");
			for (const t of [cut, cut + 100, cut + 200]) {
				for (const p of moment(t).players) {
					if (p.from) {
						assert.equal(sat(p.from.anim), sat(p.anim), `eid ${eid} at ${t}`);
					}
				}
			}
		}
	});

	test("at the podium: the general manager first, then him", () => {
		const eids = EIDS.filter(
			(eid) => takeOf(eid, eid % 30).talkAt === "podium",
		);
		assert.isAtLeast(eids.length, 20);
		for (const eid of eids) {
			const { m, scene, moment } = at(eid, 2);
			const P = scene.plan;
			const star = m.players[0]!.pid;
			const gmAt = (t: number) => {
				const i = scene.cast!.findIndex((c) => c.pid === EXEC_PID.gm);
				return scene.castAt!(t)[i]!;
			};
			const early = P.talk.t0 + 300;
			const late = P.talk.t1 - 300;
			moment(early);
			assert.equal(gmAt(early).anim, "podiumTalk");
			assert.closeTo(gmAt(early).x, AT_PODIUM.x, 1e-9);
			const meEarly = moment(early).players.find((p) => p.pid === star)!;
			assert.notEqual(meEarly.anim, "podiumTalk");
			const meLate = moment(late).players.find((p) => p.pid === star)!;
			assert.equal(meLate.anim, "podiumTalk");
			assert.closeTo(meLate.x, AT_PODIUM.x, 1e-9);
			assert.notEqual(gmAt(late).anim, "podiumTalk");
		}
	});

	test("everybody in the room: on their feet on the stage or the floor, or sat in a chair", () => {
		for (const eid of EIDS.slice(0, 40)) {
			const { scene, moment } = at(eid, 3);
			for (let t = 0; t < scene.ms; t += 700) {
				for (const p of moment(t).players) {
					assert.isTrue(onRiser(p), `eid ${eid} pid ${p.pid} at ${t}`);
					if (p.anim.startsWith("sit")) {
						assert.isAtLeast(p.z, RISER.h - 0.15 - 1e-9);
						assert.isAtMost(p.z, RISER.h + 0.45 + 1e-9);
					} else {
						assert.equal(p.z, RISER.h);
					}
				}
				for (const c of scene.castAt!(t)) {
					// (Out of the room: the photographers not wanted at the
					// table.)
					if (c.y < -ROOM.hy - 20) {
						continue;
					}
					assert.isAtMost(Math.abs(c.x), ROOM.hx, `eid ${eid} pid ${c.pid}`);
					assert.isAtMost(Math.abs(c.y), ROOM.hy, `eid ${eid} pid ${c.pid}`);
				}
			}
		}
	});

	test("the rows and the TV cameras from the room's own spots", () => {
		const { scene } = at(7, 2);
		const staged = stagePress(made(7, 2), undefined, room);
		// (As many in the room either way.)
		assert.equal(staged.cast!.length, scene.cast!.length);
		const states = staged.castAt!(staged.plan.talk.t0 + 500);
		const rows = room.spots.filter((s) => s.kind === 1);
		const cams = room.spots.filter((s) => s.kind === 2);
		assert.equal(rows.length, 48);
		assert.equal(cams.length, 4);
		for (const c of cams) {
			assert.isTrue(
				states.some((s) => Math.hypot(s.x - c.x, s.y - c.y) < 1e-6),
				`camera at ${c.x}, ${c.y}`,
			);
		}
		// (The reporters each in one of the chairs, facing the stage.)
		const sat = states.filter(
			(s) => s.anim === "sitListen" || s.anim === "planePhone",
		);
		assert.isAtLeast(sat.length, 14);
		for (const s of sat) {
			if (s.y < RISER.y1) {
				continue;
			}
			assert.isTrue(
				rows.some((r) => Math.hypot(s.x - r.x, s.y - r.y) < 0.2),
				`reporter at ${s.x}, ${s.y}`,
			);
		}
	});
});
