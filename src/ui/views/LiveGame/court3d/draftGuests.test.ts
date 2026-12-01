import { assert, describe, test } from "vitest";
import { faceFor, type CrewMember } from "./crew.ts";
import { CLOCK_LOOP, stageOnTheClock } from "./draftClock.ts";
import { GUEST_PID, withGuests } from "./draftGuests.ts";
import { shadeOf } from "./draftKin.ts";
import {
	SEAT_R,
	TABLE_R,
	TABLES,
	stageDraftNight,
	type DraftRoom,
} from "./draftStage.ts";

const night = (pid: number) => {
	const s = stageDraftNight(pid);
	return withGuests(s, {
		seed: "2026",
		focus: s.focus,
		heedFrom: s.heedFrom,
	});
};
const guestsOf = (s: { cast?: CrewMember[] }) =>
	(s.cast ?? []).filter((m) => m.pid <= GUEST_PID);
const rgb = (c: string) =>
	[1, 3, 5].map((i) => Number.parseInt(c.slice(i, i + 2), 16)) as [
		number,
		number,
		number,
	];
const apart = (a: string, b: string) => {
	const [p, q] = [rgb(a), rgb(b)];
	return Math.hypot(p[0] - q[0], p[1] - q[1], p[2] - q[2]);
};
// (As far off his skin as anybody of his family is: two shades.)
const akin = (a: string, b: string) =>
	apart(a, b) <=
	Math.max(apart(shadeOf(b, 2), b), apart(shadeOf(b, -2), b)) * 2 + 1;
const atTable = (room: DraftRoom, x: number, y: number) =>
	[
		...room.families.map((f) => f.table),
		...(room.near ?? []).map((n) => n.table),
	].some((t) => Math.abs(Math.hypot(x - t.x, y - t.y) - SEAT_R) < 1e-6);

describe("the room round him in the flesh", () => {
	test("the tables the cameras come in close on, a few of them, none his own; everybody at them in a chair", () => {
		for (let pid = 1; pid < 300; pid += 23) {
			const s = night(pid);
			const near = s.room.near ?? [];
			assert.isAtLeast(near.length, 3, `pick ${pid}`);
			assert.isAtMost(near.length, 6, `pick ${pid}`);
			const his = s.room.families[0]!.table;
			for (const n of near) {
				assert.isTrue(
					TABLES.some((t) => t.x === n.table.x && t.y === n.table.y),
				);
				assert.isFalse(n.table.x === his.x && n.table.y === his.y);
				assert.strictEqual(n.chairs.length, 5);
			}
			// His own table's guest too, not painted now - their chair drawn.
			assert.deepEqual(s.room.families[0]!.guests, []);
			assert.strictEqual(s.room.families[0]!.chairs.length, 4);
			const guests = guestsOf(s);
			assert.isAtLeast(guests.length, near.length * 3);
			const pids = new Set(s.cast!.map((m) => m.pid));
			assert.strictEqual(pids.size, s.cast!.length);
			for (const t of [0, 3000, s.night.call + 1500, s.night.onStage, s.ms]) {
				const all = s.castAt!(t);
				for (const g of guests) {
					const st = all.find((c) => c.pid === g.pid)!;
					assert.isTrue(atTable(s.room, st.x, st.y), `${g.pid} at ${t}`);
					assert.isTrue(Number.isFinite(st.yaw));
					assert.isAtMost(Math.abs(st.look ?? 0), 70);
					for (const tb of TABLES) {
						assert.isAbove(Math.hypot(st.x - tb.x, st.y - tb.y), TABLE_R);
					}
				}
			}
		}
	});

	test("waiting, sat; his name read, the room clapping - his own table up on its feet for him", () => {
		for (let pid = 1; pid < 300; pid += 37) {
			const s = night(pid);
			const N = s.night;
			const guests = guestsOf(s);
			const at = (t: number) => new Map(s.castAt!(t).map((c) => [c.pid, c]));
			const before = at(N.podium);
			for (const g of guests) {
				assert.strictEqual(before.get(g.pid)!.anim, "tableSit");
			}
			const after = at(N.call + 2000);
			const his = guests[0]!;
			assert.strictEqual(after.get(his.pid)!.anim, "clap");
			const clapping = guests.filter((g) =>
				["tableClap", "clap", "chairUp"].includes(after.get(g.pid)!.anim),
			);
			assert.isAbove(clapping.length, guests.length / 2);
			// And on him: the room's heads round to where he is.
			const late = at(N.call + 1500);
			const turned = guests.filter(
				(g) => Math.abs(late.get(g.pid)!.look ?? 0) > 5,
			);
			assert.isAbove(turned.length, guests.length / 3);
		}
	});

	test("between picks too: the same people at the same tables", () => {
		const a = withGuests(stageOnTheClock([{ pid: 7 }, { pid: 8 }]), {
			seed: "2026",
			span: CLOCK_LOOP * 6,
		});
		const b = withGuests(stageOnTheClock([{ pid: 7 }, { pid: 8 }]), {
			seed: "2026",
			span: CLOCK_LOOP * 6,
		});
		assert.isAtLeast(a.room.near?.length ?? 0, 2);
		assert.deepEqual(a.room.near, b.room.near);
		assert.deepEqual(
			guestsOf(a).map((m) => m.face),
			guestsOf(b).map((m) => m.face),
		);
		for (const c of a.castAt!(CLOCK_LOOP * 3 + 1234)) {
			assert.isTrue(["tableSit", "chairSit"].includes(c.anim), c.anim);
		}
	});

	test("families, each table of them: his own table's guest one of his; the same family at the same table whoever's night it is", () => {
		const SKINS = ["#5c3937", "#f2d6cb", "#a67358", "#fedac7"];
		const tables = new Map<string, string>();
		let seen = 0;
		for (let pid = 1; pid < 200; pid += 13) {
			const skin = SKINS[pid % SKINS.length]!;
			const face = {
				...faceFor(`him|${pid}`, false),
				body: { id: "body", color: skin, size: 1 },
			};
			const night = stageDraftNight(pid, { face, hgt: 80, weight: 220 });
			const s = withGuests(night, {
				seed: "2026",
				focus: night.focus,
				heedFrom: night.heedFrom,
			});
			const guests = guestsOf(s);
			// His own table's guest: of his coloring, whatever it is.
			assert.isTrue(akin(guests[0]!.face.body.color, skin), `pick ${pid}`);
			// (And his mother's, his father's.)
			for (const m of s.cast!.filter((c) => c.pid === -202 || c.pid === -203)) {
				assert.isTrue(akin(m.face.body.color, skin), `kin of ${pid}`);
			}
			// Each of the tables round him: most of it one family.
			const at = new Map(s.castAt!(0).map((c) => [c.pid, c]));
			for (const n of s.room.near ?? []) {
				const round = guests.filter((g) => {
					const st = at.get(g.pid)!;
					return Math.hypot(st.x - n.table.x, st.y - n.table.y) < SEAT_R + 0.1;
				});
				if (round.length < 4) {
					continue;
				}
				const most = Math.max(
					...round.map(
						(a) =>
							round.filter((b) => akin(a.face.body.color, b.face.body.color))
								.length,
					),
				);
				assert.isAtLeast(most, 3, `table ${n.table.x},${n.table.y}`);
				// The same people there as on anybody else's night.
				const key = `${n.table.x},${n.table.y}`;
				const who = round
					.map((g) => `${g.face.body.color}${g.face.hair.id}${g.hgt}`)
					.join("|");
				if (tables.has(key)) {
					assert.strictEqual(who, tables.get(key));
					seen++;
				}
				tables.set(key, who);
			}
		}
		assert.isAbove(seen, 10);
	});

	test("worked out quickly", () => {
		const s = stageDraftNight(11);
		const t0 = performance.now();
		withGuests(s, { seed: "2026", focus: s.focus, heedFrom: s.heedFrom });
		assert.isBelow(performance.now() - t0, 400);
	});
});
