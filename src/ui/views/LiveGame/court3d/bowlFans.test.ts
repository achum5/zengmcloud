import { assert, describe, test } from "vitest";
import { colorOutOf } from "./arena.ts";
import { BOWL_MATERIALS, parseBowl, type Bowl } from "./bowlData.ts";
import { FAN_PARTS, FAN_SHEET } from "./bowlFanModels.ts";
import { FAN_EDGES, FAN_SHEET_SMALL } from "./bowlFanSmall.ts";
import { bakeLayout } from "./bowlGl.ts";
import {
	FAN_PALETTE_W,
	FAN_POSES,
	fanLooks,
	fanModelOf,
	fanPalette,
	type FanLook,
	type FanPool,
	seatCrowd,
	shareAt,
	takenAt,
} from "./bowlFans.ts";
import { houseEnergy } from "./houseNight.ts";

const HOME = {
	abbrev: "CLE",
	colors: ["#860038", "#fdbb30", "#041e42"] as [string, string, string],
};
const AWAY = {
	abbrev: "SAC",
	colors: ["#5a2d81", "#63727a", "#000000"] as [string, string, string],
};

// The bowl as bowl.py exports it.
const importNode = (name: string) => import(/* @vite-ignore */ name);
let made: Bowl | undefined;
const bowl = async (): Promise<Bowl> => {
	if (!made) {
		const fs = await importNode("node:fs");
		const buf: Uint8Array = fs.readFileSync("public/img/arena/bowl.bin");
		made = parseBowl(
			buf.buffer.slice(
				buf.byteOffset,
				buf.byteOffset + buf.byteLength,
			) as ArrayBuffer,
		);
	}
	return made;
};
const pool = (n: number): FanPool =>
	({
		atlas: undefined as never,
		letGoOfAtlas: () => {},
		last: true,
		n,
		cols: 32,
		rows: 1,
	}) as FanPool;

describe("the bowl built in Blender", () => {
	test("is all there: its shell, see-through glass, seats all round", async () => {
		const b = await bowl();
		assert.isAbove(b.points, 10_000);
		assert.isAbove(b.opaque, 10_000);
		assert.isAbove(b.clear, 0);
		assert.strictEqual((b.opaque + b.clear) % 3, 0);
		for (const i of b.index) {
			assert.isBelow(i, b.points);
		}
		for (let p = 0; p < b.points; p++) {
			assert.isBelow(b.lightMat[p * 4 + 3]!, BOWL_MATERIALS.length);
		}
		assert.strictEqual(b.anchors.x0, -13);
		assert.strictEqual(b.anchors.y1, 62);
		assert.isAbove(b.anchors.ribbon1Top, b.anchors.ribbon1Bottom);
		assert.isAbove(b.seats, 5000);
		// (The near side's last: drawn only for a camera that can see them.)
		for (let j = 0; j < b.seats; j++) {
			const y = b.seat[j * 4 + 1]! * b.unit;
			if (j >= b.seats - b.near.seats) {
				assert.isAtLeast(y, 62.5);
			} else {
				assert.isAtMost(y, 62.5);
			}
		}
	});
});

describe("the crowd in its seats", () => {
	test("the same people every time, a good third of them in the home colors", () => {
		const a = fanLooks(HOME, AWAY, "fans-a", undefined, false);
		assert.deepEqual(
			fanLooks(HOME, AWAY, "fans-a", undefined, false).map((l) => l.color),
			a.map((l) => l.color),
		);
		const home = a.filter((l) => l.homeFan).length / a.length;
		assert.isAbove(home, 0.25);
		assert.isBelow(home, 0.5);
	});

	test("a playoff color-out: nearly everybody in the shirt, a section in each of its colors", async () => {
		const looks = fanLooks(HOME, AWAY, "fans-b", undefined, true);
		const shirts = colorOutOf(HOME);
		const half = looks.length / 2;
		const wearing = looks.filter(
			(l, i) => l.color === shirts[i < half ? 0 : 1],
		).length;
		assert.isAbove(wearing / looks.length, 0.82);
		assert.isBelow(wearing / looks.length, 0.97);
		assert.isTrue(
			looks.every((l, i) => l.color !== shirts[i < half ? 0 : 1] || l.homeFan),
		);
		const b = await bowl();
		const c = seatCrowd(b, looks, pool(looks.length), "fans-b", true);
		// (Along the far side, sections 26 ft wide from the corner: the
		// colors of those in the shirt.)
		const colorOf = new Map<number, Set<string>>();
		for (let j = 0; j < b.seats; j++) {
			if ((c.seat[j * 4 + 3]! & 3) !== 0) {
				continue;
			}
			const who = c.seat[j * 4]!;
			const color = looks[who]!.color;
			if (color !== shirts[who < half ? 0 : 1]) {
				continue;
			}
			const section = Math.floor((b.seat[j * 4]! * b.unit + 13) / 26);
			const set = colorOf.get(section) ?? new Set();
			set.add(color);
			colorOf.set(section, set);
		}
		assert.isAbove(colorOf.size, 2);
		for (const [section, set] of colorOf) {
			assert.strictEqual(set.size, 1, `section ${section}`);
		}
	});

	test("a building's color-out: the same every round, one of three ways", () => {
		const ways = new Set<string>();
		for (const abbrev of ["BOS", "MIA", "OKC", "LAL", "CHI", "IND", "NYK"]) {
			const team = { ...HOME, abbrev };
			const [a, b] = colorOutOf(team);
			assert.deepEqual(colorOutOf(team), [a, b]);
			ways.add(a === b ? (a === "#f1f1ee" ? "white" : "one") : "split");
			if (a !== b) {
				assert.strictEqual(b, "#f1f1ee");
			}
		}
		assert.isAbove(ways.size, 1);
	});

	test("behind each basket its own stands; most home fans get up, under half the rest", async () => {
		const looks = fanLooks(HOME, AWAY, "fans-c", undefined, false);
		const b = await bowl();
		const c = seatCrowd(b, looks, pool(looks.length), "fans-c", false);
		const ends = [0, 0, 0];
		const up = { home: [0, 0], rest: [0, 0] };
		for (let j = 0; j < b.seats; j++) {
			const stands = c.seat[j * 4 + 3]! & 3;
			ends[stands]! += 1;
			const x = b.seat[j * 4]! * b.unit;
			if (stands === 1) {
				assert.isBelow(x, 0);
			} else if (stands === 2) {
				assert.isAbove(x, 94);
			}
			const look = looks[c.seat[j * 4]!]!;
			const tally = look.homeFan ? up.home : up.rest;
			tally[0]! += 1;
			tally[1]! += c.seat[j * 4 + 2]! < 65535 ? 1 : 0;
		}
		assert.isTrue(
			ends.every((n) => n > 500),
			`${ends}`,
		);
		assert.isAbove(up.home[1]! / up.home[0]!, 0.8);
		assert.isBelow(up.rest[1]! / up.rest[0]!, 0.55);
	});

	test("by the home team's hype: fewer in the seats, fewer up, more on their phones", async () => {
		const b = await bowl();
		const night = (hype?: number) => {
			const energy = houseEnergy({ hype });
			const looks = fanLooks(HOME, AWAY, "fans-h", undefined, false, energy);
			const c = seatCrowd(b, looks, pool(looks.length), "fans-h", false, {
				att: 18000,
				capacity: 18000,
				hype,
			});
			let home = 0;
			let homeUp = 0;
			let claps = 0;
			// (The seats down low behind the baskets: taken.)
			const taken = takenAt(c, shareAt(c, 1));
			let ends = 0;
			let endsSat = 0;
			for (let j = 0; j < b.seats; j++) {
				if (
					(c.seat[j * 4 + 3]! & 3) !== 0 &&
					b.seat[j * 4 + 2]! * b.unit < 35
				) {
					ends++;
					endsSat += c.seat[j * 4 + 1]! <= taken ? 1 : 0;
				}
				if (looks[c.seat[j * 4]!]!.homeFan) {
					home++;
					homeUp += c.seat[j * 4 + 2]! < 65535 ? 1 : 0;
				}
				claps += c.seat[j * 4 + 3]! & 4 ? 1 : 0;
			}
			return {
				fill: c.fill,
				up: homeUp / home,
				claps,
				phones: looks.filter((l) => l.phone).length / looks.length,
				ends: endsSat / ends,
				seat: c.seat,
			};
		};
		const dead = night(0.05);
		const hyped = night(1);
		const before = night(undefined);
		assert.isBelow(dead.fill, 0.55);
		assert.strictEqual(hyped.fill, 0.97);
		assert.isBelow(dead.up, 0.6);
		assert.isAbove(hyped.up, 0.9);
		assert.isBelow(dead.claps, hyped.claps * 0.7);
		assert.isAbove(dead.phones, before.phones + 0.05);
		// The empty seats not all up top: the ends down low show them too.
		assert.isBelow(dead.ends, 0.85);
		assert.strictEqual(before.ends, 1);
		// The same people in the same seats whatever the hype, the same ones
		// staying home first.
		for (let j = 0; j < b.seats; j++) {
			assert.strictEqual(dead.seat[j * 4], before.seat[j * 4]);
			assert.strictEqual(dead.seat[j * 4 + 1], hyped.seat[j * 4 + 1]);
		}
	});

	test("as many seats taken as people came - fewer as they leave", async () => {
		const looks = fanLooks(HOME, AWAY, "fans-d", undefined, false);
		const b = await bowl();
		const c = seatCrowd(b, looks, pool(looks.length), "fans-d", false, {
			att: 9000,
			capacity: 18000,
		});
		assert.closeTo(c.fill, 0.5, 1e-9);
		const sat = (share: number) => {
			const taken = takenAt(c, share);
			let n = 0;
			for (let j = 0; j < b.seats; j++) {
				n += c.seat[j * 4 + 1]! <= taken ? 1 : 0;
			}
			return n / b.seats;
		};
		assert.closeTo(sat(shareAt(c, 1)), 0.5, 0.01);
		assert.closeTo(sat(shareAt(c, 0.55)), 0.25, 0.01);
		assert.strictEqual(sat(0), 0);
		assert.strictEqual(sat(1), 1);
		// The best seats - low, near half court - taken first.
		const taken = takenAt(c, 0.2);
		let low = 0;
		let lowSat = 0;
		for (let j = 0; j < b.seats; j++) {
			if (b.seat[j * 4 + 2]! * b.unit < 15) {
				low++;
				lowSat += c.seat[j * 4 + 1]! <= taken ? 1 : 0;
			}
		}
		assert.isAbove(lowSat / low, 0.4);
	});

	test("the students on the Dean Dome's stage, no seats on it, on their feet all game - nobody else", async () => {
		const fs = await importNode("node:fs");
		const buf: Uint8Array = fs.readFileSync(
			"public/img/arena/bowl-deanDome.bin",
		);
		const b = parseBowl(
			buf.buffer.slice(
				buf.byteOffset,
				buf.byteOffset + buf.byteLength,
			) as ArrayBuffer,
		);
		const looks = fanLooks(HOME, AWAY, "fans-e", undefined, false);
		const c = seatCrowd(b, looks, pool(looks.length), "fans-e", false);
		let stage = 0;
		for (let j = 0; j < b.seats; j++) {
			const x = b.seat[j * 4]! * b.unit;
			const z = b.seat[j * 4 + 2]! * b.unit;
			const stood = (c.seat[j * 4 + 3]! & 16) !== 0;
			if (stood) {
				stage++;
				assert.isTrue(x < -14 && x > -30 && z < 7, `${x}, ${z}`);
			}
		}
		assert.isAbove(stage, 150);
	});
});

describe("the people rendered in Blender", () => {
	test.each([
		["as they are", FAN_SHEET],
		["a phone's copy", FAN_SHEET_SMALL],
	] as const)(
		"each way a fan is, a block of them in the pictures, none over another: %s",
		(_, sheet) => {
			const [W, H] = sheet.size;
			const { gap } = sheet;
			const n = FAN_SHEET.models.length;
			assert.deepEqual(
				sheet.cells.map((c) => c.cell),
				[
					...FAN_POSES,
					"upTowel",
					"waveTowel",
					"satPhone",
					"sat45",
					"sat90",
					"clap45",
					"satPhone45",
					"satPhone90",
				],
			);
			const boxes = sheet.cells.map((c) => {
				const rows = Math.ceil(n / c.cols);
				assert.closeTo(c.wPx / c.w, c.hPx / c.h, 0.02);
				// (Round his middle, from under his seat to over his head.)
				assert.isBelow(c.left, 0);
				assert.isAbove(c.left + c.w, 0);
				assert.isAbove(c.h, 4);
				// (Sat, his picture down to his feet: his legs fill the room
				// between his row and the next.)
				assert.strictEqual(c.under > 1.45, /^(?:sat|clap)/.test(c.cell));
				return [
					c.x,
					c.top,
					c.x + Math.min(n, c.cols) * (c.wPx + gap) - gap,
					c.top + rows * (c.hPx + gap) - gap,
				] as const;
			});
			for (const [x0, y0, x1, y1] of boxes) {
				assert.isAtLeast(x0, 0);
				assert.isAtLeast(y0, 0);
				assert.isAtMost(x1, W);
				assert.isAtMost(y1, H);
			}
			boxes.forEach((a, i) => {
				boxes.slice(i + 1).forEach((b) => {
					assert.isTrue(
						a[2] <= b[0] || b[2] <= a[0] || a[3] <= b[1] || b[3] <= a[1],
					);
				});
			});
		},
	);

	test("a phone's copy: the same ways, all that is drawn of each in it", () => {
		for (const [i, c] of FAN_SHEET.cells.entries()) {
			const s = FAN_SHEET_SMALL.cells[i]!;
			assert.strictEqual(s.cell, c.cell);
			for (const [up, from, to] of FAN_EDGES[c.cell]) {
				assert.isAtLeast(up, -c.under - 1e-3);
				assert.isAtMost(up, s.h - s.under + 1e-3);
				assert.isAtLeast(from, s.left - 1e-3);
				assert.isAtMost(to, s.left + s.w + 1e-3);
			}
		}
	});

	test("no bigger to fetch, make ready and hold than they were as plain people (12-28)", () => {
		assert.isAtMost(FAN_SHEET.size[0] * FAN_SHEET.size[1], 2048 * 751);
		assert.isAtMost(
			FAN_SHEET_SMALL.size[0] * FAN_SHEET_SMALL.size[1],
			1024 * 536,
		);
	});

	test("drawn no more of each picture than there is somebody in", () => {
		for (const c of FAN_SHEET.cells) {
			const [foot, middle, top] = FAN_EDGES[c.cell];
			assert.isBelow(foot[0], middle[0]);
			assert.isBelow(middle[0], top[0]);
			assert.isAtLeast(foot[0], -c.under - 1e-3);
			assert.isAtMost(top[0], c.h - c.under + 1e-3);
			for (const [, from, to] of [foot, middle, top]) {
				assert.isBelow(from, to);
				assert.isAtLeast(from, c.left - 1e-3);
				assert.isAtMost(to, c.left + c.w + 1e-3);
			}
			const across = (e: readonly [number, number, number]) => e[2] - e[1];
			const drawn =
				((across(foot) + across(middle)) / 2) * (middle[0] - foot[0]) +
				((across(middle) + across(top)) / 2) * (top[0] - middle[0]);
			// (A square foot is a square foot: what a fan costs the card.)
			assert.isBelow(
				drawn,
				c.cell.endsWith("Towel") || c.cell === "wave" ? 18.5 : 12.5,
			);
		}
	});

	test("each fan one of them - a boy a boy, in his jersey a jersey - as near as there is", () => {
		const looks = fanLooks(HOME, AWAY, "fans-m", undefined, false);
		const kids = FAN_SHEET.models.some((m) => m.build === "kid");
		const jerseys = FAN_SHEET.models.some((m) => m.outfit === "jersey");
		for (const l of looks) {
			const m = FAN_SHEET.models[l.model];
			assert.isDefined(m);
			if (kids) {
				assert.strictEqual(m!.build === "kid", l.kid);
			}
		}
		const who = {
			kid: false,
			female: false,
			outfit: "jersey",
			cap: false,
		} as const;
		for (const r of [0, 0.3, 0.7, 0.999]) {
			const m = FAN_SHEET.models[fanModelOf(who, r)]!;
			if (jerseys) {
				assert.strictEqual(m.outfit, "jersey");
			}
		}
	});

	test.each([
		// (As big as it comes out, in 1000 px: MB of the card, four times that
		// and a third.)
		[FAN_SHEET, 3072],
		[FAN_SHEET_SMALL, 1012],
	] as const)(
		"put together once a game: a block for each way he is, his every picture in it fitting his cell, none over another: %#",
		(sheet, most) => {
			const n = 114;
			const lay = bakeLayout(n, sheet);
			// (Each way in FAN_POSES' order, then sat from half way round to his
			// side and off it: every cell in one of them.)
			assert.deepEqual(
				lay.blocks.map((b) => b.cells.map((c) => c.cell)),
				[
					["sat", "satPhone"],
					["up", "upTowel"],
					["wave", "waveTowel"],
					["clap"],
					["still"],
					["sat45", "satPhone45"],
					["sat90", "satPhone90"],
					["clap45"],
				],
			);
			let below = 0;
			for (const b of lay.blocks) {
				assert.isAtLeast(b.y, below);
				const rows = Math.ceil(n / b.cols);
				assert.isAtMost(b.cols * b.bw + (b.cols - 1) * lay.gap, lay.w);
				below = b.y + rows * (b.bh + lay.gap);
				for (const c of b.cells) {
					assert.isAtMost(c.wPx, b.bw);
					assert.isAtMost(c.hPx, b.bh);
				}
			}
			assert.isAtMost(below, lay.h);
			assert.isBelow((lay.w * lay.h) / 1000, most);
		},
	);

	test("from behind as well only for whoever is sat up there with them", () => {
		for (const sheet of [FAN_SHEET, FAN_SHEET_SMALL]) {
			const lay = bakeLayout(114, sheet);
			const all = bakeLayout(114, sheet, true);
			assert.strictEqual(all.blocks.length, lay.blocks.length + 3);
			assert.isBelow((all.w * all.h) / (lay.w * lay.h), 1.6);
		}
	});

	test("his colors in his row, then which of them he is and what he holds", () => {
		const looks = fanLooks(HOME, AWAY, "fans-p", undefined, true);
		const pal = fanPalette(looks);
		const W = FAN_PALETTE_W;
		assert.strictEqual(W, FAN_PARTS.length + 1);
		assert.strictEqual(pal.length, looks.length * W * 4);
		const hex = (i: number, k: number) =>
			`#${Array.from(pal.subarray((i * W + k) * 4, (i * W + k) * 4 + 3), (v) =>
				v.toString(16).padStart(2, "0"),
			).join("")}`;
		looks.forEach((l, i) => {
			assert.strictEqual(
				hex(i, FAN_PARTS.indexOf("skin")),
				l.fan.skin.toLowerCase(),
			);
			assert.strictEqual(
				hex(i, FAN_PARTS.indexOf("hair")),
				l.hair.toLowerCase(),
			);
			const info = pal.slice((i * W + W - 1) * 4, (i * W + W) * 4);
			assert.strictEqual(info[0], l.model);
			assert.strictEqual(info[1], l.towel ? 1 : l.phone ? 2 : 0);
			if (l.towel) {
				assert.strictEqual(
					hex(i, FAN_PARTS.indexOf("extra")),
					l.towel.toLowerCase(),
				);
			}
		});
		assert.isTrue(looks.some((l) => l.towel));
	});
});

describe("what a pro crowd wears", () => {
	test("most of the home side's fans came as they were, not in its colors", () => {
		const looks = fanLooks(HOME, AWAY, "clothes", undefined, false);
		const home = looks.filter((l) => l.homeFan);
		assert.isAbove(home.length, looks.length / 4);
		const share =
			home.filter((l) => HOME.colors.slice(0, 2).includes(l.color)).length /
			home.length;
		assert.isAbove(share, 0.3);
		assert.isBelow(share, 0.75);
	});
});

describe("a neutral floor's crowd (a college tournament's)", () => {
	test("each school's fans at its own end, neutrals between, no color-out", async () => {
		const b = await bowl();
		const looks = fanLooks(
			HOME,
			AWAY,
			"neutral",
			undefined,
			false,
			0.8,
			undefined,
			true,
		);
		const third = looks.length / 3;
		// The thirds: the home side's, the visitors', and neutrals.
		for (const [i, l] of looks.entries()) {
			if (i < third) {
				assert.isTrue(l.homeFan);
			} else if (i < 2 * third) {
				assert.isTrue(l.roadFan);
			} else {
				assert.isTrue(l.neutralFan);
				assert.isFalse(l.homeFan);
			}
		}
		// (Nearly all of a school's in its colors.)
		const inColors = (from: FanLook[], colors: string[]) =>
			from.filter((l) => colors.includes(l.color)).length / from.length;
		for (const [side, team] of [
			[looks.slice(0, third), HOME],
			[looks.slice(third, 2 * third), AWAY],
		] as const) {
			assert.isAbove(inColors(side, team.colors.slice(0, 2)), 0.65);
		}
		// The visitors' fans in jerseys and with towels too.
		assert.isTrue(
			looks.slice(third, 2 * third).some((l) => l.fan.number !== undefined),
		);
		const c = seatCrowd(
			b,
			looks,
			pool(looks.length),
			"neutral",
			false,
			{ att: 15000, capacity: 18000, hype: 0.8, sold: true },
			[0.3, 0.25],
		);
		// By end: the home side's at the right (its bench's end), the
		// visitors' at the left.
		const ends = [
			{ home: 0, road: 0, n: 0 },
			{ home: 0, road: 0, n: 0 },
		];
		for (let j = 0; j < b.seats; j++) {
			const flags = c.seat[j * 4 + 3]!;
			const stands = flags & 3;
			if (stands === 0) {
				continue;
			}
			const who = c.seat[j * 4]!;
			const e = ends[stands - 1]!;
			e.n += 1;
			if (who < third) {
				e.home += 1;
			} else if (who < 2 * third) {
				e.road += 1;
			}
			// Visitors and neutrals both go by the visitors' crowd.
			assert.strictEqual((flags & 8) !== 0, who >= third);
		}
		assert.isAbove(ends[1]!.home / ends[1]!.n, 0.45);
		assert.isBelow(ends[1]!.road / ends[1]!.n, 0.15);
		assert.isAbove(ends[0]!.road / ends[0]!.n, 0.35);
		assert.isBelow(ends[0]!.home / ends[0]!.n, 0.15);
		assert.closeTo(c.fill, 15000 / 18000, 1e-9);
	});
});
