import { mackeyFloor } from "./mackey.ts";
import { expect, test } from "vitest";
import { BUILT_IN_ABBREVS } from "../../../../common/collegeLogo.ts";
import { gameBowlKey, gameVenueName } from "./neutralSite.ts";
import { homeBenchLeft, parseBowl } from "./bowlData.ts";
import { houseSections } from "./seatMap.ts";
import { sectionPlaces } from "./seatSections.ts";
import { realRows } from "./seatRows.ts";
import { seatStand } from "./cameraView.ts";
import { sitsUp } from "./sightLine.ts";
import { paintCrew, seatMackey, mackeyBowlFill, mackeyStudents } from "./mackeyStudents.ts";

test("West Lafayette and Purdue play in Mackey for 2025–26 only", () => {
	const sid = BUILT_IN_ABBREVS.indexOf("WLA");
	const home = { sid, abbrev: "WLA", region: "West Lafayette" };
	expect(sid).toBeGreaterThanOrEqual(0);
	for (const region of ["West Lafayette", "Purdue"]) {
		const team = { ...home, region };
		expect(gameBowlKey(team, 2026, undefined)).toBe("college3");
		expect(gameVenueName(team, 2026, undefined)?.name).toBe("Mackey Arena");
	}
	expect(homeBenchLeft("college3")).toBe(true);
	expect(gameVenueName(home, 2027, undefined)).toBeUndefined();
	expect(
		gameVenueName({ ...home, sid: sid + 1 }, 2026, undefined),
	).toBeUndefined();
});

test("Mackey reserved banks and seat cameras use the shipped geometry", async () => {
	const fs = await import(/* @vite-ignore */ "node:fs" as string);
	const { parseBoard } = await import("./gpu/scoreboard.ts");
	const read = (name: string) =>
		Uint8Array.from(fs.readFileSync("public/img/arena/" + name)).buffer;
	const bowl = parseBowl(read("bowl-college3.bin"));
	const board = parseBoard(read("board-mackey.bin"));
	expect(board.style).toBe("mackey");
	for (const panel of ["mainLong", "mainEnd"]) {
		const [width, height] = board.regions[panel]!.ft;
		expect(width).toBeCloseTo(19, 1);
		expect(height).toBe(13);
	}
	// Four feeds share the 109 ft ring. Each has a 0.12 ft inset at both ends.
	expect((board.regions.barLong!.ft[0] + 0.24) * 4).toBeCloseTo(109, 2);
	expect(board.regions.barLong!.ft[1]).toBe(3);
	expect(board.regions.mackeyName).toBeDefined();
	expect(board.regions.mackeyVideo!.ft).toEqual([20, 11]);
	expect(board.regions.mackeyRibbon!.ft).toEqual([47, 3]);
	expect(read("board-mackey-light.png").byteLength).toBeGreaterThan(0);
	const groups = houseSections(
		bowl,
		sectionPlaces("college3"),
		realRows("college3"),
	);
	const mask = mackeyStudents(bowl);
	expect(bowl.seats).toBe(15375);
	const floor = groups.filter(g => g.name.startsWith("Courtside "))
		.flatMap(g => g.rows.flatMap(r => r.seats));
	expect(floor).toHaveLength(183);
	expect(groups.flatMap(g => g.spare)).toHaveLength(970);
	const { takenAt } = await import("./bowlFans.ts");
	const spare = groups.flatMap(g => g.spare);
	const outside110 = groups.find(g => g.name === "110")!.spare;
	expect(outside110).toHaveLength(324);
	const seat = new Uint16Array(bowl.seats * 4);
	const wants = new Uint16Array(bowl.seats);
	for (let i = 0; i < bowl.seats; i++) seat[i * 4 + 1] = bowl.seats - i;
	for (const i of outside110) seat[i * 4 + 1] = 0;
	const crowd = { seat, wants, fill: 1 };
	seatMackey(bowl, crowd);
	const occupied = (fill: number) => {
		const limit = takenAt(crowd, fill);
		return spare.filter(i => seat[i * 4 + 1]! <= limit).length;
	};
	expect(occupied(mackeyBowlFill(bowl, 0.5))).toBe(0);
	expect(occupied(crowd.fill)).toBe(288);
	const soldOut = takenAt(crowd, crowd.fill);
	expect(outside110.filter(i => seat[i * 4 + 1]! <= soldOut)).toHaveLength(0);
	expect(seat[spare[0]! * 4 + 1]).toBeGreaterThanOrEqual(14405);
	expect(mackeyBowlFill(bowl, 0)).toBe(0);
	for (const fill of [0.5, 0.97, 1]) {
		expect(mackeyBowlFill(bowl, fill) * bowl.seats + floor.length)
			.toBeCloseTo(14876 * fill);
	}
	expect(mask.reduce((a, b) => a + b, 0)).toBe(4901);
	const studentSections = new Set(["4", "5", "13", "14", "104", "105", "106", "107", "114", "115", "116"]);
	const sections = groups.filter(g => !g.name.startsWith("Courtside "));
	expect(sections).toHaveLength(39);
	const shirt = { homeFan: true, kid: false, color: "#000000", fan: {} };
	const crew = paintCrew(bowl, [
		{ ...shirt, kid: true },
		{ ...shirt, homeFan: false },
		{ ...shirt, fan: { jacket: "#ff0000" } },
		shirt,
		{ ...shirt, color: "#cfb991" },
	]);
	const fallback = paintCrew(bowl, [{ ...shirt, color: "#cfb991" }]);
	const mapped = new Set<number>();
	const blocked: string[] = [];
	for (const { name, rows } of sections) {
		for (const row of rows) {
			for (const i of row.seats) {
				expect(mask[i]).toBe(Number(studentSections.has(name)));
				const lower = ["4", "5", "13", "14"].includes(name);
				expect(crew(i, 0, 4)).toBe(lower ? 3 : 4);
				expect(fallback(i, 0, 0)).toBe(0);
				mapped.add(i);
			}
			for (const i of [row.seats[0]!, row.seats[Math.floor(row.seats.length / 2)]!, row.seats.at(-1)!]) {
				if (sitsUp(bowl, h => seatStand(bowl, i, 1, h).seat!.seat.eye) === undefined) {
					blocked.push(name + "/" + row.name + "/" + i);
				}
			}
		}
	}
	expect(blocked).toEqual([]);
	expect(mapped.size).toBe(14405);
}, 60000);

test("a neutral Purdue game keeps its assigned building", () => {
	const home = {
		sid: BUILT_IN_ABBREVS.indexOf("WLA"),
		abbrev: "WLA",
		region: "Purdue",
	};
	const arena = {
		titles: [],
		retired: [],
		site: {
			city: "Philadelphia",
			state: "PA",
			latitude: 39.95,
			longitude: -75.17,
			seats: 20500,
			kind: "arena" as const,
			building: "philadelphia",
		},
	};
	expect(gameBowlKey(home, 2026, arena)).toBe("philadelphia");
	expect(gameVenueName(home, 2026, arena)).toBeUndefined();
});

test("Keady Court leaves the restricted area visible on black paint", async () => {
	const { courtInk, courtInkOf } = await import("../../../../common/courtInks.ts");
	const { mackeyLines } = await import("./mackey.ts");
	const ink = courtInkOf(mackeyLines);
	expect(courtInk(ink, "arc")).toBe("#111111");
	expect(courtInk(ink, "key")).toBe("#ffffff");
	expect(courtInk(ink, "inner")).toBeUndefined();
});
test("Mackey honors fit the far batten without repeating simulated title years", async () => {
	const { mackeyBanners } = await import("./mackeyBanners.ts");
	const { parseBanners, hangBanners } = await import("./bannerData.ts");
	const fs = await import(/* @vite-ignore */ "node:fs" as string);
	const read = (name: string) =>
		Uint8Array.from(fs.readFileSync("public/img/arena/" + name)).buffer;
	const a = parseBowl(read("bowl-college3.bin")).anchors;
	const rect = parseBanners(read("banners.bin")).shapes.find(
		(s) => s.shape === "rect",
	)!;
	const faces = mackeyBanners([]);
	expect(faces).toHaveLength(4);
	expect(mackeyBanners([1932, 2024, 2026])).toHaveLength(2);
	const run = {
		x: 47,
		y: a.y0 - a.balcony - 18,
		z: a.catwalk + 10,
		dx: 1,
		dy: 0,
		yaw: 0,
		length: 150,
	};
	const hung = hangBanners(
		faces.map((f) => ({
			w: rect.w * f.scale,
			variants: rect.variants,
		})),
		[run, { ...run, y: 25 }],
	);
	expect(hung).toHaveLength(4);
	for (const [i, h] of hung.entries()) {
		expect(h.y).toBeCloseTo(run.y);
		expect(Math.abs(h.x - run.x) + rect.w / 2).toBeLessThan(run.length / 2);
		if (i) expect(h.x - hung[i - 1]!.x).toBeGreaterThan(rect.w);
	}
});

test("Mackey medallion and Purdue fascia stay independent of live feeds", async () => {
	const { makeJumbotron, boardPicture } = await import("./jumbotron.ts");
	const board = (abbrev: string, style: "mackey" | "campus") =>
		makeJumbotron("cube", {
			home: { abbrev, region: abbrev === "PUR" ? "Purdue" : "West Lafayette" },
			away: undefined,
			logos: [],
			ads: [],
		}, style);
	const purdue = board("PUR", "mackey");
	const picture = (j: typeof purdue, region: string) =>
		boardPicture(j, region, "defense", true, undefined).key;
	const { LISTS_MEN } = await import("./gpu/scoreboard.ts");
	expect(LISTS_MEN.has("mackey")).toBe(true);
	const five = Array.from({ length: 5 }, (_, i) => ({ no: String(i), pf: 0, pts: 0 }));
	const panel = (clock: string, away = five) =>
		boardPicture(purdue, "mackeyVideo", "defense", true, {
			clock, period: "1", men: [away, five],
		}).key;
	expect(panel("9:00", [])).toBe(picture(purdue, "mackeyVideo"));
	const initial = panel("9:00");
	expect(initial).toMatch(/^mackey-five/);
	expect(panel("8:59")).toBe(initial);
	five[0]!.pts = 2;
	expect(panel("8:59")).not.toBe(initial);
	expect(picture(purdue, "belly")).toBe("mackey-basketball");
	expect(picture(purdue, "lower")).toBe("mackey-lower-name");
	expect(picture(board("WLA", "mackey"), "lower")).not.toBe("mackey-lower-name");
	expect(picture(board("PUR", "campus"), "belly")).not.toBe("mackey-basketball");
});

test("Mackey upper aisle entrances have clear approaches in the baked bowl", async () => {
	const fs = await import(/* @vite-ignore */ "node:fs" as string);
	const bowl = parseBowl(Uint8Array.from(fs.readFileSync("public/img/arena/bowl-college3.bin")).buffer);
	const { index, opaque, pos, unit, seat } = bowl;
	const floor = bowl.anchors.upperFront;
	// bowl.py divides each passage wall into three panels. Find the
	// floor-to-soffit edges, ignoring UV seams and triangle winding.
	const banks = Array.from({ length: 18 }, () => new Map<string, { x: number; y: number }>());
	for (let i = 0; i < opaque; i++) {
		const a = index[i]! * 3;
		const b = index[i % 3 === 2 ? i - 2 : i + 1]! * 3;
		if (pos[a] !== pos[b] || pos[a + 1] !== pos[b + 1]) continue;
		const z = pos[a + 2]! * unit;
		const other = pos[b + 2]! * unit;
		if (Math.abs(Math.min(z, other) - floor) > unit ||
			Math.abs(Math.abs(z - other) - 6.3) > 0.1) continue;
		const x = pos[a]! * unit - 47;
		const y = pos[a + 1]! * unit - 25;
		const sector = Math.floor((Math.atan2(y, x) / Math.PI + 1) * 9) % 18;
		banks[sector]!.set(`${x},${y}`, { x, y });
	}
	for (const bank of banks) {
		expect(bank.size).toBe(8);
		const sides = [...bank.values()].sort((a, b) =>
			Math.hypot(a.x, a.y) - Math.hypot(b.x, b.y));
		const a = sides[0]!;
		const b = sides[1]!;
		const width = Math.hypot(b.x - a.x, b.y - a.y);
		expect(width).toBeGreaterThan(6.9);
		const ux = (b.x - a.x) / width;
		const uy = (b.y - a.y) / width;
		const inward = Math.sign(a.y * ux - a.x * uy);
		for (let i = 0; i < bowl.seats; i++) {
			const z = seat[i * 4 + 2]! * unit;
			if (z < floor || z >= floor + 6.3) continue;
			const dx = seat[i * 4]! * unit - 47 - a.x;
			const dy = seat[i * 4 + 1]! * unit - 25 - a.y;
			const across = dx * ux + dy * uy;
			const depth = (dx * uy - dy * ux) * inward;
			// Four rows of two-foot treads in front of the soffit.
			if (depth > 0 && depth < 8 && Math.abs(across - width / 2) < 3.5) {
				throw new Error(`Seat ${i} in passage at ${a.x},${a.y}`);
			}
		}
	}
});

test("Mackey lane marks face opposite ends beside the free throw lines", () => {
	const [left, right] = mackeyFloor.lanes;
	expect(right.turn).toBe(90);
	expect(left.turn).toBe(-right.turn);
	expect(left.x + right.x).toBe(94);
	for (const x of [left.x, 94 - right.x]) {
		// Four feet deep, clear of both the stripe and restricted arc.
		expect(x + 2).toBeLessThan(19);
		expect(x - 2).toBeGreaterThan(5.25 + 4);
	}
	expect(mackeyFloor.baseline).toBe("BOILERMAKERS");
});

test("Mackey conference cloth clears the corner screens and distinguishes tournament wins", async () => {
	const { mackeyConference } = await import("./mackeyBanners.ts");
	const fs = await import(/* @vite-ignore */ "node:fs" as string);
	const { parseBanners } = await import("./bannerData.ts");
	const cloth = parseBanners(
		Uint8Array.from(fs.readFileSync("public/img/arena/banners.bin")).buffer,
	).shapes.find(s => s.shape === "long")!;
	const faces = mackeyConference();
	expect(faces).toHaveLength(28);
	const wins: string[] = [];
	for (const [i, face] of faces.entries()) {
		const lines: string[] = [];
		face.paint({
			scale() {}, fillRect() {},
			fillText(text: string) { lines.push(text); },
		} as unknown as Parameters<typeof face.paint>[0], 1);
		wins.push(lines.slice(5).join(" "));
		const m = face.mount!;
		const half = cloth.w * face.scale / 2;
		// Distance along the screen width axis at the nearest diagonal.
		const side = Math.sign(m.yaw);
		const lateral = ((m.x - 47) + side * (m.y - 25)) / Math.SQRT2;
		expect(Math.abs(lateral) - half).toBeGreaterThan(10.5);
		for (const other of faces.slice(0, i)) {
			const n = other.mount!;
			if (Math.abs(m.z - n.z) < cloth.h * face.scale) {
				expect(Math.hypot(m.x - n.x, m.y - n.y)).toBeGreaterThan(2 * half);
			}
		}
	}
	expect(new Set(wins).size).toBe(28);
	expect(wins.filter(w => w.includes("TOURNAMENT"))).toEqual(["2009 TOURNAMENT", "2023 TOURNAMENT"]);
	expect(wins.slice(-3)).toEqual(["2023", "2023 TOURNAMENT", "2024"]);
});
