import { panAmFloor } from "./panAm.ts";
import { panAmBanners, panAmNumbers, panAmStudents } from "./panAmStands.ts";
import { houseSections } from "./seatMap.ts";
import { realRows } from "./seatRows.ts";
import { expect, test } from "vitest";
import { BUILT_IN_ABBREVS } from "../../../../common/collegeLogo.ts";
import { gameBowlKey, gameVenueName } from "./neutralSite.ts";
import { homeBenchLeft, parseBowl } from "./bowlData.ts";
import { sectionPlaces } from "./seatSections.ts";

test("Las Cruces and New Mexico State play in Pan Am for 2025–26 only", () => {
	const sid = BUILT_IN_ABBREVS.indexOf("LCR");
	const home = { sid, abbrev: "LCR", region: "Las Cruces" };
	expect(sid).toBeGreaterThanOrEqual(0);
	for (const region of ["Las Cruces", "New Mexico State"]) {
		const team = { ...home, region };
		expect(gameBowlKey(team, 2026, undefined)).toBe("college4");
		expect(gameVenueName(team, 2026, undefined)?.name).toBe("Pan American Center");
	}
	expect(homeBenchLeft("college4")).toBe(true);
	expect(gameVenueName(home, 2027, undefined)).toBeUndefined();
	expect(
		gameVenueName({ ...home, sid: sid + 1 }, 2026, undefined),
	).toBeUndefined();
});

test("Pan Am sections and board use the shipped geometry", async () => {
	const fs = await import(/* @vite-ignore */ "node:fs" as string);
	const { parseBoard } = await import("./gpu/scoreboard.ts");
	const read = (name: string) =>
		Uint8Array.from(fs.readFileSync("public/img/arena/" + name)).buffer;
	const bowl = parseBowl(read("bowl-college4.bin"));
	expect(bowl.anchors.roof).toBe(71);
	expect(bowl.seats).toBeGreaterThan(10000);
	const board = parseBoard(read("board-campusMid.bin"));
	expect(board.style).toBe("campusMid");
	for (const face of ["mainLong", "mainEnd"]) {
		expect(board.regions[face]?.ft).toEqual([18, 11.5]);
	}
	for (const ring of ["barLong", "barEnd", "lower"]) {
		expect(board.regions[ring]?.ft[1]).toBeCloseTo(3 + 3.375 / 12, 2);
	}
	// One continuous lower texture wraps the chamfered footprint.
	const width = 19 + 8.3125 / 12;
	const perimeter = 4 * (width - (2 - Math.SQRT2) * 1.23);
	expect(board.regions.lower!.ft[0]).toBeCloseTo(perimeter - 0.24, 2);
	const sections = sectionPlaces("college4");
	expect(sections?.length).toBeGreaterThan(30);
	const groups = houseSections(bowl, sections, realRows("college4"), "college4");
	const students = panAmStudents(bowl);
	expect(panAmStudents(bowl)).toBe(students);
	expect(students.length).toBe(bowl.seats);
	for (const name of ["102", "110", "114", "115", "116", "117", "118", "119"]) {
		const section = groups.find(group => group.name === name)!;
		const seats = section.rows.flatMap(row => row.seats);
		expect(seats.length).toBeGreaterThan(0);
		const expected = Number(name) >= 114 && Number(name) <= 118 ? 1 : 0;
		expect(seats.every(i => students[i] === expected)).toBe(true);
	}
	for (const [name, first, last] of [["102", "1", "22"], ["104", "9", "29"], ["109", "1", "22"], ["123", "1", "24"], ["208", "1", "15"]] as const) {
		const rows = groups.find(group => group.name === name)!.rows;
		expect(rows[0]?.name).toBe(first);
		expect(rows.at(-1)?.name).toBe(last);
		expect(rows.every(row => row.seats.length > 0)).toBe(true);
	}
});

test("Pan Am sideline cloths clear each other and the catwalk", () => {
	const banners = panAmBanners();
	expect(banners).toHaveLength(10);
	for (const [i, face] of banners.entries()) {
		const mount = face.mount!;
		expect(mount.z).toBeLessThan(54.5);
		expect(mount.y).toBeLessThan(0);
		if (i) expect(mount.x - banners[i - 1]!.mount!.x).toBeGreaterThan(6);
	}
	expect(banners.filter(face => face.back === "#fff")).toHaveLength(1);
});

test("Pan Am floor marks fit the court and clear the key boundaries", () => {
	const { logo, conferenceX, sponsorX, sponsorY } = panAmFloor;
	expect(logo.x + logo.width / 2).toBe(47);
	expect(logo.y + logo.height / 2).toBe(25);
	expect(conferenceX + 2).toBeLessThan(19);
	expect(conferenceX - 2).toBeGreaterThan(5.25 + 4);
	expect(sponsorX - 6).toBeGreaterThan(47);
	expect(sponsorY + 2).toBeLessThan(50);
	expect(Math.hypot(94 - 5.25 - sponsorX - 6, sponsorY - 2 - 25)).toBeGreaterThan(22.15);
});

test("Pan Am retired numbers hang in separate pairs facing the court", () => {
	const numbers = panAmNumbers();
	const labels: string[] = [];
	const ctx = {
		scale() {},
		fillRect() {},
		fillText(value: string) {
			labels.push(value);
		},
	} as unknown as Parameters<(typeof numbers)[number]["paint"]>[0];
	for (const [i, face] of numbers.entries()) {
		const mount = face.mount!;
		expect(mount.y).toBeGreaterThan(50);
		expect(mount.yaw).toBe(Math.PI);
		expect(mount.z).toBeLessThan(54.5);
		if (i) expect(numbers[i - 1]!.mount!.x - mount.x).toBeGreaterThan(6);
		face.paint(ctx, 1);
	}
	expect(labels.filter(label => label !== "NM STATE")).toEqual([
		"44", "LACEY", "31", "PRICE", "22", "COLLINS", "24", "WILLIAMSON",
	]);
});
