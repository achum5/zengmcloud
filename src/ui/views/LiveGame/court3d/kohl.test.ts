import { kohlDedications, kohlLines, kohlStripeOpponent } from "./kohl.ts";
import { courtInkOf } from "../../../../common/courtInks.ts";
import { kohlBanners, kohlFlags, kohlHockey, kohlHockeyYears } from "./kohlBanners.ts";
import { expect, test } from "vitest";
import { BUILT_IN_ABBREVS } from "../../../../common/collegeLogo.ts";
import { gameBowlKey, gameVenueName } from "./neutralSite.ts";
import { homeBenchLeft, parseBowl } from "./bowlData.ts";
import { houseSeats, houseSections } from "./seatMap.ts";
import { sectionPlaces } from "./seatSections.ts";
import { realRows } from "./seatRows.ts";
import { kohlStudents, kohlStripes, seatKohl } from "./kohlStudents.ts";

test("Madison and Wisconsin play in Kohl for 2025–26 only", () => {
	const sid = BUILT_IN_ABBREVS.indexOf("MAD");
	const home = { sid, abbrev: "MAD", region: "Madison" };
	expect(sid).toBeGreaterThanOrEqual(0);
	for (const region of ["Madison", "Wisconsin"]) {
		const team = { ...home, region };
		expect(gameBowlKey(team, 2026, undefined)).toBe("college2");
		expect(gameVenueName(team, 2026, undefined)?.name).toBe("Kohl Center");
	}
	expect(homeBenchLeft("college2")).toBe(false);
	expect(gameVenueName(home, 2027, undefined)).toBeUndefined();
	expect(
		gameVenueName({ ...home, sid: sid + 1 }, 2026, undefined),
	).toBeUndefined();
});

test("Kohl reserved banks and board use the shipped geometry", async () => {
	const fs = await import(/* @vite-ignore */ "node:fs" as string);
	const { parseBoard } = await import("./gpu/scoreboard.ts");
	const read = (name: string) =>
		Uint8Array.from(fs.readFileSync("public/img/arena/" + name)).buffer;
	const bowl = parseBowl(read("bowl-college2.bin"));
	expect(parseBoard(read("board-campus.bin")).style).toBe("campus");
	const board = parseBoard(read("board-kohl.bin"));
	expect(board.style).toBe("kohl");
	expect(board.regions.kohlName).toBeDefined();
	expect(board.regions.mainLong!.ft).toEqual(board.regions.mainEnd!.ft);
	expect((board.regions.barLong!.ft[0] + 0.24) * 4).toBeCloseTo(48 * 35 * Math.sin(Math.PI / 48), 1);
	expect(read("board-kohl-light.png").byteLength).toBeGreaterThan(0);
	const groups = houseSections(bowl, sectionPlaces("college2"), realRows("college2"));
	const stripes = kohlStripes(bowl);
	for (const name of ["101", "102", "114", "215", "316", "322"]) {
		const expected = ["102", "322"].includes(name) ? 1 : 2;
		const section = groups.find(g => g.name === name)!;
		for (const row of section.rows) {
			expect(row.seats.every(i => stripes[i] === expected)).toBe(true);
		}
		expect(section.spare.every(i => stripes[i] === 0)).toBe(true);
	}
	const mask = kohlStudents(bowl);
	expect(bowl.seats).toBe(17678);
	expect(groups).toHaveLength(89);
	expect(mask.reduce((a, b) => a + b, 0)).toBe(1879);
	for (const name of ["313", "317"]) {
		const rows = groups.find(g => g.name === name)!.rows;
		expect(rows.slice(-5).map(r => r.name)).toEqual(["G", "H", "J", "K", "L"]);
		for (const [index, row] of rows.entries()) {
			expect(row.seats.every(i => mask[i] === Number(index >= rows.length - 5))).toBe(true);
		}
	}
	for (const row of groups.find(g => g.name === "115")!.rows) {
		const count = row.seats.filter(i => mask[i]).length;
		expect(Math.abs(count * 2 - row.seats.length)).toBeLessThanOrEqual(1);
	}
	for (const name of ["114", "116", "117", "215", "315", "101"]) {
		const seats = groups.find(g => g.name === name)!.rows.flatMap(r => r.seats);
		expect(seats.length).toBeGreaterThan(0);
		expect(seats.every(i => mask[i] === (name === "101" ? 0 : 1))).toBe(true);
	}
});

test("Kohl occupancy counts the separate courtside spectators once", async () => {
	const fs = await import(/* @vite-ignore */ "node:fs" as string);
	const { takenAt } = await import("./bowlFans.ts");
	const bowl = parseBowl(Uint8Array.from(fs.readFileSync("public/img/arena/bowl-college2.bin")).buffer);
	const chairs = houseSeats(bowl).seats - bowl.seats;
	const spare = houseSections(bowl, sectionPlaces("college2"), realRows("college2")).flatMap(g => g.spare);
	expect(chairs).toBe(183);
	expect(spare).toHaveLength(1389);
	for (const fill of [0, 0.5, 1]) {
		const seat = new Uint16Array(bowl.seats * 4);
		const crowd = { seat, wants: new Uint16Array(bowl.seats), fill };
		seatKohl(bowl, crowd);
		const limit = takenAt(crowd, crowd.fill);
		const target = Math.max(0, 16838 * fill - chairs);
		expect(crowd.wants.filter(rank => rank <= limit)).toHaveLength(target);
		expect(spare.filter(i => seat[i * 4 + 1]! <= limit)).toHaveLength(
			Math.max(0, target - (bowl.seats - spare.length)),
		);
	}
});

test("Kohl cloth keeps permanent bays clear of the board and league duplicates", () => {
	const honors = kohlBanners([], []);
	expect(honors).toHaveLength(8);
	const supplied = kohlBanners([1941], [{ number: "24" }]);
	expect(supplied.map(face => face.mount)).toEqual(
		honors.filter((_, i) => i !== 0 && i !== 6).map(face => face.mount),
	);
	const flags = kohlFlags();
	expect(flags).toHaveLength(2);
	for (const row of [honors, flags]) {
		for (const [i, face] of row.entries()) {
			expect(face.shape).toBe("wide");
			const bottom = face.mount!.z - 11 * 0.62 * face.scale;
			expect(bottom).toBeGreaterThan(61.2 + 3.4);
			if (i > 0) {
				expect(face.mount!.x - row[i - 1]!.mount!.x).toBeGreaterThan(11 * face.scale);
			}
		}
	}
});

test("Kohl uses white lines and opposing court dedications clear of center art", () => {
	expect(courtInkOf(kohlLines).all).toBe("#ffffff");
	const [near, far] = kohlDedications;
	expect(far.x + near.x).toBe(94);
	expect(far.y + near.y).toBe(50);
	expect(far.turn - near.turn).toBe(180);
	for (const { x, y } of kohlDedications) {
		expect(Math.abs(x - 47) - 9).toBeGreaterThan(10);
		expect(Math.abs(y - 25)).toBeGreaterThan(19);
		expect(Math.abs(y - 25)).toBeLessThan(24);
	}
});

test("Kohl hockey honors face center from the opposite rail", () => {
	expect(kohlHockeyYears).toEqual([1973, 1977, 1981, 1983, 1990, 2006]);
	const hockey = kohlHockey();
	expect(hockey).toHaveLength(6);
	for (const [i, face] of hockey.entries()) {
		const mount = face.mount!;
		expect(mount.y - 25).toBe(25 - kohlBanners([], [])[0]!.mount!.y);
		expect(mount.yaw).toBe(Math.PI);
		if (i > 0) {
			expect(hockey[i - 1]!.mount!.x - mount.x).toBeGreaterThan(11 * face.scale);
		}
	}
});

test("Kohl stripe night requires the built-in Spartans and their real name", () => {
	const sid = BUILT_IN_ABBREVS.indexOf("ELA");
	const opponent = { region: "Michigan State", abbrev: "ELA" };
	expect(kohlStripeOpponent(opponent, sid)).toBe(true);
	expect(kohlStripeOpponent(opponent, sid + 1)).toBe(false);
	expect(kohlStripeOpponent({ ...opponent, region: "East Lansing" }, sid)).toBe(false);
});
