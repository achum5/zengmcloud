import { expect, test } from "vitest";
import { BUILT_IN_ABBREVS } from "../../../../common/collegeLogo.ts";
import { gameBowlKey, gameVenueName } from "./neutralSite.ts";
import { homeBenchLeft, parseBowl } from "./bowlData.ts";
import { houseSections } from "./seatMap.ts";
import { sectionPlaces } from "./seatSections.ts";
import { realRows } from "./seatRows.ts";
import { seatStand } from "./cameraView.ts";
import { sitsUp } from "./sightLine.ts";
import { ruppStudents } from "./ruppStudents.ts";

test("Lexington and Kentucky play in Rupp for 2025–26 only", () => {
	const sid = BUILT_IN_ABBREVS.indexOf("LEX");
	const home = { sid, abbrev: "LEX", region: "Lexington" };
	expect(sid).toBeGreaterThanOrEqual(0);
	for (const region of ["Lexington", "Kentucky"]) {
		const team = { ...home, region };
		expect(gameBowlKey(team, 2026, undefined)).toBe("college1");
		expect(gameVenueName(team, 2026, undefined)?.name).toBe("Rupp Arena");
	}
	expect(homeBenchLeft("college1")).toBe(false);
	expect(gameVenueName(home, 2027, undefined)).toBeUndefined();
	expect(
		gameVenueName({ ...home, sid: sid + 1 }, 2026, undefined),
	).toBeUndefined();
});

test("Rupp reserved banks and seat cameras use the shipped geometry", async () => {
	const fs = await import(/* @vite-ignore */ "node:fs" as string);
	const { parseBoard } = await import("./gpu/scoreboard.ts");
	const read = (name: string) =>
		Uint8Array.from(fs.readFileSync("public/img/arena/" + name)).buffer;
	const bowl = parseBowl(read("bowl-college1.bin"));
	expect(parseBoard(read("board-campusLarge.bin")).points).toBeGreaterThan(0);
	const groups = houseSections(
		bowl,
		sectionPlaces("college1"),
		realRows("college1"),
	);
	const mask = ruppStudents(bowl);
	expect(bowl.seats).toBe(17276);
	expect(mask.reduce((a, b) => a + b, 0)).toBe(1668);
	for (const name of ["33", "34", "238", "240", "241", "14", "214"]) {
		const rows = groups.find((g) => g.name === name)!.rows;
		const row = rows[Math.floor(rows.length / 2)]!;
		const i = row.seats[Math.floor(row.seats.length / 2)]!;
		expect(mask[i]).toBe(name.endsWith("14") ? 0 : 1);
		expect(
			sitsUp(bowl, (h) => seatStand(bowl, i, 1, h).seat!.seat.eye),
		).toBeDefined();
	}
});

test("a neutral Kentucky game keeps its assigned building", () => {
	const home = {
		sid: BUILT_IN_ABBREVS.indexOf("LEX"),
		abbrev: "LEX",
		region: "Kentucky",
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
