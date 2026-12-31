import { fiservStudents } from "./fiservStudents.ts";
import { expect, test } from "vitest";
import { BUILT_IN_ABBREVS } from "../../../../common/collegeLogo.ts";
import { gameBowlKey, gameVenueName } from "./neutralSite.ts";
import { buildingBoard, homeBenchLeft, parseBowl } from "./bowlData.ts";
import { barnStudents } from "./barnStudents.ts";
import { houseSections } from "./seatMap.ts";
import { sectionPlaces } from "./seatSections.ts";
import { realRows } from "./seatRows.ts";
import { seatStand } from "./cameraView.ts";
import { sitsUp } from "./sightLine.ts";

const sid = BUILT_IN_ABBREVS.indexOf("MIL");
const home = { sid, abbrev: "MIL", region: "Milwaukee" };
test("Marquette uses the shared building only on its own floor", () => {
	expect(sid).toBeGreaterThanOrEqual(0);
	for (const region of ["Marquette", "Milwaukee"]) {
		const school = { ...home, region };
		expect(gameBowlKey(school, 2026, undefined)).toBe("milwaukee");
		expect(gameVenueName(school, 2026, undefined)?.name).toBe("Fiserv Forum");
	}
	expect(gameBowlKey({ ...home, sid: sid + 1 }, 2026, undefined)).not.toBe(
		"milwaukee",
	);
	expect(gameBowlKey(home, 2025, undefined)).not.toBe("milwaukee");
	expect(
		gameBowlKey(home, 2026, {
			titles: [],
			retired: [],
			own: { building: "knight" },
		}),
	).toBe("knight");
	expect(
		gameVenueName({ abbrev: "MIL", region: "Milwaukee" }, 2026, undefined),
	).toBeUndefined();
	expect(homeBenchLeft("milwaukee")).toBe(false);
	expect(buildingBoard("milwaukee")).toBe("flare");
});

test("the shared bake supplies the college end banks, board and seat cameras", async () => {
	const fs = await import(/* @vite-ignore */ "node:fs" as string);
	const { parseBoard } = await import("./gpu/scoreboard.ts");
	const read = (name: string) =>
		Uint8Array.from(fs.readFileSync("public/img/arena/" + name)).buffer;
	const bowl = parseBowl(read("bowl-milwaukee.bin"));
	expect(parseBoard(read("board-flare.bin")).points).toBeGreaterThan(0);
	const groups = houseSections(
		bowl,
		sectionPlaces("milwaukee"),
		realRows("milwaukee"),
	);
	const mask = fiservStudents(bowl);
	expect(mask.length).toBe(bowl.seats);
	const changed = bowl.seat.slice();
	changed[0] = changed[0]! + 1;
	expect(fiservStudents({ ...bowl, seat: changed }).some(Boolean)).toBe(false);
	const choose = barnStudents(
		bowl,
		[
			{ homeFan: false, kid: false },
			{ homeFan: true, kid: false },
		],
		false,
		mask,
	);
	const sections = ["101", "110", "111", "112", "113", "121", "122"];
	const ids = groups
		.filter((b) => sections.includes(b.name))
		.flatMap((b) => b.rows.flatMap((r) => r.seats))
		.sort((a, b) => a - b);
	const selected = Array.from(mask.keys()).filter(
		(i) => choose(0, 0, 0, 0, i) === 1,
	);
	expect(selected).toEqual(ids);
	for (const name of ["101", "112", "117", "207"]) {
		const rows = groups.find((b) => b.name === name)!.rows;
		const row = rows[Math.floor(rows.length / 2)]!;
		const i = row.seats[Math.floor(row.seats.length / 2)]!;
		expect(
			sitsUp(bowl, (h) => seatStand(bowl, i, 1, h).seat!.seat.eye),
		).toBeDefined();
	}
});
