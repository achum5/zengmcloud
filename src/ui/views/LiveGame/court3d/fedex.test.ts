import { fedexStudents } from "./fedexStudents.ts";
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

const sid = BUILT_IN_ABBREVS.indexOf("MEM");
const home = { sid, abbrev: "MEM", region: "Memphis" };
test("Memphis uses the shared building only on its own floor", () => {
	expect(sid).toBeGreaterThanOrEqual(0);

	expect(gameBowlKey(home, 2026, undefined)).toBe("memphis");
	expect(gameVenueName(home, 2026, undefined)?.name).toBe("FedExForum");
	expect(gameBowlKey({ ...home, sid: sid + 1 }, 2026, undefined)).not.toBe(
		"memphis",
	);
	expect(gameBowlKey(home, 2025, undefined)).not.toBe("memphis");
	expect(
		gameBowlKey(home, 2026, {
			titles: [],
			retired: [],
			own: { building: "knight" },
		}),
	).toBe("knight");
	expect(
		gameVenueName({ abbrev: "MEM", region: "Memphis" }, 2026, undefined),
	).toBeUndefined();
	expect(homeBenchLeft("memphis")).toBe(false);
	expect(buildingBoard("memphis")).toBe("cushion");
});

test("the shared bake supplies the college end banks, board and seat cameras", async () => {
	const fs = await import(/* @vite-ignore */ "node:fs" as string);
	const { parseBoard } = await import("./gpu/scoreboard.ts");
	const read = (name: string) =>
		Uint8Array.from(fs.readFileSync("public/img/arena/" + name)).buffer;
	const bowl = parseBowl(
		process.env.FEDEX_BOWL
			? Uint8Array.from(fs.readFileSync(process.env.FEDEX_BOWL)).buffer
			: read("bowl-memphis.bin"),
	);
	expect(parseBoard(read("board-cushion.bin")).points).toBeGreaterThan(0);
	const groups = houseSections(
		bowl,
		sectionPlaces("memphis"),
		realRows("memphis"),
	);
	const mask = fedexStudents(bowl);
	expect(mask.length).toBe(bowl.seats);
	const changed = bowl.seat.slice();
	changed[0] = changed[0]! + 1;
	expect(fedexStudents({ ...bowl, seat: changed }).some(Boolean)).toBe(false);
	const choose = barnStudents(
		bowl,
		[
			{ homeFan: false, kid: false },
			{ homeFan: true, kid: false },
		],
		false,
		mask,
	);
	const sections = ["101", "102", "117", "118"];
	const ids = groups
		.filter((b) => sections.includes(b.name))
		.flatMap((b) => b.rows.flatMap((r) => r.seats))
		.sort((a, b) => a - b);
	const selected = Array.from(mask.keys()).filter(
		(i) => choose(0, 0, 0, 0, i) === 1,
	);
	// Ticket rows can share a rendered crowd anchor.
	expect(selected).toEqual([...new Set(ids)]);
	for (const name of ["101", "102", "117", "207"]) {
		const rows = groups.find((b) => b.name === name)!.rows;
		const row = rows[Math.floor(rows.length / 2)]!;
		const i = row.seats[Math.floor(row.seats.length / 2)]!;
		expect(
			sitsUp(bowl, (h) => seatStand(bowl, i, 1, h).seat!.seat.eye),
		).toBeDefined();
	}
});
