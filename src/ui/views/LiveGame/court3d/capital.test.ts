import { nationalSitesFor } from "../../../../common/collegeSites.ts";
import { capitalStudents } from "./capitalStudents.ts";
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

const sid = BUILT_IN_ABBREVS.indexOf("WAS");
const home = { sid, abbrev: "WAS", region: "Washington" };
test("Washington uses the shared building only on its own floor", () => {
	expect(sid).toBeGreaterThanOrEqual(0);
	expect(gameBowlKey({ ...home, region: "Georgetown" }, 2027, undefined)).toBe(
		"washington",
	);

	expect(gameBowlKey(home, 2027, undefined)).toBe("washington");
	expect(gameVenueName(home, 2027, undefined)?.name).toBe("Capital One Arena");
	expect(gameBowlKey({ ...home, sid: sid + 1 }, 2027, undefined)).not.toBe(
		"washington",
	);
	expect(gameBowlKey(home, 2026, undefined)).not.toBe("washington");
	expect(
		gameBowlKey(home, 2027, {
			titles: [],
			retired: [],
			own: { building: "knight" },
		}),
	).toBe("knight");
	expect(
		gameVenueName({ abbrev: "WAS", region: "Washington" }, 2027, undefined),
	).toBeUndefined();
	expect(homeBenchLeft("washington")).toBe(true);
	expect(buildingBoard("washington")).toBe("tiers");
});

test("the shared bake supplies the college end banks, board and seat cameras", async () => {
	const fs = await import(/* @vite-ignore */ "node:fs" as string);
	const { parseBoard } = await import("./gpu/scoreboard.ts");
	const read = (name: string) =>
		Uint8Array.from(fs.readFileSync("public/img/arena/" + name)).buffer;
	const bowl = parseBowl(
		process.env.CAPITAL_BOWL
			? Uint8Array.from(fs.readFileSync(process.env.CAPITAL_BOWL)).buffer
			: read("bowl-washington.bin"),
	);
	expect(parseBoard(read("board-tiers.bin")).points).toBeGreaterThan(0);
	const groups = houseSections(
		bowl,
		sectionPlaces("washington"),
		realRows("washington"),
	);
	const mask = capitalStudents(bowl);
	expect(mask.length).toBe(bowl.seats);
	const changed = bowl.seat.slice();
	changed[0] = changed[0]! + 1;
	expect(capitalStudents({ ...bowl, seat: changed }).some(Boolean)).toBe(false);
	const choose = barnStudents(
		bowl,
		[
			{ homeFan: false, kid: false },
			{ homeFan: true, kid: false },
		],
		false,
		mask,
	);
	const sections = ["105", "106", "116", "117"];
	const ids = groups
		.filter((b) => sections.includes(b.name))
		.flatMap((b) => b.rows.flatMap((r) => r.seats))
		.sort((a, b) => a - b);
	const selected = Array.from(mask.keys()).filter(
		(i) => choose(0, 0, 0, 0, i) === 1,
	);
	// Ticket rows can share a rendered crowd anchor.
	expect(selected).toEqual([...new Set(ids)]);
	for (const name of ["105", "106", "117", "112"]) {
		const rows = groups.find((b) => b.name === name)!.rows;
		const row = rows[Math.floor(rows.length / 2)]!;
		const i = row.seats[Math.floor(row.seats.length / 2)]!;
		expect(
			sitsUp(bowl, (h) => seatStand(bowl, i, 1, h).seat!.seat.eye),
		).toBeDefined();
	}
});

test("the March 2026 East regional uses Washington without Georgetown branding", () => {
	const site = nationalSitesFor(2026, undefined).regional[0]!;
	expect(site.city).toBe("Washington");
	const arena = { site, titles: [], retired: [] };
	expect(gameBowlKey(undefined, 2026, arena)).toBe("washington");
	expect(gameVenueName(undefined, 2026, arena)).toBeUndefined();
	expect(gameBowlKey(undefined, 2026, {
		...arena,
		site: { ...site, building: "newyork" },
	})).toBe("newyork");
});
