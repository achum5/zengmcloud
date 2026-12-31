import { gardenBoardFor, gardenBoardCrest } from "./gardenBoard.ts";
import { gardenBanners } from "./gardenBanners.ts";
import { hangBanners } from "./bannerData.ts";
import { gardenPadFor } from "./gardenPad.ts";
import { gardenMark } from "./gardenCourt.ts";
import { msgStudents } from "./msgStudents.ts";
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

const conference = { titles: [], retired: [], conferenceHome: true };
const sid = BUILT_IN_ABBREVS.indexOf("QNS");
const home = { sid, abbrev: "QNS", region: "Queens" };
test("Queens uses the shared building for conference home games", () => {
	expect(sid).toBeGreaterThanOrEqual(0);
	expect(gameBowlKey(home, 2027, undefined)).not.toBe("newyork");
	expect(
		gameBowlKey(home, 2027, { titles: [], retired: [], gardenHome: true }),
	).toBe("newyork");
	expect(gameBowlKey({ ...home, region: "St. John’s" }, 2027, conference)).toBe(
		"newyork",
	);

	expect(gameBowlKey(home, 2027, conference)).toBe("newyork");
	expect(gameVenueName(home, 2027, conference)?.name).toBe(
		"Madison Square Garden",
	);
	expect(gameBowlKey({ ...home, sid: sid + 1 }, 2027, conference)).not.toBe(
		"newyork",
	);
	expect(gameBowlKey(home, 2026, conference)).not.toBe("newyork");
	expect(
		gameBowlKey(home, 2027, {
			titles: [],
			retired: [],
			conferenceHome: true,
			own: { building: "knight" },
		}),
	).toBe("knight");
	expect(
		gameVenueName({ abbrev: "QNS", region: "Queens" }, 2027, conference),
	).toBeUndefined();
	expect(homeBenchLeft("newyork")).toBe(true);
	expect(buildingBoard("newyork")).toBe("drum");
});

test("the shared bake supplies the college end banks, board and seat cameras", async () => {
	const fs = await import(/* @vite-ignore */ "node:fs" as string);
	const { parseBoard } = await import("./gpu/scoreboard.ts");
	const read = (name: string) =>
		Uint8Array.from(fs.readFileSync("public/img/arena/" + name)).buffer;
	const bowl = parseBowl(
		process.env.MSG_BOWL
			? Uint8Array.from(fs.readFileSync(process.env.MSG_BOWL)).buffer
			: read("bowl-newyork.bin"),
	);
	expect(parseBoard(read("board-drum.bin")).points).toBeGreaterThan(0);
	const groups = houseSections(
		bowl,
		sectionPlaces("newyork"),
		realRows("newyork"),
	);
	const mask = msgStudents(bowl);
	expect(mask.some(Boolean)).toBe(true);
	expect(mask.length).toBe(bowl.seats);
	const changed = bowl.seat.slice();
	changed[0] = changed[0]! + 1;
	expect(msgStudents({ ...bowl, seat: changed }).some(Boolean)).toBe(false);
	const choose = barnStudents(
		bowl,
		[
			{ homeFan: false, kid: false },
			{ homeFan: true, kid: false },
		],
		false,
		mask,
	);
	const sections = ["1", "2", "3"];
	const ids = groups
		.filter((b) => sections.includes(b.name))
		.flatMap((b) => b.rows.flatMap((r) => r.seats))
		.sort((a, b) => a - b);
	const selected = Array.from(mask.keys()).filter(
		(i) => choose(0, 0, 0, 0, i) === 1,
	);
	// Ticket rows can share a rendered crowd anchor.
	expect(selected).toEqual([...new Set(ids)]);
	for (const name of ["1", "2", "3", "112"]) {
		const rows = groups.find((b) => b.name === name)!.rows;
		const row = rows[Math.floor(rows.length / 2)]!;
		const i = row.seats[Math.floor(row.seats.length / 2)]!;
		expect(
			sitsUp(bowl, (h) => seatStand(bowl, i, 1, h).seat!.seat.eye),
		).toBeDefined();
	}
});

test("the Garden mark follows the real school name only", () => {
	expect(gardenMark("St. John's")).toBe(true);
	expect(gardenMark("St. John’s")).toBe(true);
	expect(gardenMark("Queens")).toBe(false);
	expect(gardenMark("New York")).toBe(false);
	expect(gardenMark()).toBe(false);
});

test("Garden sponsor stays on St. John's 2026-27 home setup", () => {
	expect(gardenPadFor("newyork", 2027, "St. John's", "QNS")).toBe(true);
	expect(gardenPadFor("newyork", 2027, "Queens", "QNS")).toBe(false);
	expect(gardenPadFor("newyork", 2027, "New York", "NYK")).toBe(false);
	expect(gardenPadFor("newyork", 2026, "St. John's", "QNS")).toBe(false);
	expect(gardenPadFor("barn", 2027, "St. John's", "QNS")).toBe(false);
});

test("the Garden banks keep their positions without crowding saved honors", () => {
	const faces = gardenBanners();
	expect(faces).toHaveLength(58);
	expect(faces.filter(f => f.mount!.x > 47)).toHaveLength(29);
	expect(faces.filter(f => f.back === "#113d89")).toHaveLength(18);
	expect(faces.filter(f => f.back === "#153778")).toHaveLength(14);
	const lastBlue = faces[22]!.mount!;
	const firstRed = faces[23]!.mount!;
	expect(Math.hypot(firstRed.x - lastBlue.x, firstRed.y - lastBlue.y)).toBeCloseTo(28, 0);
	const row = [{ x: 47, y: -60, z: 60, dx: 1, dy: 0, length: 20, yaw: 0 }];
	const honor = { w: 6, variants: 2 };
	const hung = hangBanners(
		[honor, ...faces.map((f) => ({ ...honor, mount: f.mount }))],
		row,
	);
	expect(hung[0]).toEqual(hangBanners([honor], row)[0]);
	for (const [i, h] of hung.slice(1).entries()) {
		expect(h).toMatchObject(faces[i]!.mount!);
		if (i > 0)
			expect(Math.hypot(h.x - hung[i]!.x, h.y - hung[i]!.y)).toBeGreaterThan(6);
	}
});

test("Garden lower screen leaves custom signs and Knicks games alone", async () => {
	const { makeJumbotron, boardPicture } = await import("./jumbotron.ts");
	const j = makeJumbotron(
		"cube",
		{
			home: { ...home, arena: "Madison Square Garden" },
			away: undefined,
			logos: [],
			ads: [],
		},
		"drum",
	);
	const lower = () => boardPicture(j, "lower", "name", false, undefined).key;
	expect(boardPicture(j, "lower", "defense", true, undefined).key).toBe("garden-lower-name");
	expect(boardPicture(j, "mainLong", "defense", true, undefined).key).not.toBe("garden-lower-name");
	expect(lower()).toBe("garden-lower-name");
	j.teams.home = { ...home, region: "St. John’s", abbrev: "SJU", arena: "Madison Square Garden" };
	expect(lower()).toBe("garden-lower-name");
	j.teams.home = { abbrev: "NYK", arena: "Madison Square Garden" };
	expect(lower()).not.toBe("garden-lower-name");
	j.teams.home = { ...home, arena: "Other" };
	expect(lower()).not.toBe("garden-lower-name");
});

test("Garden board identity only applies to the real school at MSG", () => {
	const team = { ...home, region: "St. John’s", arena: "Madison Square Garden" };
	expect(gardenBoardFor("newyork", 2027, team)).toBe(true);
	expect(gardenBoardFor("newyork", 2026, team)).toBe(false);
	expect(gardenBoardFor("newyork", 2027, { ...team, region: "Queens" })).toBe(false);
	expect(gardenBoardFor("newyork", 2027, { ...team, arena: "Other" })).toBe(false);
	const uploaded = {} as HTMLCanvasElement;
	expect(gardenBoardCrest(uploaded)).toBe(uploaded);
});
