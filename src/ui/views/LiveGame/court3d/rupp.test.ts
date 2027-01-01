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

test("Rupp honors fit the far batten without repeating simulated title years", async () => {
	const { ruppBanners } = await import("./ruppBanners.ts");
	const { parseBanners, hangBanners } = await import("./bannerData.ts");
	const fs = await import(/* @vite-ignore */ "node:fs" as string);
	const read = (name: string) =>
		Uint8Array.from(fs.readFileSync("public/img/arena/" + name)).buffer;
	const a = parseBowl(read("bowl-college1.bin")).anchors;
	const rect = parseBanners(read("banners.bin")).shapes.find(
		(s) => s.shape === "rect",
	)!;
	const faces = ruppBanners([]);
	expect(faces).toHaveLength(17);
	expect(ruppBanners([1948, 2012, 2026])).toHaveLength(15);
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
	expect(hung).toHaveLength(17);
	for (const [i, h] of hung.entries()) {
		expect(h.y).toBeCloseTo(run.y);
		expect(Math.abs(h.x - run.x) + rect.w / 2).toBeLessThan(run.length / 2);
		if (i) expect(h.x - hung[i - 1]!.x).toBeGreaterThan(rect.w);
	}
});

test("Rupp hardwood uses the published playing rectangle and opposite lane marks", async () => {
	const { createElement } = await import("react");
	const { renderToStaticMarkup } = await import("react-dom/server");
	const { RuppFloor } = await import("./RuppFloor.tsx");
	const svg = renderToStaticMarkup(createElement(RuppFloor));
	expect(svg).toContain('width="94" height="50" viewBox="164 109 1200 640"');
	expect(svg.match(/<circle /g)).toHaveLength(2);
	expect(svg).toContain("rotate(180 765 432)");
	expect(svg.match(/Central Bank Center/g)).toHaveLength(2);
	expect(svg).toContain("translate(866 167)");
	expect(svg).toContain("translate(539 634)");
});
