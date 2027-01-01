import { nationalSitesFor } from "../../../../common/collegeSites.ts";
import { expect, test } from "vitest";
import { BUILT_IN_ABBREVS } from "../../../../common/collegeLogo.ts";
import { gameBowlKey, gameVenueName } from "./neutralSite.ts";
import { buildingBoard, homeBenchLeft, parseBowl } from "./bowlData.ts";
import { houseSections } from "./seatMap.ts";
import { sectionPlaces } from "./seatSections.ts";
import { realRows } from "./seatRows.ts";
import { seatStand } from "./cameraView.ts";
import { sitsUp } from "./sightLine.ts";

const sid = BUILT_IN_ABBREVS.indexOf("MLN");
const home = { sid, abbrev: "MLN", region: "Villanova" };
const downtown = { titles: [], retired: [], phillyHome: true };

test("only scheduled Philadelphia dates leave the campus bowl", () => {
	expect(sid).toBeGreaterThanOrEqual(0);
	expect(gameBowlKey(home, 2027, downtown)).toBe("philadelphia");
	expect(gameBowlKey({ ...home, region: "Main Line" }, 2027, downtown)).toBe("philadelphia");
	expect(gameVenueName(home, 2027, downtown)?.name).toBe("Xfinity Mobile Arena");
	expect(gameBowlKey(home, 2027, undefined)).not.toBe("philadelphia");
	expect(gameBowlKey({ ...home, sid: sid + 1 }, 2027, downtown)).not.toBe("philadelphia");
	expect(gameBowlKey(home, 2026, downtown)).not.toBe("philadelphia");
	expect(gameBowlKey(home, 2027, { ...downtown, own: { building: "knight" } })).toBe("knight");
	expect(homeBenchLeft("philadelphia")).toBe(true);
	expect(buildingBoard("philadelphia")).toBe("bow");
});

test("Philadelphia event board and lower and upper seat views", async () => {
	const fs = await import(/* @vite-ignore */ "node:fs" as string);
	const { parseBoard } = await import("./gpu/scoreboard.ts");
	const read = (name: string) =>
		Uint8Array.from(fs.readFileSync("public/img/arena/" + name)).buffer;
	const bowl = parseBowl(read("bowl-philadelphia.bin"));
	expect(parseBoard(read("board-bow.bin")).points).toBeGreaterThan(0);
	const groups = houseSections(bowl, sectionPlaces("philadelphia"), realRows("philadelphia"));
	for (const name of ["101", "107", "201"]) {
		const rows = groups.find((b) => b.name === name)!.rows;
		const row = rows[Math.floor(rows.length / 2)]!;
		const i = row.seats[Math.floor(row.seats.length / 2)]!;
		expect(
			sitsUp(bowl, (h) => seatStand(bowl, i, 1, h).seat!.seat.eye),
		).toBeDefined();
	}
});

test("Philadelphia preserves provided scoreboard art", async () => {
	const { phillyCrest } = await import("./phillyMark.ts");
	const uploaded = {} as HTMLCanvasElement;
	expect(phillyCrest(uploaded)).toBe(uploaded);
});

test("Philadelphia house honors fit separate Blender runs", async () => {
	const { phillyBanners } = await import("./phillyBanners.ts");
	const { hangBanners, parseBanners } = await import("./bannerData.ts");
	const fs = await import(/* @vite-ignore */ "node:fs" as string);
	const read = (name: string) =>
		Uint8Array.from(fs.readFileSync("public/img/arena/" + name)).buffer;
	const a = parseBowl(read("bowl-philadelphia.bin")).anchors;
	const rect = parseBanners(read("banners.bin")).shapes.find(s => s.shape === "rect")!;
	const faces = phillyBanners();
	expect(faces.filter(f => f.number)).toHaveLength(10);
	expect(faces.filter(f => !f.number)).toHaveLength(8);
	const row = { y: 25, z: a.bannersEndZ, dx: 0, dy: -1, yaw: -Math.PI / 2, length: a.bannersLong };
	const hung = hangBanners(faces.map(f => ({
		number: !!f.number, w: rect.w * f.scale, variants: rect.variants,
	})), [
		{ ...row, x: a.bannersEnd, titles: true },
		{ ...row, x: a.bannersNext },
	]);
	expect(new Set(hung.map(h => [h.x, h.y].join(","))).size).toBe(18);
	for (const [i, h] of hung.entries()) {
		expect(h.x).toBe(faces[i]!.number ? -14 : -75);
		expect(h.z).toBe(103.5);
		expect(Math.abs(h.y - 25) + rect.w * h.scale / 2).toBeLessThanOrEqual(54.001);
	}
});

test("the 2026 Philadelphia tournament uses the house bowl on a neutral floor", () => {
	const sites = nationalSitesFor(2026, undefined);
	const site = sites.first.find(s => s.city === "Philadelphia")!;
	expect(site.building).toBe("philadelphia");
	expect(gameBowlKey(home, 2026, { ...downtown, site })).toBe("philadelphia");
	expect(gameVenueName(home, 2026, { ...downtown, site })).toBeUndefined();
	expect(sites.first.filter(s => s.building === "philadelphia")).toHaveLength(1);
	const custom = { ...site, building: "newyork" };
	expect(gameBowlKey(home, 2026, { ...downtown, site: custom })).toBe("newyork");
});
