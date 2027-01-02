import type { BannerFace } from "./bannerStyle.ts";
import type { Bowl } from "./bowlData.ts";
import { houseSections } from "./seatMap.ts";
import { realRows } from "./seatRows.ts";
import { sectionPlaces } from "./seatSections.ts";

const masks = new WeakMap<Bowl, Uint8Array>();

// Approximate south bank. See panAm.md for the change since 2016.
export const panAmStudents = (bowl: Bowl) => {
	const cached = masks.get(bowl);
	if (cached) return cached;
	const mask = new Uint8Array(bowl.seats);
	for (const group of houseSections(bowl, sectionPlaces("college4"), realRows("college4"), "college4")) {
		if (!["114", "115", "116", "117", "118"].includes(group.name)) continue;
		for (const row of group.rows) {
			for (const seat of row.seats) mask[seat] = 1;
		}
		for (const seat of group.spare) mask[seat] = 1;
	}
	masks.set(bowl, mask);
	return mask;
};

// The ten visible tournament cloths in the sideline photograph, in pairs.
// These commemorate appearances, independent of the league's title history.
export const panAmBanners = (): BannerFace[] =>
	[1952, 1959, 1960, 1967, 1968, 1969, 1971, 1975, 1979, 1987].map((year, i) => {
		const red = "#76182b";
		const back = year === 1987 ? "#fff" : red;
		return {
			shape: "tall",
			scale: 1,
			back,
			mount: { x: 47 + (i - 4.5) * 13 + (i % 2 ? 2 : -2), y: -36, z: 53, yaw: 0 },
			paint(ctx, px) {
				ctx.scale(px, px);
				ctx.fillStyle = back;
				ctx.fillRect(0, 0, 100, 200);
				ctx.fillStyle = year === 1987 ? red : "#fff";
				ctx.textAlign = "center";
				ctx.textBaseline = "middle";
				const line = (word: string, y: number, size: number) => {
					ctx.font = "900 " + size + "px sans-serif";
					ctx.fillText(word, 50, y, 92);
				};
				line("NM STATE", 19, 19);
				line("MEN’S", 39, 11);
				line("BASKETBALL", 53, 12);
				line("NCAA", 92, 34);
				line("TOURNAMENT", 119, 14);
				line(String(year), 166, 34);
			},
		};
	});

// Player numbers from the first two Ring of Honor classes. Approximate
// reverse rail arrangement, independent of simulated league retirements.
export const panAmNumbers = (): BannerFace[] =>
	([
		["LACEY", "44"],
		["PRICE", "31"],
		["COLLINS", "22"],
		["WILLIAMSON", "24"],
	] as const).map(([name, number], i) => ({
		shape: "tall",
		scale: 1,
		back: "#fff",
		mount: {
			x: 47 + [51, 42, -42, -51][i]!,
			y: 86,
			z: 53,
			yaw: Math.PI,
		},
		paint(ctx, px) {
			ctx.scale(px, px);
			ctx.fillStyle = "#fff";
			ctx.fillRect(0, 0, 100, 200);
			ctx.fillStyle = "#76182b";
			ctx.textAlign = "center";
			ctx.textBaseline = "middle";
			ctx.font = "900 18px sans-serif";
			ctx.fillText("NM STATE", 50, 25, 92);
			ctx.font = "900 74px sans-serif";
			ctx.fillText(number, 50, 99, 90);
			ctx.font = "900 19px sans-serif";
			ctx.fillText(name, 50, 171, 92);
		},
	}));
