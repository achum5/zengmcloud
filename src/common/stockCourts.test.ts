import { assert, describe, test } from "vitest";
import { courtInk, courtInkOf } from "./courtInks.ts";
import { courtArtProblem } from "./courtArt.ts";
import { checkCourt } from "./courtFile.ts";
import teamInfos from "./teamInfos.ts";
import {
	apart,
	contrast,
	courtOf,
	STOCK_COURT_TEAMS,
	stockCourt,
	stockCourtKey,
} from "./stockCourts.ts";

// The floor as the court draws it, feet (see LiveCourt): 94 by 50, the rims
// 5.25 ft in, the three-point arc 23.75 ft round them; the center logo's box
// 30 ft square at center court, the secondary logo's 13 ft square at 27% and
// 73% of the way along (the one in the far half moved the other way), the
// second one turned round center court, not mirrored. And where a
// league's own pictures go when added (see EditTeamCourt's NEW_PICTURE): 11
// ft square, 38 ft from center court and 15 across, one each way round.
const W = 94;
const H = 50;
const RIM = 5.25;
const ARC = 23.75;
type Box = { x0: number; y0: number; x1: number; y1: number; what: string };
const square = (cx: number, cy: number, side: number, what: string): Box => ({
	x0: cx - side / 2,
	y0: cy - side / 2,
	x1: cx + side / 2,
	y1: cy + side / 2,
	what,
});
const overlap = (a: Box, b: Box) =>
	a.x0 < b.x1 && b.x0 < a.x1 && a.y0 < b.y1 && b.y0 < a.y1;
const LEAGUE = [
	square(W / 2 - 38, H / 2 + 15, 11, "league picture"),
	square(W / 2 + 38, H / 2 - 15, 11, "league picture"),
];

const team = (abbrev: string) => {
	const info = teamInfos[abbrev]!;
	return {
		region: info.region,
		name: info.name,
		colors: info.colors,
		imgURL: `/img/logos-primary/${abbrev}.svg`,
		imgURLSmall: `/img/logos-secondary/${abbrev}.svg`,
	};
};

describe("stock courts", () => {
	test("every team the game comes with has one", () => {
		for (const abbrev of Object.keys(teamInfos)) {
			assert.isDefined(stockCourt(team(abbrev)), abbrev);
		}
		assert.strictEqual(STOCK_COURT_TEAMS.length, Object.keys(teamInfos).length);
	});

	test("a team with a logo of its own has none, and a court of its own is its own", () => {
		assert.isUndefined(stockCourt({ imgURL: "https://example.com/logo.png" }));
		assert.isUndefined(stockCourt({ imgURL: "/img/logos-primary/XYZ.svg" }));
		assert.isUndefined(stockCourt({}));
		assert.strictEqual(stockCourtKey(team("ABQ")), "ABQ");
		const own = { floor: "#123456" };
		assert.strictEqual(courtOf({ ...team("ABQ"), court: own }), own);
		assert.deepStrictEqual(courtOf(team("ABQ")), stockCourt(team("ABQ")));
	});

	test("it follows the team: its colors, its name", () => {
		const t = team("ABQ");
		const recolored = stockCourt({
			...t,
			colors: ["#00ff00", "#0000ff", "#ff0000"],
			region: "Santa Fe",
		})!;
		assert.strictEqual(recolored.paint, "#0000ff");
		assert.strictEqual(recolored.sideText, "SANTA FE");
		assert.strictEqual(recolored.railText, "THUNDERBIRDS");
		// (No secondary logo, no wing logos.)
		const bare = stockCourt({ ...t, imgURLSmall: undefined })!;
		assert.isUndefined(bare.secondaryLogoURL);
		assert.isUndefined(bare.adjust?.secondary);
	});

	test("its lettering can be read, its lines seen, its paint told from the wood", () => {
		for (const abbrev of STOCK_COURT_TEAMS) {
			const c = stockCourt(team(abbrev))!;
			assert.isAtLeast(
				contrast(c.apronText!, c.apronFloor ?? c.apron!),
				3,
				`${abbrev} rail text`,
			);
			assert.isAtLeast(contrast(c.lines!, c.floor!), 1.5, `${abbrev} lines`);
			// (The marks on the lane, against its paint and its circle.)
			const key = courtInk(courtInkOf(c), "key")!;
			for (const under of [
				c.paint ?? c.insideFloor ?? c.floor!,
				c.paintCircle,
			]) {
				if (under) {
					assert.isAtLeast(contrast(key, under), 1.3, `${abbrev} key`);
				}
			}
			if (c.paint) {
				assert.isAtLeast(
					apart(c.paint, c.insideFloor ?? c.floor!),
					0.12,
					`${abbrev} paint`,
				);
			}
		}
	});

	test("each has art of its own, no two alike, in a file as good as any court", () => {
		const seen = new Map<string, string>();
		for (const abbrev of STOCK_COURT_TEAMS) {
			const c = stockCourt(team(abbrev))!;
			assert.isAtLeast(c.art!.length, 1, abbrev);
			assert.isUndefined(courtArtProblem(c.art), abbrev);
			assert.isObject(checkCourt(structuredClone(c)), abbrev);
			const looks = JSON.stringify([
				c.floor,
				c.floorPattern,
				c.lettering,
				c.art,
			]);
			assert.isUndefined(seen.get(looks), `${abbrev} is ${seen.get(looks)}`);
			seen.set(looks, abbrev);
		}
	});

	test("a team that moves has its new city's skyline", () => {
		const moved = stockCourt({ ...team("NYC"), region: "Chicago" })!;
		assert.strictEqual(
			moved.art!.find((a) => a.motif === "skyline")!.city,
			"Chicago",
		);
	});

	test("nothing on it overlaps anything else, the lines, or where a league's pictures go", () => {
		for (const abbrev of STOCK_COURT_TEAMS) {
			const c = stockCourt(team(abbrev))!;
			const boxes: Box[] = [
				square(W / 2, H / 2, 30 * (c.adjust?.logo?.scale ?? 1), "center logo"),
			];
			const wing = c.adjust?.secondary;
			if (c.secondaryLogoURL && wing) {
				const side = 13 * (wing.scale ?? 1);
				boxes.push(
					square(
						W * 0.27 + (wing.dx ?? 0),
						H / 2 + (wing.dy ?? 0),
						side,
						"wing",
					),
					square(
						W * 0.73 - (wing.dx ?? 0),
						H / 2 - (wing.dy ?? 0),
						side,
						"wing",
					),
				);
			}
			for (const [i, a] of boxes.entries()) {
				for (const b of [...boxes.slice(i + 1), ...LEAGUE]) {
					assert.isFalse(overlap(a, b), `${abbrev}: ${a.what} on ${b.what}`);
				}
			}
			for (const b of boxes.filter((b) => b.what === "wing")) {
				// Inside the three-point line, clear of it, the lane and the
				// marks along it.
				const rim = b.x0 < W / 2 ? RIM : W - RIM;
				for (const x of [b.x0, b.x1]) {
					for (const y of [b.y0, b.y1]) {
						assert.isBelow(
							Math.hypot(x - rim, y - H / 2),
							ARC,
							`${abbrev}: wing on the arc`,
						);
					}
				}
				assert.isAbove(b.y0 > H / 2 ? H - b.y1 : b.y0, 3, abbrev);
				assert.isAbove(
					Math.min(Math.abs(b.y0 - H / 2), Math.abs(b.y1 - H / 2)),
					8.6,
					`${abbrev}: wing on the lane`,
				);
			}
		}
	});
});
