import { assert, describe, test } from "vitest";
import { stanchionClockPicture } from "../arena.ts";
import { arenaSpecFor } from "../arenaSpec.ts";
import {
	atlasBox,
	atlasFine,
	BOARD_MATERIALS,
	BOARD_STYLES,
	BUILDING_BOARDS,
	type BoardData,
	type BoardFile,
	boardInTheWay,
	parseBoard,
} from "./scoreboard.ts";

// A board as scoreboard.py exports it.
const load = async (style: BoardFile): Promise<BoardData> => {
	const fs = await import(/* @vite-ignore */ "node:fs" as string);
	const buf: Uint8Array = fs.readFileSync(
		`public/img/arena/board-${style}.bin`,
	);
	return parseBoard(
		buf.buffer.slice(
			buf.byteOffset,
			buf.byteOffset + buf.byteLength,
		) as ArrayBuffer,
	);
};

// The pictures jumbotron.ts's boardPicture paints, by the region's name.
const NAMES = new Set([
	"mainLong",
	"mainEnd",
	"wrap",
	"barLong",
	"barEnd",
	"barRound",
	"cornerBar",
	"cornerMain",
	"topSide",
	"lower",
	"name",
	"mackeyName",
	"mackeyVideo",
	"mackeyRibbon",
	"nameEnd",
	"belly",
	// (The logo too, beside a screen: Denver's corner boards.)
	"sideWrap",
	"ball",
	"plate",
	"under",
	"tarp",
	"lamp",
	// (Atlanta's: round the inside of its screen, the team's crest, over the
	// ways in.)
	"inner",
	"innerEnd",
	"crest",
	"crestWide",
	"crestTall",
	// (United Supermarkets Arena's: what its ring lets down.)
	"drop",
	"door",
	"doorWide",
	// (Foster Pavilion's: the teams' panels beside its picture, its ground.)
	"teamHome",
	"teamAway",
	"field",
	// (The Robins Center's: the sheet under its drum, the letters on its walls.)
	"sheet",
	"band",
	// (Carver-Hawkeye Arena's: the painted badges between its screens, the round one
	// under them, the ring it is in.)
	"badge",
	"badgeRound",
	"sheen",
	"glow",
	"neon",
	"rim",
	// (Levien Gymnasium's: the old scoreboard on its wall.)
	"digits",
	// (Hammel Court's two.)
	"digitsLong",
	"digitsShort",
	// (Allen Fieldhouse's: the painted case under its screens, the letters on top.)
	"scoreCase",
	"scoreCorner",
	"title",
	"wayScreen",
	// (Pauley Pavilion's: the strips up its screens' sides, the panels between
	// them, the name round the drum under it and the sheet under that.)
	"edge",
	"wing",
	"drum",
	"wheel",
	// (Gampel Pavilion's walls of screen, the letters over them.)
	"wallHome",
	"wallAway",
	"scoreTower",
	"scorePanel",
	"teamSign",
	// (Bud Walton Arena's: the team's name over its short sides, the corners.)
	"nick",
	"prow",
	// (The Crisler Center's: the painted posts between its screens.)
	"post",
	// (The Boston Garden's old two: digits between two signs; dials, the time
	// of day over them.)
	"lampFace",
	"signOver",
	"signUnder",
	"dialFace",
	"dialWatch",
	// (Chicago Stadium's: its own dials; its red face of bulbs, the panels over it
	// and the clock under it; its colored lamps between two pairs of signs.)
	"timerFace",
	"timerWatch",
	"keyFace",
	"keyClock",
	"keyOver",
	"matrixFace",
	"matrixOverA",
	"matrixOverB",
	"matrixUnderA",
	"matrixUnderB",
	"matrixPane",
	"matrixScore",
	"matrixTime",
	"matrixGate",
	// (The Forum's: its bowed face of bulbs, the signs round it, the long boards
	// at the ends; its last one's eight sides.)
	"archFace",
	"archOverA",
	"archOverB",
	"archUnderA",
	"archUnderB",
	"archScore",
	"archPane",
	"archAmber",
	"archSign",
	"octFace",
	"octOver",
	"octUnder",
	"octSays",
	"octCorner",
	"octWedge",
	"gateRed",
	"gateWhite",
	"gatePeak",
	"gateFlat",
	"octShaft",
	// (The Spectrum's: its faces of bulbs in a cream rim, ArenaVision's six
	// screens over a box with the score.)
	"rimFace",
	"rimSignA",
	"rimSignB",
	"rimLamp",
	"visionScreen",
	"visionOverA",
	"visionOverB",
	"visionOverC",
	"visionScore",
	"visionUnderA",
	"visionUnderB",
	// (The Oakland Coliseum Arena's: the drum's faces, the round signs between
	// them; the ring over the one after it.)
	"saucerFace",
	"saucerDisc",
	"top",
	"frontSigns",
	// (The Palace of Auburn Hills's: the first one's faces, the signs over and
	// under them, its posts; the second's corners, its box of scores; the third's
	// ends, the engine between its screens.)
	"mastFace",
	"mastOver",
	"mastUnder",
	"mastPost",
	"collarCorner",
	"collarScore",
	"mainEnd",
	"barEnd",
	"pistonName",
	"pistonGlow",
	"pistonLamp",
	"pistonGate",
	// (Arco Arena's: its digits, the signs under them and round its screens; the
	// sums at the hall's corners; the lit signs along its upper level.)
	"arcoTwoFace",
	"arcoFace",
	"arcoLedFace",
	"arcoFootA",
	"arcoFootB",
	"arcoName",
	"arcoLcd",
	"arcoCase",
	"arcoPanel",
	"arcoPost",
	"arcoCorner",
	"arcoCrest",
	"arcoLamp",
	"arcoSumsA",
	"arcoSumsB",
	"arcoSignA",
	"arcoSignB",
	"arcoLcdSumsA",
	"arcoLcdSumsB",
	"arcoLcdSignA",
	"arcoLcdSignB",
	"arcoSigns",
	"arcoCheer",
	"arcoTicker",
	"arcoTally",
	// (KeyArena's: its digits, the band over them, the lit signs over that and at
	// its foot; the Seattle Center Coliseum's two.)
	"keyDigits",
	"keyBand",
	"keyBandSlim",
	"keyTopA",
	"keyTopB",
	"keyTopSlim",
	"keyFootA",
	"keyFootB",
	"keyFootSlim",
	"coliseumFace",
	"coliseumFaceLong",
	"coliseumLamps",
	"coliseumOver",
	"coliseumUnder",
	// (Memorial Coliseum's two.)
	"memorialFace",
	"memorialStrip",
	"memorialLamp",
	"memorialVideo",
	"memorialWords",
	"memorialSign",
	"memorialMen",
	"memorialSquareA",
	"memorialSquareB",
	"memorialUnder",
	// (Reunion Arena's two.)
	"reunionFace",
	"reunionScreen",
	"reunionLamps",
	"reunionOver",
	"reunionUnderA",
	"reunionUnderB",
	"reunionPostA",
	"reunionPostB",
	"reunionLamp",
	"reunionSignA",
	"reunionSignB",
	"reunionSignC",
	"reunionSignD",
	"reunionTime",
	"reunionDark",
	// (Market Square Arena's two.)
	"marketFace",
	"marketOverA",
	"marketOverB",
	"marketUnderA",
	"marketUnderB",
	"marketLamps",
	"marketTop",
	"marketFootA",
	"marketFootB",
	"marketPink",
	"marketMint",
	"marketEndA",
	"marketEndB",
	"marketEndC",
	"marketEndD",
	"marketEndE",
	"marketEndBlank",
	"marketClock",
	"marketScore",
	"marketMen",
	"marketMenOver",
	"marketMenA",
	"marketMenB",
	"marketScreen",
	"marketScreenOverA",
	"marketScreenOverB",
	"marketScreenOverC",
	"marketScreenOverD",
	"marketScreenUnderA",
	"marketScreenUnderB",
	"marketGate",
	"marketWay",
	// (The Summit's.)
	"summitEnd",
	"summitScreen",
	"summitSlideA",
	"summitSlideB",
	"summitStripA",
	"summitStripB",
	"summitGate",
	"summitTeam",
	"summitBlock",
	"summitZone",
	"summitRed",
	"summitBlue",
	"summitDim",
	// (The Miami Arena's.)
	"miaHeadA",
	"miaHeadB",
	"miaStripA",
	"miaStripB",
	"miaFootA",
	"miaFootB",
	"miaScreen",
	"miaLamps",
	"miaSideA",
	"miaSideB",
	"miaSideC",
	"miaLine",
	"miaEnd",
	// (The Charlotte Coliseum's.)
	"cloFootA",
	"cloFootB",
	"cloFootC",
	"cloHeadA",
	"cloHeadB",
	"cloHeadC",
	"cloScreen",
	"cloLamps",
	"cloScore",
	"cloLine",
	"cloSignA",
	"cloSignB",
	"cloSignC",
	// (The Salt Palace's.)
	"saltLamps",
	"saltScore",
	"saltStrip",
	"saltSignA",
	"saltSignB",
	// (McNichols Arena's.)
	"mcnLamps",
	"mcnVideo",
	"mcnPost",
	"mcnFoot",
	"mcnPeriod",
	"mcnEndA",
	"mcnCountA",
	"mcnCountB",
	"mcnEndB",
	"mcnClock",
	"mcnSideA",
	"mcnSideB",
	"mcnDots",
	"mcnSideC",
	"mcnScore",
	"mcnSideD",
	"mcnSideE",
	// (HemisFair Arena's.)
	"hemMain",
	"hemTop",
	"hemFootA",
	"hemFootB",
	"hemCorner",
	"hemDots",
	"hemScore",
	"hemSignA",
	"hemSignB",
	"hemSignC",
	"hemSignD",
	"hemSignE",
	"hemSignF",
	"hemLamps",
	"hemLampsTop",
	"hemLampsFoot",
	"hemHome",
	"hemAway",
	"hemEndA",
	"hemEndScore",
	"hemEndB",
	"meccaFace",
	"meccaOver",
	"meccaUnder",
	"meccaEnd",
	"meccaDark",
	"richfieldLamps",
	"richfieldSignA",
	"richfieldSignB",
	"richfieldFace",
	"richfieldFoot",
	"sunsPlain",
	"sunsStrip",
	"sunsFace",
	"sunsHead",
	"sunsFoot",
	"sunsMural",
	"sunsSignA",
	"sunsSignB",
	"sunsScore",
	"sunsVideo",
	"sunsSide",
	"sunsCorner",
	"sunsClock",
	"sunsLight",
	"sunsSpeaker",
	"sunsGate",
	"omniFace",
	"omniHead",
	"omniFoot",
	"omniLamp",
	"omniScore",
	"omniMark",
	"omniLong0",
	"omniLong1",
	"omniLong2",
	"omniLong3",
	"omniShort",
	"omniFootA",
	"omniFootB",
	"omniSigns",
	"omniLampsA",
	"omniLampsB",
	"omniSmall",
	"omniFront",
	"omniCloth",
	"omniPennant",
	"omniMural",
	"omniStripA",
	"omniStripB",
	"telFace",
	"telScore",
	"telRow",
]);

// How much of each region's screens (sq ft) reads right, and backwards: how
// its picture goes round against the way its face is turned.
const readings = (b: BoardData) => {
	const out = new Map<string, { right: number; backwards: number }>();
	const [aw, ah] = b.atlas;
	for (let i = 0; i < b.index.length; i += 3) {
		const [p, q, r] = [0, 1, 2].map((k) => {
			const v = b.index[i + k]!;
			return {
				x: [0, 1, 2].map((n) => b.pos[v * 4 + n]! * b.unit),
				u: (b.uv[v * 2]! / 65535) * aw,
				v: (b.uv[v * 2 + 1]! / 65535) * ah,
			};
		}) as [
			{ x: number[]; u: number; v: number },
			{ x: number[]; u: number; v: number },
			{ x: number[]; u: number; v: number },
		];
		const turn = (q.u - p.u) * (r.v - p.v) - (q.v - p.v) * (r.u - p.u);
		const u = (p.u + q.u + r.u) / 3;
		const v = (p.v + q.v + r.v) / 3;
		const on = Object.entries(b.regions).find(
			([, g]) => u > g.x && u < g.x + g.w && v > g.y && v < g.y + g.h,
		);
		if (!on || Math.abs(turn) < 16) {
			continue;
		}
		const [d, e] = [q, r].map((o) => o.x.map((n, k) => n - p.x[k]!)) as [
			number[],
			number[],
		];
		const area =
			Math.hypot(
				d[1]! * e[2]! - d[2]! * e[1]!,
				d[2]! * e[0]! - d[0]! * e[2]!,
				d[0]! * e[1]! - d[1]! * e[0]!,
			) / 2;
		const sum = out.get(on[0]) ?? { right: 0, backwards: 0 };
		sum[turn > 0 ? "right" : "backwards"] += area;
		out.set(on[0], sum);
	}
	return out;
};

describe("what the boards show", () => {
	for (const style of [...BOARD_STYLES, ...BUILDING_BOARDS]) {
		test(`${style}: none of it backwards, from below neither`, async () => {
			for (const [name, sum] of readings(await load(style))) {
				// (A ball's leather has nothing to read; a sliver of Miami's ring
				// is folded under.)
				if (name !== "ball") {
					assert.isBelow(sum.backwards, 0.05 * sum.right, name);
				}
			}
		});
	}
});

describe("the boards over center court built in Blender", () => {
	// (Cleveland's, Charlotte's, New York's, Los Angeles's, San Francisco's,
	// Miami's, Philadelphia's, Chicago's, Dallas's, Denver's, Phoenix's and
	// Milwaukee's own -
	// see bowlData.ts buildingBoard - with them.)
	for (const style of [
		...BOARD_STYLES,
		"billboard",
		"letterbox",
		"lean",
		"comb",
		"drum",
		"round",
		"bay",
		"rings",
		"bow",
		"loop",
		"skirt",
		"wedge",
		"belt",
		"quad",
		"tilt",
		"flare",
		"wrap",
		"sweep",
		"hoop",
		"block",
		"vault",
		"barrel",
		"oval",
		"tiers",
		"crown",
		"cushion",
		"brow",
		"lantern",
		"egg",
		"bulge",
		"waist",
		"gable",
		"quarters",
		"lodge",
		"disc",
		"fold",
		"wall",
		"hood",
		"slab",
		"gym",
		"bulbs",
		"cant",
		"marquee",
		"mackey",
		"campus",
		"campusLarge",
		"campusMid",
		"campusSmall",
		"swell",
		"stadium",
		"hoopla",
		"visor",
		"prow",
		"turret",
		"keg",
		"sleeve",
		"cowl",
		"pendant",
		"ribs",
		"brim",
		"pillow",
		"hopper",
		"bolster",
		"convex",
		"facet",
		"hollow",
		"cameo",
		"barn",
		"sails",
		"taper",
		"billow",
		"frame",
		"trunk",
	] as const) {
		test(`${style}: read as the card draws it`, async () => {
			const b = await load(style);
			assert.strictEqual(b.style, style);
			assert.isAbove(b.points, 0);
			assert.isAbove(b.count, 0);
			assert.strictEqual(b.count % 3, 0);
			assert.isAbove(b.brightest, 0);
			for (const i of b.index) {
				assert.isBelow(i, b.points);
			}
			for (let k = 0; k < b.points; k++) {
				assert.isBelow(b.mat[k * 4]!, BOARD_MATERIALS.length);
			}
		});

		test(`${style}: hung over center court, above the baskets`, async () => {
			const b = await load(style);
			const [x0, y0, z0, x1, y1, z1] = b.box;
			assert.isBelow(x0, 47);
			assert.isAbove(x1, 47);
			assert.isBelow(y0, 25);
			assert.isAbove(y1, 25);
			// (Its bottom well over the rims, wherever the men run; what stands in
			// the stands with it - Atlanta's boards over its ways in - lower. The
			// cables up to the roof.)
			let low = Infinity;
			for (let k = 0; k < b.points; k++) {
				const [x, y, z] = [0, 1, 2].map((i) => b.pos[k * 4 + i]! * b.unit);
				if (x! > -15 && x! < 109 && y! > -10 && y! < 60) {
					low = Math.min(low, z!);
				}
			}
			// (None of it over them: a ring round all of the floor.)
			if (low === Infinity) {
				low = z0;
			}
			// (Levien Gymnasium's and Hammel Court's are on their two end walls,
			// over the doors.)
			// (The Wireless Dome's lowest stands on the back of a stand.)
			assert.isAbove(
				low,
				["gym", "bulbs"].includes(style) ? 9 : style === "stadium" ? 15 : 20,
			);
			// (A small building's, nothing but screens on its walls: not as tall.)
			assert.isAbove(
				z1,
				low +
					(style === "bulbs"
						? 8
						: ["lodge", "wall", "gym"].includes(style)
							? 10
							: style === "letterbox"
								? 13
								: 15),
			);
		});

		test(`${style}: a phone's screens coarser only where finer than it shows, none on another's`, async () => {
			const data = await load(style);
			assert.strictEqual(atlasFine(data, false), 1);
			const fine = atlasFine(data, true);
			const [aw, ah] = data.atlas.map((n) => n * fine);
			assert.isTrue(Number.isInteger(aw) && Number.isInteger(ah));
			const main =
				data.regions.mainLong ?? data.regions.wrap ?? data.regions.digitsLong!;
			assert.isTrue(fine === 1 || (main.w / main.ft[0]) * fine >= 15);
			const boxes = Object.values(data.regions).map((r) =>
				atlasBox(fine, r.x, r.y, r.w, r.h),
			);
			for (const [i, b] of boxes.entries()) {
				assert.isTrue(b.x >= 0 && b.y >= 0);
				assert.isTrue(b.x + b.w <= aw! && b.y + b.h <= ah!);
				for (const c of boxes.slice(i + 1)) {
					assert.isTrue(
						b.x + b.w <= c.x ||
							c.x + c.w <= b.x ||
							b.y + b.h <= c.y ||
							c.y + c.h <= b.y,
					);
				}
			}
		});
		test(`${style}: each screen inside its own picture`, async () => {
			const b = await load(style);
			const [w, h] = b.atlas;
			assert.isAtMost(w, 2048);
			assert.isAtMost(h, 2048);
			const regions = Object.values(b.regions);
			assert.isAbove(regions.length, 0);
			for (const name of Object.keys(b.regions)) {
				assert.isTrue(NAMES.has(name), name);
			}
			for (const r of regions) {
				assert.isAtLeast(r.x, 0);
				assert.isAtLeast(r.y, 0);
				assert.isAtMost(r.x + r.w, w);
				assert.isAtMost(r.y + r.h, h);
				for (const q of regions) {
					if (q !== r) {
						assert.isFalse(
							r.x < q.x + q.w &&
								q.x < r.x + r.w &&
								r.y < q.y + q.h &&
								q.y < r.y + r.h,
							"regions overlap",
						);
					}
				}
			}
			// (A screen's corners each within one region, as painted.)
			const screen = BOARD_MATERIALS.indexOf("screen");
			let screens = 0;
			for (let k = 0; k < b.points; k++) {
				if (b.mat[k * 4] !== screen) {
					continue;
				}
				screens += 1;
				const x = (b.uv[k * 2]! / 65535) * w;
				const y = (b.uv[k * 2 + 1]! / 65535) * h;
				assert.isTrue(
					regions.some(
						(r) =>
							x >= r.x - 0.01 &&
							x <= r.x + r.w + 0.01 &&
							y >= r.y - 0.01 &&
							y <= r.y + r.h + 0.01,
					),
					`screen point ${k} at ${x}, ${y}`,
				);
			}
			assert.isAbove(screens, 0);
		});
	}

	test("each arena's board is one of its kind of board", () => {
		const seen = new Set<BoardFile>();
		for (let tid = 0; tid < 60; tid++) {
			const spec = arenaSpecFor({
				abbrev: `T${tid}`,
				region: `Region ${tid}`,
				name: `Name ${tid}`,
				colors: ["#123456", "#abcdef", "#ffffff"],
			});
			const { style, board } = spec.jumbotron;
			seen.add(board);
			assert.include(
				style === "cube"
					? ["cube", "tower"]
					: style === "halo"
						? ["halo", "ring"]
						: ["wide"],
				board,
			);
		}
		assert.strictEqual(seen.size, BOARD_STYLES.length);
	});
});

describe("a building's own boards", () => {
	test("Chaifetz's: four boards, one out over each corner of the bowl, their screens facing center court", async () => {
		const b = await load("corners");
		assert.strictEqual(b.style, "corners");
		assert.strictEqual(b.count % 3, 0);
		for (const i of b.index) {
			assert.isBelow(i, b.points);
		}
		assert.sameMembers(Object.keys(b.regions), ["mainLong", "barLong"]);
		const screen = BOARD_MATERIALS.indexOf("screen");
		const corners = new Set<string>();
		for (let k = 0; k < b.points; k++) {
			assert.isBelow(b.mat[k * 4]!, BOARD_MATERIALS.length);
			if (b.mat[k * 4] !== screen) {
				continue;
			}
			const x = b.pos[k * 4]! * b.unit;
			const y = b.pos[k * 4 + 1]! * b.unit;
			const z = b.pos[k * 4 + 2]! * b.unit;
			// (Out past the court's corner, up over the stands.)
			assert.isTrue(x < -20 || x > 114, `x ${x}`);
			assert.isTrue(y < -20 || y > 70, `y ${y}`);
			assert.isAbove(z, 30);
			corners.add(`${x < 47}|${y < 25}`);
			// Facing in toward center court.
			const nx = b.mat[k * 4 + 1]! / 127.5 - 1;
			const ny = b.mat[k * 4 + 2]! / 127.5 - 1;
			assert.isAbove(nx * (47 - x) + ny * (25 - y), 0);
		}
		assert.strictEqual(corners.size, 4);
	});

	test("Foster Pavilion's: one before each end wall, facing the floor, none over it, each team's own panel on it", async () => {
		const b = await load("gable");
		assert.sameMembers(Object.keys(b.regions), [
			"mainLong",
			"teamHome",
			"teamAway",
			"field",
		]);
		const screen = BOARD_MATERIALS.indexOf("screen");
		const ends = new Set<boolean>();
		for (let k = 0; k < b.points; k++) {
			if (b.mat[k * 4] !== screen) {
				continue;
			}
			const x = b.pos[k * 4]! * b.unit;
			assert.isTrue(x < -60 || x > 154, `x ${x}`);
			assert.isAbove(b.pos[k * 4 + 2]! * b.unit, 40);
			const nx = b.mat[k * 4 + 1]! / 127.5 - 1;
			assert.isAbove(nx * (47 - x), 0);
			ends.add(x < 47);
		}
		assert.strictEqual(ends.size, 2);
	});

	test("the Dean Dome's: a hundred feet wide over each corner, facing the floor, none over it, each team's own panel on it", async () => {
		const b = await load("quarters");
		assert.sameMembers(Object.keys(b.regions), [
			"mainLong",
			"teamHome",
			"teamAway",
			"field",
		]);
		const screen = BOARD_MATERIALS.indexOf("screen");
		const corners = new Map<string, [number, number][]>();
		for (let k = 0; k < b.points; k++) {
			if (b.mat[k * 4] !== screen) {
				continue;
			}
			const [x, y, z] = [0, 1, 2].map((i) => b.pos[k * 4 + i]! * b.unit);
			assert.isTrue(Math.abs(x! - 47) > 60 && Math.abs(y! - 25) > 50);
			assert.isAbove(z!, 65);
			assert.isBelow(z!, 95);
			const nx = b.mat[k * 4 + 1]! / 127.5 - 1;
			const ny = b.mat[k * 4 + 2]! / 127.5 - 1;
			assert.isAbove(nx * (47 - x!) + ny * (25 - y!), 0);
			const key = `${x! > 47} ${y! > 25}`;
			corners.set(key, [...(corners.get(key) ?? []), [x!, y!]]);
		}
		assert.strictEqual(corners.size, 4);
		for (const at of corners.values()) {
			// (From one end to the other.)
			const wide = Math.max(
				...at.flatMap(([x, y]) => at.map(([u, v]) => Math.hypot(x - u, y - v))),
			);
			assert.isAbove(wide, 95);
			assert.isBelow(wide, 102);
		}
	});

	test("Mackey basketball sits inside the lower rim", async () => {
		const b = await load("mackey");
		const r = b.regions.belly!;
		for (const side of r.ft) assert.closeTo(side, 21.9, 0.05);
		const screen = BOARD_MATERIALS.indexOf("screen");
		let points = 0;
		for (let k = 0; k < b.points; k++) {
			if (b.mat[k * 4] !== screen) continue;
			const u = (b.uv[k * 2]! / 65535) * b.atlas[0];
			const v = (b.uv[k * 2 + 1]! / 65535) * b.atlas[1];
			if (u < r.x || u > r.x + r.w || v < r.y || v > r.y + r.h) continue;
			assert.closeTo(b.pos[k * 4 + 2]! * b.unit, 40.2, b.unit);
			points++;
		}
		assert.isAtLeast(points, 4);
	});

	test("Mackey crown lettering clears the score ring on all four sides", async () => {
		const b = await load("mackey");
		const screen = BOARD_MATERIALS.indexOf("screen");
		const support = (name: string, dx: number, dy: number) => {
			const r = b.regions[name]!;
			let far = -Infinity;
			for (let k = 0; k < b.points; k++) {
				if (b.mat[k * 4] !== screen) continue;
				const u = (b.uv[k * 2]! / 65535) * b.atlas[0];
				const v = (b.uv[k * 2 + 1]! / 65535) * b.atlas[1];
				if (u < r.x || u > r.x + r.w || v < r.y || v > r.y + r.h) continue;
				const x = b.pos[k * 4]! * b.unit - 47;
				const y = b.pos[k * 4 + 1]! * b.unit - 25;
				far = Math.max(far, x * dx + y * dy);
			}
			assert.isTrue(Number.isFinite(far));
			return far;
		};
		for (const side of [-1, 1]) {
			for (const [x, y] of [[side, 0], [0, side]] as const) {
				assert.closeTo(support("mackeyName", x, y), support("barLong", x, y), b.unit);
			}
		}
	});

	test("Mackey has four readable corner screens and four full-length ribbons", async () => {
		const areas = readings(await load("mackey"));
		for (const [name, area] of [
			["mackeyVideo", 20 * 11],
			["mackeyRibbon", 47 * 3],
		] as const) {
			const face = areas.get(name)!;
			assert.strictEqual(face.backwards, 0);
			// Allow for the mesh's position quantization and chord lengths.
			assert.closeTo(face.right, 4 * area, 1);
		}
	});

	test("the Fertitta Center's: a long screen over each end, the one end's the other's turned round, the score at its left from in front", async () => {
		const b = await load("letterbox");
		const screen = BOARD_MATERIALS.indexOf("screen");
		const at: Record<string, number[]> = {};
		for (let k = 0; k < b.points; k++) {
			if (b.mat[k * 4] !== screen) {
				continue;
			}
			const [x, y, z] = [0, 1, 2].map((i) => b.pos[k * 4 + i]! * b.unit);
			assert.closeTo(Math.abs(x! - 47), 135.3, 0.1);
			assert.isTrue(z! >= 24 && z! <= 37.5, `z ${z}`);
			const u = (b.uv[k * 2]! / 65535) * b.atlas[0];
			const v = (b.uv[k * 2 + 1]! / 65535) * b.atlas[1];
			for (const [name, r] of Object.entries(b.regions)) {
				if (u >= r.x && u <= r.x + r.w && v >= r.y && v <= r.y + r.h) {
					(at[`${name}|${x! < 47}`] ??= []).push(y!);
				}
			}
		}
		const mid = (key: string) =>
			at[key]!.reduce((sum, y) => sum + y, 0) / at[key]!.length;
		for (const left of [true, false]) {
			// (Facing it, the near side is on the left at the left end.)
			const way = left ? 1 : -1;
			assert.closeTo(way * (mid(`scorePanel|${left}`) - 25), 33.7, 0.2);
			assert.closeTo(way * (mid(`mainLong|${left}`) - 25), 12.3, 0.2);
			assert.closeTo(way * (mid(`wallHome|${left}`) - 25), -8.15, 0.2);
		}
	});

	test("Gampel Pavilion's: a wall of screen over each end's top row, the score at its near end, the road team's panel to the home one's right", async () => {
		const b = await load("billboard");
		const screen = BOARD_MATERIALS.indexOf("screen");
		const at: Record<string, number[]> = {};
		for (let k = 0; k < b.points; k++) {
			if (b.mat[k * 4] !== screen) {
				continue;
			}
			const [x, y, z] = [0, 1, 2].map((i) => b.pos[k * 4 + i]! * b.unit);
			assert.closeTo(Math.abs(x! - 47), 140, 0.1);
			assert.isTrue(z! >= 43 && z! <= 63, `z ${z}`);
			const u = (b.uv[k * 2]! / 65535) * b.atlas[0];
			const v = (b.uv[k * 2 + 1]! / 65535) * b.atlas[1];
			for (const [name, r] of Object.entries(b.regions)) {
				if (u >= r.x && u <= r.x + r.w && v >= r.y && v <= r.y + r.h) {
					(at[`${name}|${x! < 47}`] ??= []).push(y!);
				}
			}
		}
		const mid = (key: string) =>
			at[key]!.reduce((sum, y) => sum + y, 0) / at[key]!.length;
		for (const left of [true, false]) {
			assert.closeTo(mid(`scoreTower|${left}`), 79, 0.2);
			assert.closeTo(mid(`mainLong|${left}`), 25, 0.2);
			// (Facing it, the far side is on the right at the left end.)
			const way = left ? 1 : -1;
			assert.isAbove(
				way * (mid(`wallHome|${left}`) - mid(`wallAway|${left}`)),
				60,
			);
		}
	});
});

describe("the clocks on the backs of the stanchions", () => {
	test("read as the card draws them, their faces in their pictures", async () => {
		const b = await load("clocks");
		assert.strictEqual(b.style, "clocks");
		assert.strictEqual(b.count % 3, 0);
		for (const i of b.index) {
			assert.isBelow(i, b.points);
		}
		assert.sameMembers(Object.keys(b.regions), ["clockFace", "clockPanel"]);
		const [w, h] = b.atlas;
		const screen = BOARD_MATERIALS.indexOf("screen");
		let screens = 0;
		for (let k = 0; k < b.points; k++) {
			assert.isBelow(b.mat[k * 4]!, BOARD_MATERIALS.length);
			if (b.mat[k * 4] !== screen) {
				continue;
			}
			screens += 1;
			const x = (b.uv[k * 2]! / 65535) * w;
			const y = (b.uv[k * 2 + 1]! / 65535) * h;
			assert.isTrue(
				Object.values(b.regions).some(
					(r) =>
						x >= r.x - 0.01 &&
						x <= r.x + r.w + 0.01 &&
						y >= r.y - 0.01 &&
						y <= r.y + r.h + 0.01,
				),
			);
		}
		assert.isAbove(screens, 0);
	});

	test("their faces painted again only when the clocks change", () => {
		const face = (game: string, shot: string) =>
			stanchionClockPicture("clockFace", game, shot).key;
		assert.strictEqual(face("11:50", "15"), face("11:50", "15"));
		assert.notStrictEqual(face("11:50", "15"), face("11:50", "14"));
		assert.notStrictEqual(face("11:50", "15"), face("11:49", "15"));
		assert.strictEqual(
			stanchionClockPicture("clockPanel", "11:50", "15").key,
			stanchionClockPicture("clockPanel", "0:42", "3").key,
		);
	});

	test("one over each stanchion's post, behind each baseline", async () => {
		const b = await load("clocks");
		const [x0, y0, z0, x1, y1, z1] = b.box;
		// (As props.py's post: 9 to 7.95 ft behind the baseline, its top at
		// 10.7 ft.)
		assert.approximately(x0, -8.7 - 1.3, 0.05);
		assert.approximately(x1, 94 + 8.7 + 1.3, 0.05);
		assert.isBelow(y0, 25);
		assert.isAbove(y1, 25);
		assert.approximately(z0, 10.62, 0.05);
		assert.isAbove(z1, 15);
	});
});

test("a ring round the floor isn't drawn between it and a camera over it", async () => {
	const ring = await load("egg");
	const cube = await load("cube");
	const from = (x: number, y: number, z: number, at = [47, 25, 0]) => {
		const [dx, dy, dz] = [at[0]! - x, at[1]! - y, at[2]! - z];
		const far = Math.hypot(dx, dy, dz);
		return {
			pos: { x, y, z },
			fwd: { x: dx / far, y: dy / far, z: dz / far },
		};
	};
	assert.isTrue(boardInTheWay(from(47, 160, 85), ring));
	// (From under it, from inside it, looking up at it.)
	assert.isFalse(boardInTheWay(from(47, 145, 42), ring));
	assert.isFalse(boardInTheWay(from(47, 60, 85), ring));
	assert.isFalse(boardInTheWay(from(47, 160, 85, [47, -40, 90]), ring));
	assert.isFalse(boardInTheWay(from(47, 160, 85), cube));
	// (On the end walls, and over the corners: drawn from anywhere.)
	for (const style of [
		"wall",
		"gable",
		"corners",
		"quarters",
		"wrap",
	] as const) {
		const board = await load(style);
		assert.isFalse(boardInTheWay(from(-35, 100, 90), board), style);
		assert.isFalse(boardInTheWay(from(47, 230, 90), board), style);
	}
	// (One over center court with others on the walls, or over the stands.)
	for (const style of ["hood", "disc", "brow"] as const) {
		assert.isFalse(boardInTheWay(from(47, 160, 85), await load(style)));
	}
	assert.isFalse(boardInTheWay(from(105, 80, 18), await load("hood")));
});
