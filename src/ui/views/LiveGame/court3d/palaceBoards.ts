import { nameOf, paintMark, periodOf, plain, sidesOf } from "./archBoards.ts";
import { type ArenaAd } from "./arenaAds.ts";
import { type PicCanvas, type PicPen } from "./canvases.ts";
import { cutPaint } from "./cut.ts";
import { dotStep, drawDots } from "./dotLetters.ts";
import {
	arenaSign,
	fitText,
	type BoardPic,
	type JumboLive,
	type JumboTeams,
	type PicBox,
} from "./jumbotron.ts";
import { drawLed, gameCells } from "./led.ts";
import { signPic } from "./oldBoards.ts";

// THE PALACE OF AUBURN HILLS'S BOARDS: the box between four posts it opened with,
// what its second had besides screens (scores in lamps between two signs in neon, a
// sign round each corner), what its last did (the building's name, the light in its
// corners). (Built in tools/court3d-arena/scoreboard.py: build_mast, build_collar,
// build_piston.)

const BLACK = "#08080b";

// ---- the first: a picture between the two teams --------------------------------

// Off two stills of 1991. (Feet from its middle, feet up in the hall.)
const FACE = { half: 13.09, foot: 38.4, top: 52.0 };
const SCREEN = { x: -6.2, y: 48.1, w: 12.4, h: 8.7 };
const CLOCK = { x: -4.4, y: 51.6, w: 8.8, h: 2.5 };
const WARM = "#ffe9ac";
const RED = "#ff4a34";
const MEN = { name: 9.75, no: -1.35, pts: 1.3, top: 47.2, step: 1.5 };

const feet = (w: number, h: number) => (x: number, z: number) =>
	[
		((x + FACE.half) / (2 * FACE.half)) * w,
		((FACE.top - z) / (FACE.top - FACE.foot)) * h,
	] as const;
const boxAt = (
	w: number,
	h: number,
	at: { x: number; y: number; w: number; h: number },
): PicBox => {
	const [x0, y0] = feet(w, h)(at.x, at.y);
	const [x1, y1] = feet(w, h)(at.x + at.w, at.y - at.h);
	return [
		Math.round(x0),
		Math.round(y0),
		Math.round(x1 - x0),
		Math.round(y1 - y0),
	];
};
const mastClockBox = (w: number, h: number) => boxAt(w, h, CLOCK);
const paintMastClock = (
	ctx: PicPen,
	w: number,
	h: number,
	live: JumboLive | undefined,
) => {
	const [x, y, bw, bh] = mastClockBox(w, h);
	cutPaint(ctx, { x, y, w: bw, h: bh }, (ctx) => {
		ctx.fillStyle = BLACK;
		ctx.fillRect(x, y, bw, bh);
		const { text, cells } = gameCells(live?.clock ?? "");
		drawLed(ctx, text, cells, x + bw / 2, y + bh * 0.1, bh * 0.8, WARM);
	});
};
export const paintMastFace = (
	ctx: PicPen,
	w: number,
	h: number,
	teams: JumboTeams,
	logo: PicCanvas | undefined,
	live: JumboLive | undefined,
) => {
	const at = feet(w, h);
	const ft = w / (2 * FACE.half);
	ctx.fillStyle = BLACK;
	ctx.fillRect(0, 0, w, h);
	const digits = (
		value: number | string | undefined,
		cells: string,
		x: number,
		z: number,
		tall: number,
		color: string,
	) => {
		const [px, py] = at(x, z);
		drawLed(
			ctx,
			String(value ?? "").padStart(cells.length, " "),
			cells,
			px,
			py,
			tall * ft,
			color,
		);
	};
	for (const [n, [k, name]] of sidesOf(teams).entries()) {
		const mid = (n === 0 ? -1 : 1) * MEN.name;
		// Its name in lamps, its score under it.
		const step = dotStep(name, 5.6 * ft, 0.19 * ft);
		const [nx, ny] = at(mid, 50.9);
		drawDots(ctx, name, nx, ny - 3.5 * step, step, WARM);
		digits(live?.score?.[k], "888", mid, 49.95, 1.75, RED);
		// The five men on the floor, their points beside them.
		for (const [row, man] of (live?.men?.[k] ?? []).entries()) {
			const z = MEN.top - row * MEN.step;
			digits(man.no, "88", mid + MEN.no, z, 1.1, WARM);
			digits(man.pts, "88", mid + MEN.pts, z, 1.1, RED);
		}
		digits(live?.fouls?.[k], "88", mid, 39.6, 0.95, WARM);
	}
	digits(periodOf(live), "8", 5.2, 51.2, 1.7, WARM);
	paintMark(ctx, boxAt(w, h, SCREEN), teams, logo);
	paintMastClock(ctx, w, h, live);
};

// A post, as tall as the box: a sponsor's letters one under another, or bare.
const paintPost = (
	ctx: PicPen,
	w: number,
	h: number,
	ad: ArenaAd | undefined,
) => {
	ctx.fillStyle = ad?.bg ?? "#d9d8d6";
	ctx.fillRect(0, 0, w, h);
	const letters = [...(ad?.text ?? "").replaceAll(/\W/g, "")].slice(0, 9);
	const step = Math.min(0.155 * h, (0.8 * h) / Math.max(1, letters.length));
	for (const [i, letter] of letters.entries()) {
		fitText(
			ctx,
			letter.toUpperCase(),
			w / 2,
			h * 0.47 + (i - (letters.length - 1) / 2) * step,
			step * 1.02,
			w * 0.74,
			ad!.fg,
			{ face: "condensed" },
		);
	}
};

// ---- the second: the score in lamps ----------------------------------------------

// Off a photo of 2008. (Shares of its width and of its height.)
const LAMP = "#ffa02e";
const NEON = "#ff5a26";
const collarClockBox = (w: number, h: number): PicBox => [
	Math.round(0.36 * w),
	Math.round(0.08 * h),
	Math.round(0.28 * w),
	Math.round(0.3 * h),
];
const paintCollarClock = (
	ctx: PicPen,
	w: number,
	h: number,
	live: JumboLive | undefined,
) => {
	const [x, y, bw, bh] = collarClockBox(w, h);
	cutPaint(ctx, { x, y, w: bw, h: bh }, (ctx) => {
		ctx.fillStyle = BLACK;
		ctx.fillRect(x, y, bw, bh);
		const { text, cells } = gameCells(live?.clock ?? "");
		drawLed(ctx, text, cells, x + bw / 2, y, bh, LAMP);
	});
};
export const paintCollarScore = (
	ctx: PicPen,
	w: number,
	h: number,
	teams: JumboTeams,
	live: JumboLive | undefined,
) => {
	ctx.fillStyle = BLACK;
	ctx.fillRect(0, 0, w, h);
	// The building's name in neon at both ends, a line round it.
	const sign = arenaSign(teams.host ?? teams.home).replace(/^THE /, "");
	const [first = "", ...rest] = sign.split(" ");
	for (const x of [0.14, 0.86]) {
		ctx.strokeStyle = NEON;
		ctx.lineWidth = 0.018 * h;
		ctx.strokeRect((x - 0.115) * w, 0.09 * h, 0.23 * w, 0.82 * h);
		const put = (text: string, y: number, tall: number) =>
			fitText(ctx, text, x * w, y * h, tall * h, 0.2 * w, NEON, {
				face: "condensed",
			});
		put(first, rest.length ? 0.4 : 0.5, 0.52);
		if (rest.length) {
			put(rest.join(" "), 0.75, 0.2);
		}
	}
	for (const [n, [k, name]] of sidesOf(teams).entries()) {
		const x = (0.5 + (n === 0 ? -1 : 1) * 0.145) * w;
		drawDots(
			ctx,
			name,
			x,
			0.44 * h,
			dotStep(name, 0.17 * w, (0.13 * h) / 7),
			LAMP,
		);
		drawLed(
			ctx,
			String(live?.score?.[k] ?? "").padStart(3, " "),
			"888",
			x,
			0.63 * h,
			0.28 * h,
			LAMP,
		);
	}
	drawLed(ctx, periodOf(live), "8", 0.5 * w, 0.68 * h, 0.23 * h, LAMP);
	paintCollarClock(ctx, w, h, live);
};

// ---- the last: light in an engine ------------------------------------------------

const paintGlow = (ctx: PicPen, w: number, h: number) => {
	ctx.fillStyle = "#04091c";
	ctx.fillRect(0, 0, w, h);
	for (const y of [0.17, 0.5, 0.83]) {
		const g = ctx.createLinearGradient(0, (y - 0.16) * h, 0, (y + 0.16) * h);
		g.addColorStop(0, "rgba(20, 60, 220, 0)");
		g.addColorStop(0.5, "rgba(48, 110, 255, 0.95)");
		g.addColorStop(1, "rgba(20, 60, 220, 0)");
		ctx.fillStyle = g;
		ctx.fillRect(0, (y - 0.16) * h, w, 0.32 * h);
	}
};
// The building's name, white on black, its first word large.
const paintName = (ctx: PicPen, w: number, h: number, sign: string) => {
	ctx.fillStyle = BLACK;
	ctx.fillRect(0, 0, w, h);
	const words = sign.split(" ");
	const the = words[0] === "THE" ? words.shift() : undefined;
	const [first = "", ...rest] = words;
	const put = (text: string, y: number, tall: number, wide: number) =>
		fitText(ctx, text, w / 2, y * h, tall * h, wide * w, "#ffffff", {
			face: "condensed",
		});
	if (the) {
		put("T H E", 0.12, 0.16, 0.4);
	}
	put(first, 0.48, 0.7, 0.86);
	put(rest.join(" "), 0.88, 0.19, 0.8);
};

// ---- which of them a region is ---------------------------------------------------

export const palaceBoardPicture = (
	name: string,
	teams: JumboTeams,
	logo: PicCanvas | undefined,
	alt: boolean,
	live: JumboLive | undefined,
): BoardPic | undefined => {
	const { overs = [], unders = [], own } = teams.painted ?? {};
	const scores = `${live?.score?.join("-") ?? ""}|${live?.period}|${live?.fouls?.join("-") ?? ""}`;
	const sign = arenaSign(teams.host ?? teams.home);
	switch (name) {
		case "mastFace": {
			const shown = alt ? undefined : logo;
			const men = live?.men
				?.flat()
				.map((m) => `${m.no}.${m.pts}`)
				.join();
			const still = `${name}|${scores}|${men ?? ""}|${!!shown}`;
			return {
				key: `${still}|${live?.clock ?? ""}`,
				paint: (ctx, w, h) => paintMastFace(ctx, w, h, teams, shown, live),
				...(live
					? {
							clock: {
								still,
								box: mastClockBox,
								paint: (ctx, w, h) => paintMastClock(ctx, w, h, live),
							},
						}
					: {}),
			};
		}
		case "mastOver":
			return signPic(name, overs[0]);
		// (Lit from behind, blank where no sign of its own is known.)
		case "mastUnder":
			return unders[0] ? signPic(name, unders[0]) : plain(name, "#dfe9ea");
		// (Its posts: the second sign over it, one of its own alone.)
		case "mastPost": {
			const ad = own ? overs[1] : undefined;
			return {
				key: `${name}|${ad?.text ?? ""}`,
				paint: (ctx, w, h) => paintPost(ctx, w, h, ad),
			};
		}
		case "collarCorner": {
			if (overs[0]) {
				return signPic(name, overs[0]);
			}
			const home = teams.home;
			return {
				key: `${name}|${home?.abbrev ?? ""}|${!!logo}`,
				paint: (ctx, w, h) => {
					ctx.fillStyle = home?.colors?.[0] || "#23262e";
					ctx.fillRect(0, 0, w, h);
					fitText(
						ctx,
						nameOf(home, "HOME"),
						w / 2,
						h / 2,
						h * 0.3,
						w * 0.86,
						"#ffffff",
						{ face: "condensed" },
					);
				},
			};
		}
		case "collarScore": {
			const still = `${name}|${scores}|${sign}`;
			return {
				key: `${still}|${live?.clock ?? ""}`,
				paint: (ctx, w, h) => paintCollarScore(ctx, w, h, teams, live),
				...(live
					? {
							clock: {
								still,
								box: collarClockBox,
								paint: (ctx, w, h) => paintCollarClock(ctx, w, h, live),
							},
						}
					: {}),
			};
		}
		case "pistonGlow":
			return { key: name, paint: paintGlow };
		case "pistonLamp":
			return plain(name, "#7fb0ff");
		// (Over the ways in to the upper level.)
		case "pistonGate": {
			const { home } = teams;
			return {
				key: `${name}|${home?.abbrev ?? ""}`,
				paint: (ctx, w, h) => {
					ctx.fillStyle = BLACK;
					ctx.fillRect(0, 0, w, h);
					fitText(
						ctx,
						nameOf(home, "HOME"),
						w / 2,
						h / 2,
						h * 0.72,
						w * 0.9,
						"#ffffff",
						{ face: "condensed" },
					);
				},
			};
		}
		case "pistonName":
			return {
				key: `${name}|${sign}`,
				paint: (ctx, w, h) => paintName(ctx, w, h, sign),
			};
		default:
			return undefined;
	}
};
