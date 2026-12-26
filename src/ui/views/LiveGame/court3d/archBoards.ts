import { type ArenaAd, paintAd } from "./arenaAds.ts";
import { type PicCanvas, type PicPen } from "./canvases.ts";
import { cutPaint } from "./cut.ts";
import { DOT_WIDE, dotStep, drawDots, twoLines } from "./dotLetters.ts";
import {
	arenaSign,
	drawLogo,
	fitText,
	type BoardPic,
	type JumboLive,
	type JumboTeams,
	type PicBox,
} from "./jumbotron.ts";
import { drawBulbs, drawLed, gameCells } from "./led.ts";
import { paintMatrixScore, signPic } from "./oldBoards.ts";
import { rimBoardPicture } from "./rimBoards.ts";

// TWO MORE OF THE OLD BUILDINGS' BOARDS (see oldBoards.ts): the bowed face of
// bulbs the Forum had from 1967, and the eight-sided one of 1991 to 1999, a
// picture in the middle of each of its big sides. (Built in
// tools/court3d-arena/scoreboard.py: build_arch, build_octagon.)

const BLACK = "#08090c";
export const nameOf = (
	team: JumboTeams["home"],
	fallback: string,
	townFirst = false,
): string =>
	(
		(townFirst ? team?.region : team?.name) ??
		team?.region ??
		fallback
	).toUpperCase();
// The home side on the left, there: [which it is of a score, the team].
export const sidesOf = (teams: Pick<JumboTeams, "home" | "away">) =>
	[
		[1, nameOf(teams.home, "HOME")],
		[0, nameOf(teams.away, "GUEST")],
	] as const;
export const periodOf = (live: JumboLive | undefined) =>
	/\d/.exec(live?.period ?? "")?.[0] ?? "";

// What its two lines of bulbs say: a welcome by the building's name, and who
// plays (where the welcome leaves room).
const says = (teams: JumboTeams, long: number): [string, string] => {
	const lines = twoLines(
		`WELCOME TO THE ${arenaSign(teams.host ?? teams.home).replace(/^THE /, "")}`,
		long,
	);
	return [
		lines[0],
		lines[1] ||
			`${nameOf(teams.away, "GUEST")} AT ${nameOf(teams.home, "HOME")}`.slice(
				0,
				long,
			),
	];
};

// ---- of bulbs, under a bow -----------------------------------------------------

// Off pictures of 1974 and 1987. (Shares of its width at its head, and of its
// height at the middle of it. Its frame covers the last 0.045 of that.)
const BULB_WHITE = "#fff3dc";
const BULB_RED = "#ff3324";
const PLATE = "#d6f1f0";
const LABEL = "#c2ecec";
const DIM_GOLD = "#8a6d35";
const ARCH_LONG = 23;
const ARCH = {
	lines: [0.111, 0.203],
	names: { off: 0.3, y: 0.345, w: 0.2, h: 0.068 },
	score: { y: 0.394, h: 0.1 },
	clock: { y: 0.305, h: 0.124, half: 0.125 },
	groups: [-0.275, 0.285],
	rows: [0.632, 0.742, 0.856],
	row: 0.07,
	low: { y: 0.888, w: 0.27, h: 0.066 },
};
const archClockBox = (w: number, h: number): PicBox => [
	Math.round((0.5 - ARCH.clock.half) * w),
	Math.round(ARCH.clock.y * h),
	Math.round(2 * ARCH.clock.half * w),
	Math.round(ARCH.clock.h * h),
];
const paintArchClock = (
	ctx: PicPen,
	w: number,
	h: number,
	live: JumboLive | undefined,
) => {
	const [x, y, bw, bh] = archClockBox(w, h);
	cutPaint(ctx, { x, y, w: bw, h: bh }, (ctx) => {
		ctx.fillStyle = BLACK;
		ctx.fillRect(x, y, bw, bh);
		const { text } = gameCells(live?.clock ?? "");
		drawBulbs(ctx, text.trim(), x + bw / 2, y, bh, BULB_WHITE);
	});
};
const arrow = (
	ctx: PicPen,
	x: number,
	y: number,
	s: number,
	way: number,
	color: string,
) => {
	ctx.fillStyle = color;
	ctx.beginPath();
	for (const [i, [px, py]] of (
		[
			[1, 0],
			[0.1, -0.6],
			[0.1, -0.22],
			[-1, -0.22],
			[-1, 0.22],
			[0.1, 0.22],
			[0.1, 0.6],
		] as const
	).entries()) {
		const [ax, ay] = [x + way * px * s, y + py * s];
		if (i) {
			ctx.lineTo(ax, ay);
		} else {
			ctx.moveTo(ax, ay);
		}
	}
	ctx.fill();
};
export const paintArchFace = (
	ctx: PicPen,
	w: number,
	h: number,
	teams: JumboTeams,
	live: JumboLive | undefined,
	// (The signs let into its middle and its foot, once it had them.)
	mid?: ArenaAd,
	low?: ArenaAd,
) => {
	ctx.fillStyle = BLACK;
	ctx.fillRect(0, 0, w, h);
	const word = (
		text: string,
		x: number,
		y: number,
		tall: number,
		wide: number,
		color = LABEL,
	) =>
		fitText(
			ctx,
			text,
			(0.5 + x) * w,
			y * h,
			(tall * h) / 0.7,
			wide * w,
			color,
			{
				face: "condensed",
			},
		);
	word(arenaSign(teams.host ?? teams.home), 0, 0.055, 0.052, 0.42, DIM_GOLD);
	const lines = says(teams, ARCH_LONG);
	const step = (0.86 * w) / (ARCH_LONG * DOT_WIDE - 1);
	for (const [i, line] of lines.entries()) {
		drawDots(ctx, line, w / 2, ARCH.lines[i]! * h, step, BULB_WHITE);
	}
	for (const [n, [k, name]] of sidesOf(teams).entries()) {
		const s = n === 0 ? -1 : 1;
		const { off, y, w: pw, h: ph } = ARCH.names;
		ctx.fillStyle = PLATE;
		ctx.fillRect(
			(0.5 + s * off - pw / 2) * w,
			(y - ph / 2) * h,
			pw * w,
			ph * h,
		);
		word(name, s * off, y, 0.046, pw * 0.92, "#11151a");
		drawBulbs(
			ctx,
			String(live?.score?.[k] ?? ""),
			(0.5 + s * off) * w,
			ARCH.score.y * h,
			ARCH.score.h * h,
			BULB_RED,
		);
		const g = ARCH.groups[n]!;
		word("PLAYER", g - 0.08, 0.58, 0.042, 0.095);
		word("FOULS", g + 0.01, 0.58, 0.03, 0.055);
		word("TEAM", g + 0.077, 0.565, 0.027, 0.055);
		word("FOULS", g + 0.077, 0.597, 0.027, 0.055);
		for (const [row, top] of ARCH.rows.entries()) {
			drawBulbs(
				ctx,
				":",
				(0.5 + g + 0.018) * w,
				top * h,
				ARCH.row * h,
				BULB_WHITE,
			);
			if (row === 2) {
				drawBulbs(
					ctx,
					String(live?.fouls?.[k] ?? ""),
					(0.5 + g + 0.066) * w,
					top * h,
					ARCH.row * h,
					BULB_WHITE,
				);
			}
		}
	}
	word("TIME OUT", 0, 0.47, 0.045, 0.17, "#b52a1f");
	for (const s of [-1, 1]) {
		arrow(ctx, (0.5 + s * 0.13) * w, 0.47 * h, 0.014 * w, s, "#4a1512");
	}
	const period = 0.614;
	drawBulbs(ctx, periodOf(live), 0.5 * w, period * h, 0.104 * h, BULB_RED);
	word("PERIOD", 0, 0.766, 0.045, 0.12);
	if (mid) {
		paintAd(ctx, 0.36 * w, 0.53 * h, 0.28 * w, 0.066 * h, mid);
	}
	const { y, w: lw, h: lh } = ARCH.low;
	if (low) {
		paintAd(ctx, (0.5 - lw / 2) * w, (y - lh / 2) * h, lw * w, lh * h, low);
	} else {
		ctx.fillStyle = "#15171b";
		ctx.fillRect((0.5 - lw / 2) * w, (y - lh / 2) * h, lw * w, lh * h);
		word("TIME OUTS", 0, y - 0.016, 0.028, 0.13, "#e2736c");
		word("LEFT", 0, y + 0.018, 0.028, 0.13, "#e2736c");
		for (const s of [-1, 1]) {
			arrow(ctx, (0.5 + s * 0.11) * w, y * h, 0.017 * w, s, "#e2736c");
		}
	}
	paintArchClock(ctx, w, h, live);
};

// ---- of eight sides ------------------------------------------------------------

// Off pictures of the 1990s: numbers of bars in framed windows, five men a side
// down either edge, and a picture. (Feet: across from its middle, up from the
// floor, as tools/court3d-arena/scoreboard.py OCTAGON has its face.)
const FACE = { half: 9.95, foot: 31.3, top: 43.75 };
const CASE = "#17133c";
const PANE = "#0b0a18";
const FRAME = "#aeb0e2";
const WARM = "#ffe7a6";
const MEN = "#f0592f";
const PICTURE = { x: -4.85, y: 39.15, w: 9.7, h: 7.15 };
const CLOCK = { x: -3.15, y: 43.55, w: 6.3, h: 1.75 };
const COLUMNS = [
	["PLR", -1.35],
	["FLS", -0.05],
	["PTS", 1.15],
] as const;
const MEN_OFF = 7.65;

const feet =
	(w: number, h: number) =>
	(x: number, z: number): [number, number] => [
		((x + FACE.half) / (2 * FACE.half)) * w,
		((FACE.top - z) / (FACE.top - FACE.foot)) * h,
	];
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
const octClockBox = (w: number, h: number): PicBox => boxAt(w, h, CLOCK);
// (A window in the case, a pale line round it.)
const windowOn = (ctx: PicPen, [x, y, w, h]: PicBox, line: number) => {
	ctx.fillStyle = FRAME;
	ctx.fillRect(x, y, w, h);
	ctx.fillStyle = PANE;
	ctx.fillRect(x + line, y + line, w - 2 * line, h - 2 * line);
};
const paintOctClock = (
	ctx: PicPen,
	w: number,
	h: number,
	live: JumboLive | undefined,
) => {
	const box = octClockBox(w, h);
	const [x, y, bw, bh] = box;
	cutPaint(ctx, { x, y, w: bw, h: bh }, (ctx) => {
		windowOn(ctx, box, 0.005 * h);
		const { text, cells } = gameCells(live?.clock ?? "");
		drawLed(ctx, text, cells, x + bw / 2, y + bh * 0.15, bh * 0.7, WARM);
	});
};
// The picture on a screen of theirs: the home side's mark, or a welcome.
export const paintMark = (
	ctx: PicPen,
	[x, y, sw, sh]: PicBox,
	teams: JumboTeams,
	logo: PicCanvas | undefined,
) => {
	ctx.fillStyle = "#dfe6f2";
	ctx.fillRect(x, y, sw, sh);
	if (logo) {
		drawLogo(ctx, logo, x + sw / 2, y + sh / 2, Math.min(sw, sh) * 0.86);
	} else {
		const sign = arenaSign(teams.host ?? teams.home);
		const color = (teams.host ?? teams.home)?.colors?.[0] || "#39307c";
		for (const [i, text] of ["WELCOME TO", sign].entries()) {
			fitText(
				ctx,
				text,
				x + sw / 2,
				y + sh * (i ? 0.62 : 0.32),
				sh * (i ? 0.3 : 0.2),
				sw * 0.88,
				color,
				{ face: "condensed" },
			);
		}
	}
};
export const paintOctFace = (
	ctx: PicPen,
	w: number,
	h: number,
	teams: JumboTeams,
	logo: PicCanvas | undefined,
	live: JumboLive | undefined,
) => {
	const at = feet(w, h);
	const ft = w / (2 * FACE.half);
	ctx.fillStyle = CASE;
	ctx.fillRect(0, 0, w, h);
	const word = (
		text: string,
		x: number,
		z: number,
		tall: number,
		wide: number,
		color = WARM,
	) =>
		fitText(ctx, text, ...at(x, z), (tall * ft) / 0.7, wide * ft, color, {
			face: "condensed",
		});
	const digits = (
		value: number | string | undefined,
		cells: string,
		x: number,
		z: number,
		tall: number,
		color = WARM,
	) => {
		const [px, py] = at(x, z);
		drawLed(
			ctx,
			String(value ?? "").padStart(cells.length, " "),
			cells,
			px,
			py - (tall * ft) / 2,
			tall * ft,
			color,
		);
	};
	const line = 0.005 * h;
	for (const [n, [k, name]] of sidesOf(teams).entries()) {
		const s = n === 0 ? -1 : 1;
		const mid = s * 7.15;
		const step = dotStep(name, 4.4 * ft, 0.125 * ft);
		const [nx, ny] = at(mid, 43.0);
		drawDots(ctx, name, nx, ny - 3.5 * step, step, WARM);
		windowOn(
			ctx,
			boxAt(w, h, { x: mid - 1.45, y: 42.15, w: 2.9, h: 1.8 }),
			line,
		);
		digits(live?.score?.[k], "888", mid, 41.25, 1.25);
		for (const [i, [label, off]] of COLUMNS.entries()) {
			const x = s * MEN_OFF + off;
			word(label, x, 38.9, 0.5, 1.0);
			for (const [row, man] of (live?.men?.[k] ?? []).entries()) {
				digits(
					[man.no, man.pf, man.pts][i],
					i === 1 ? "8" : "88",
					x,
					38.12 - row * 0.98,
					0.72,
					i === 0 ? MEN : WARM,
				);
			}
		}
		word("TM.FLS", s * MEN_OFF - 0.85, 33.35, 0.5, 1.7);
		word("TOL", s * MEN_OFF + 1.15, 33.35, 0.5, 1.0);
		digits(live?.fouls?.[k], "88", s * MEN_OFF - 0.85, 32.3, 0.72, MEN);
	}
	const period = boxAt(w, h, { x: -3.05, y: 41.6, w: 2.3, h: 1.95 });
	windowOn(ctx, period, line);
	word("PERIOD", -1.9, 41.2, 0.42, 1.9);
	digits(periodOf(live), "8", -1.9, 40.4, 0.9, WARM);
	// The picture: the home side's mark, or a welcome.
	const screen = boxAt(w, h, PICTURE);
	const [x, y, sw, sh] = screen;
	ctx.fillStyle = "#050508";
	ctx.fillRect(x - 0.25 * ft, y - 0.25 * ft, sw + 0.5 * ft, sh + 0.5 * ft);
	paintMark(ctx, screen, teams, logo);
	paintOctClock(ctx, w, h, live);
};
const OCT_LONG = 39;
const paintOctSays = (ctx: PicPen, w: number, h: number, teams: JumboTeams) => {
	ctx.fillStyle = CASE;
	ctx.fillRect(0, 0, w, h);
	const lines = says(teams, OCT_LONG);
	const step = h / 16;
	for (const [i, line] of lines.entries()) {
		drawDots(
			ctx,
			line,
			w / 2,
			(0.5 + i * 8) * step,
			dotStep(line, w, step),
			WARM,
		);
	}
};
// A long wedge of a sponsor's color, down to a point, its name up it.
const paintOctWedge = (
	ctx: PicPen,
	w: number,
	h: number,
	ad: ArenaAd | undefined,
) => {
	ctx.fillStyle = CASE;
	ctx.fillRect(0, 0, w, h);
	if (!ad) {
		return;
	}
	ctx.fillStyle = ad.bg;
	ctx.beginPath();
	ctx.moveTo(0.04 * w, 0);
	ctx.lineTo(0.96 * w, 0);
	ctx.lineTo(0.56 * w, 0.985 * h);
	ctx.lineTo(0.44 * w, 0.985 * h);
	ctx.fill();
	ctx.save();
	ctx.translate(w / 2, 0.35 * h);
	ctx.rotate(-Math.PI / 2);
	if (ad.picture && ad.picture.width > 0) {
		const k = Math.min(
			(0.6 * h) / ad.picture.width,
			(0.52 * w) / ad.picture.height,
		);
		ctx.drawImage(
			ad.picture,
			(-ad.picture.width * k) / 2,
			(-ad.picture.height * k) / 2,
			ad.picture.width * k,
			ad.picture.height * k,
		);
	} else {
		fitText(ctx, ad.text, 0, 0, 0.62 * w, 0.56 * h, ad.fg, {
			face: "condensed",
		});
	}
	ctx.restore();
};

// ---- which of them a region is ---------------------------------------------------

// A sign on the building's own: what it says of itself, plain where nothing is
// said (see arenaAds.ts: a painted sign `at` its board's list).
export const plain = (name: string, color: string): BoardPic => ({
	key: name,
	paint: (ctx, w, h) => {
		ctx.fillStyle = color;
		ctx.fillRect(0, 0, w, h);
	},
});

export const archBoardPicture = (
	name: string,
	teams: JumboTeams,
	logo: PicCanvas | undefined,
	alt: boolean,
	live: JumboLive | undefined,
): BoardPic | undefined => {
	const { overs = [], unders = [] } = teams.painted ?? {};
	const scores = `${live?.score?.join("-") ?? ""}|${live?.period}|${live?.fouls?.join("-") ?? ""}`;
	switch (name) {
		case "archFace": {
			const [mid, low] = [overs[2], overs[3]];
			const still = `${name}|${scores}|${mid?.text ?? ""}|${low?.text ?? ""}|${!!mid?.picture}${!!low?.picture}`;
			return {
				key: `${still}|${live?.clock ?? ""}`,
				paint: (ctx, w, h) => paintArchFace(ctx, w, h, teams, live, mid, low),
				...(live
					? {
							clock: {
								still,
								box: archClockBox,
								paint: (ctx, w, h) => paintArchClock(ctx, w, h, live),
							},
						}
					: {}),
			};
		}
		case "octFace": {
			const shown = alt ? undefined : logo;
			const men = live?.men
				?.flat()
				.map((m) => `${m.no}.${m.pf}.${m.pts}`)
				.join();
			const still = `${name}|${scores}|${men ?? ""}|${!!shown}`;
			return {
				key: `${still}|${live?.clock ?? ""}`,
				paint: (ctx, w, h) => paintOctFace(ctx, w, h, teams, shown, live),
				...(live
					? {
							clock: {
								still,
								box: octClockBox,
								paint: (ctx, w, h) => paintOctClock(ctx, w, h, live),
							},
						}
					: {}),
			};
		}
		case "octSays":
			return {
				key: name,
				paint: (ctx, w, h) => paintOctSays(ctx, w, h, teams),
			};
		case "octWedge": {
			const ad = overs[2] ?? unders[1];
			return {
				key: `${name}|${ad?.text ?? ""}|${!!ad?.picture}`,
				paint: (ctx, w, h) => paintOctWedge(ctx, w, h, ad),
			};
		}
		// (The building's own signs: the second over it.)
		case "octCorner":
			return overs[1] ? signPic(name, overs[1]) : plain(name, CASE);
		case "octShaft":
			return overs[1] ? signPic(name, overs[1]) : plain(name, "#cfccc6");
		case "archOverA":
		case "octOver":
			return signPic(name, overs[0]);
		case "archOverB":
			return signPic(name, overs[1]);
		case "archUnderA":
			return signPic(name, unders[0]);
		// (It turned from one to another.)
		case "octUnder":
			return signPic(name, (alt && overs[2] && unders[1]) || unders[0]);
		case "archUnderB":
			return signPic(name, unders[1]);
		// (Along the ends, lit from behind: whose they were no picture says, but
		// for one.)
		case "archSign":
			return unders[2] ? signPic(name, unders[2]) : plain(name, "#dfe6ef");
		// (Over the gates at the floor's corners.)
		case "gateRed":
		case "gateWhite":
		case "gatePeak":
		case "gateFlat": {
			const ad =
				unders[{ gateRed: 3, gateWhite: 4, gatePeak: 5, gateFlat: 6 }[name]];
			return ad ? signPic(name, ad) : plain(name, "#eef0f2");
		}
		case "archPane":
			return plain(name, "#dfe6ef");
		case "archAmber":
			return plain(name, "#c98a34");
		case "archScore":
			return {
				key: `${name}|${scores}`,
				paint: (ctx, w, h) => paintMatrixScore(ctx, w, h, teams, live),
			};
		default:
			return rimBoardPicture(name, teams, logo, alt, live);
	}
};
