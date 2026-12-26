import { archBoardPicture } from "./archBoards.ts";
import type { BoardFace } from "./boardArt.ts";
import { type ArenaAd, paintAd } from "./arenaAds.ts";
import { makeCanvas, pen2d, type PicCanvas, type PicPen } from "./canvases.ts";
import { cutPaint } from "./cut.ts";
import {
	arenaSign,
	drawLogo,
	fitText,
	type BoardPic,
	type JumboLive,
	type JumboTeams,
	type PicBox,
} from "./jumbotron.ts";
import { drawBulbs, gameCells } from "./led.ts";

// THE BOARDS OF THE OLD BUILDINGS, before there were screens: painted metal,
// with bulbs or dials let into it. (Built in tools/court3d-arena/scoreboard.py;
// what is round them is lit by the building, so it is painted here as it is
// seen, not as a screen gives it off: see gpu/scoreboard.ts "paint".)

// The faces they are lettered in.
export const OLD_FACES: BoardFace[] = ["condensed", "grotesque"];
const WHITE = "#efece2";
const BULB = "#ffe2b8";
const GOLD = "#b08a35";
const BLACK = "#08090c";

// ---- of digits -----------------------------------------------------------------

// A funnel's side, wider at its head than its foot: the two scores round the
// period, rows of digits for the penalties (dark at a basketball game), the clock
// on a panel of its own along the foot. As the Boston Garden's was, 1970 to 1995
// (photos of 1972). (Shares of its width and height; its foot's half width of the
// whole's.)
const FOOT_HALF = 0.3;
const LAMP_CLOCK = { x: 0.28, y: 0.83, w: 0.44, h: 0.13 };
const LAMP_FOOT = 0.79;
const LAMP_TEAMS = [0.26, 0.745] as const;
const LAMP_WORDS: [string, number, number][] = [
	["VISITOR", LAMP_TEAMS[0], 0.06],
	["PERIOD", 0.5, 0.06],
	["HOME", LAMP_TEAMS[1], 0.06],
	["PENALTY", 0.385, 0.258],
	["TIME", 0.645, 0.258],
];

export const lampClockBox = (w: number, h: number): PicBox => [
	Math.round(LAMP_CLOCK.x * w),
	Math.round(LAMP_CLOCK.y * h),
	Math.round(LAMP_CLOCK.w * w),
	Math.round(LAMP_CLOCK.h * h),
];
export const paintLampClock = (
	ctx: PicPen,
	w: number,
	h: number,
	live: JumboLive | undefined,
) => {
	const [x, y, bw, bh] = lampClockBox(w, h);
	cutPaint(ctx, { x, y, w: bw, h: bh }, (ctx) => {
		ctx.fillStyle = BLACK;
		ctx.fillRect(x, y, bw, bh);
		const { text } = gameCells(live?.clock ?? "");
		drawBulbs(ctx, text.trim(), x + bw / 2, y, bh, BULB);
	});
};
export const paintLampFace = (
	ctx: PicPen,
	w: number,
	h: number,
	live: JumboLive | undefined,
) => {
	ctx.fillStyle = BLACK;
	ctx.fillRect(0, 0, w, h);
	// (The gold strips up its corners and along its foot; the clock's panel, a
	// line over it.)
	const edge = 0.018 * w;
	const foot = (0.5 - FOOT_HALF) * w;
	ctx.fillStyle = "#1c1e23";
	ctx.fillRect(0, LAMP_FOOT * h, w, 0.008 * h);
	ctx.fillStyle = GOLD;
	for (const side of [-1, 1]) {
		const x = (from: number) => w / 2 + side * (w / 2 - from);
		ctx.beginPath();
		ctx.moveTo(x(0), 0);
		ctx.lineTo(x(edge), 0);
		ctx.lineTo(x(foot + edge), h);
		ctx.lineTo(x(foot), h);
		ctx.fill();
	}
	ctx.fillRect(0, h - edge * 0.8, w, edge * 0.8);
	for (const [word, x, y] of LAMP_WORDS) {
		fitText(ctx, word, x * w, y * h, 0.062 * h, 0.205 * w, WHITE, {
			face: "grotesque",
		});
	}
	for (const [i, x] of LAMP_TEAMS.entries()) {
		drawBulbs(
			ctx,
			String(live?.score?.[i] ?? ""),
			x * w,
			0.105 * h,
			0.105 * h,
			BULB,
		);
	}
	drawBulbs(
		ctx,
		/\d/.exec(live?.period ?? "")?.[0] ?? "",
		0.5 * w,
		0.105 * h,
		0.105 * h,
		BULB,
	);
	paintLampClock(ctx, w, h, live);
};

// ---- of dials ------------------------------------------------------------------

// A flat panel with a big dial in the middle that a hand runs down on (twenty
// minutes round, a hockey period), a small one either side for a penalty, and
// slots the numbers were hung in: the score in the lower ones. As the Boston
// Garden's was, till 1969.
const PANEL = "#17181b";
const SLOT = "#0c0d0f";
const PALE = "#d9d5c6";
const HAND = "#141414";
// What each building's is painted: its panel, its dials. (Chicago Stadium's in
// color, 1968: dark red, its dials lit amber from behind.)
type DialPaint = { panel: string; dial: string };
const DIAL_PAINT = {
	dial: { panel: PANEL, dial: PALE },
	timer: { panel: "#3a1517", dial: "#e0a95c" },
} satisfies Record<string, DialPaint>;
const ROUND_MINUTES = 20;
const DIAL = { x: 0.5, y: 0.565, r: 0.163 };
const SIDE_DIALS = [0.165, 0.835] as const;

// How many minutes are left by the clock (none: a break, or the end).
export const minutesLeft = (clock: string): number => {
	const m = /^(?:(\d+):)?(\d+(?:\.\d+)?)$/.exec(clock.trim());
	return m ? Number(m[1] ?? 0) + Number(m[2]) / 60 : 0;
};

const disc = (
	ctx: PicPen,
	x: number,
	y: number,
	r: number,
	color: string | CanvasGradient,
) => {
	ctx.fillStyle = color;
	ctx.beginPath();
	ctx.arc(x, y, r, 0, 2 * Math.PI);
	ctx.fill();
};
// A hand from the middle, `turn` of the way round from the top.
const hand = (
	ctx: PicPen,
	x: number,
	y: number,
	long: number,
	wide: number,
	turn: number,
) => {
	ctx.save();
	ctx.translate(x, y);
	ctx.rotate(turn * 2 * Math.PI);
	ctx.fillStyle = HAND;
	ctx.beginPath();
	ctx.moveTo(-wide * 0.6, long * 0.2);
	ctx.lineTo(-wide, -long * 0.72);
	ctx.lineTo(0, -long);
	ctx.lineTo(wide, -long * 0.72);
	ctx.lineTo(wide * 0.6, long * 0.2);
	ctx.fill();
	ctx.restore();
};
const ticks = (
	ctx: PicPen,
	x: number,
	y: number,
	r: number,
	n: number,
	strong: number,
) => {
	ctx.strokeStyle = HAND;
	for (let i = 0; i < n; i++) {
		const big = i % strong === 0;
		const a = (i / n) * 2 * Math.PI;
		ctx.lineWidth = r * (big ? 0.035 : 0.016);
		ctx.beginPath();
		for (const k of [0.94, big ? 0.8 : 0.87]) {
			const [px, py] = [x + Math.sin(a) * r * k, y - Math.cos(a) * r * k];
			if (k === 0.94) {
				ctx.moveTo(px, py);
			} else {
				ctx.lineTo(px, py);
			}
		}
		ctx.stroke();
	}
};

export const dialClockBox = (w: number, h: number): PicBox => {
	const r = Math.ceil(DIAL.r * w) + 1;
	return [Math.round(DIAL.x * w) - r, Math.round(DIAL.y * h) - r, 2 * r, 2 * r];
};
export const paintDialClock = (
	ctx: PicPen,
	w: number,
	h: number,
	live: JumboLive | undefined,
	own: DialPaint = DIAL_PAINT.dial,
) => {
	const [x0, y0, size] = dialClockBox(w, h);
	const [x, y, r] = [x0 + size / 2, y0 + size / 2, DIAL.r * w];
	cutPaint(ctx, { x: x0, y: y0, w: size, h: size }, (ctx) => {
		ctx.fillStyle = own.panel;
		ctx.fillRect(x0, y0, size, size);
		disc(ctx, x, y, r, WHITE);
		disc(ctx, x, y, r * 0.95, own.dial);
		ticks(ctx, x, y, r * 0.98, 60, 3);
		for (const [i, n] of ["0", "5", "10", "15"].entries()) {
			const a = (i * Math.PI) / 2;
			fitText(
				ctx,
				n,
				x + Math.sin(a) * r * 0.62,
				y - Math.cos(a) * r * 0.62,
				r * 0.27,
				r * 0.4,
				"#55534c",
				{ face: "condensed" },
			);
		}
		hand(
			ctx,
			x,
			y,
			r * 0.8,
			r * 0.045,
			minutesLeft(live?.clock ?? "") / ROUND_MINUTES,
		);
		disc(ctx, x, y, r * 0.06, HAND);
	});
};

export const paintDialFace = (
	ctx: PicPen,
	w: number,
	h: number,
	live: JumboLive | undefined,
	own: DialPaint = DIAL_PAINT.dial,
) => {
	const edge = 0.013 * w;
	ctx.fillStyle = WHITE;
	ctx.fillRect(0, 0, w, h);
	ctx.fillStyle = own.panel;
	ctx.fillRect(edge, edge, w - 2 * edge, h - 2 * edge);
	const says = (
		word: string,
		x: number,
		y: number,
		tall: number,
		wide: number,
		color = WHITE,
	) =>
		fitText(ctx, word, x * w, y * h, tall * h, wide * w, color, {
			face: "condensed",
		});
	const slot = (x: number, y: number, wide: number, tall: number) => {
		ctx.fillStyle = SLOT;
		ctx.fillRect(x * w, y * h, wide * w, tall * h);
	};
	for (const [i, x] of SIDE_DIALS.entries()) {
		const s = i === 0 ? 1 : -1;
		const team = i === 0 ? "VISITORS" : "HOME";
		says(team, x, 0.115, 0.125, 0.22);
		says("PENALTY", x, 0.235, 0.075, 0.11);
		for (const k of [-0.115, -0.073, 0.073, 0.115]) {
			slot(x + k - 0.018, 0.2, 0.036, 0.1);
		}
		says("PLAYER", x - 0.105, 0.345, 0.062, 0.1);
		says("PLAYER", x + 0.105, 0.345, 0.062, 0.1);
		// (The penalty's: nobody is in the box.)
		const [dx, dy, r] = [x * w, 0.565 * h, 0.105 * w];
		disc(ctx, dx, dy, r, own.dial);
		ctx.strokeStyle = HAND;
		ctx.lineWidth = r * 0.03;
		ctx.beginPath();
		ctx.arc(dx, dy, r * 0.63, 0, 2 * Math.PI);
		ctx.stroke();
		ticks(ctx, dx, dy, r, 10, 2);
		hand(ctx, dx, dy, r * 0.82, r * 0.05, 0);
		// The score: an arrow to the slots its numbers hang in.
		const ax = x - s * 0.055;
		ctx.fillStyle = WHITE;
		ctx.beginPath();
		const at = (k: number, y: number) => [(ax + s * k) * w, y * h] as const;
		for (const [n, [k, y]] of (
			[
				[-0.062, 0.79],
				[0.048, 0.79],
				[0.066, 0.825],
				[0.048, 0.86],
				[-0.062, 0.86],
			] as const
		).entries()) {
			const [px, py] = at(k, y);
			if (n === 0) {
				ctx.moveTo(px, py);
			} else {
				ctx.lineTo(px, py);
			}
		}
		ctx.fill();
		says("SCORE", ax - s * 0.006, 0.826, 0.07, 0.09, own.panel);
		says(team, ax, 0.915, 0.09, 0.125);
		const digits = String(live?.score?.[i] ?? "").padStart(3, " ");
		const x0 = x + (i === 0 ? 0.02 : -0.02 - 3 * 0.048);
		for (const [n, digit] of [...digits].entries()) {
			slot(x0 + n * 0.048, 0.785, 0.045, 0.175);
			says(digit, x0 + n * 0.048 + 0.0225, 0.873, 0.2, 0.042, PALE);
		}
	}
	says("TIME - OUT", 0.5, 0.925, 0.075, 0.2);
	paintDialClock(ctx, w, h, live, own);
};

// THE TIME OF DAY over it, a watchmaker's name round the clock. An evening's
// game: tipped off at eight, some eleven minutes of the evening to every four of
// the game's, a quarter of an hour at the half.
const PERIOD_MINUTES = 12;
const TIP_OFF = 8 * 60;
export const timeOfNight = (live: JumboLive | undefined): number => {
	const period = live?.period ?? "";
	const n = Number(/\d+/.exec(period)?.[0] ?? 1);
	const over = period.includes("OT")
		? 4 * PERIOD_MINUTES + (n - 1) * 5 + (5 - minutesLeft(live?.clock ?? ""))
		: n * PERIOD_MINUTES - minutesLeft(live?.clock ?? "");
	return live?.clock
		? Math.floor(
				TIP_OFF + Math.max(0, over) * 2.75 + (period && n > 2 ? 15 : 0),
			)
		: TIP_OFF;
};
export const paintDialWatch = (
	ctx: PicPen,
	w: number,
	h: number,
	maker: ArenaAd | undefined,
	minutes: number,
) => {
	const [x, y, r] = [w / 2, h / 2, Math.min(w, h) / 2];
	ctx.fillStyle = PANEL;
	ctx.fillRect(0, 0, w, h);
	disc(ctx, x, y, r, WHITE);
	disc(ctx, x, y, r * 0.93, PANEL);
	disc(ctx, x, y, r * 0.59, PALE);
	const round = (
		text: string,
		from: number,
		to: number,
		up: boolean,
		tall: number,
	) => {
		const signs = [...text];
		for (const [i, c] of signs.entries()) {
			const a =
				signs.length < 2 ? 0 : from + ((to - from) * i) / (signs.length - 1);
			ctx.save();
			ctx.translate(x, y);
			ctx.rotate(a);
			fitText(ctx, c, 0, (up ? -1 : 1) * r * 0.76, r * tall, r * 0.24, WHITE, {
				face: "condensed",
			});
			ctx.restore();
		}
	};
	// (As much of the way round as its letters take.)
	const name = maker?.text.toUpperCase() ?? "";
	const what = maker?.sub?.toUpperCase() ?? "";
	const half = Math.min(1.35, name.length * 0.135);
	round(name, -half, half, true, 0.3);
	const under = Math.min(1.05, what.length * 0.1);
	round(what, under, -under, false, 0.24);
	for (let n = 1; n <= 12; n++) {
		const a = (n / 12) * 2 * Math.PI;
		fitText(
			ctx,
			String(n),
			x + Math.sin(a) * r * 0.47,
			y - Math.cos(a) * r * 0.47,
			r * 0.13,
			r * 0.16,
			"#3c3a35",
			{ face: "condensed" },
		);
	}
	hand(ctx, x, y, r * 0.36, r * 0.04, minutes / (12 * 60));
	hand(ctx, x, y, r * 0.54, r * 0.03, (minutes % 60) / 60);
	disc(ctx, x, y, r * 0.05, HAND);
};

// ---- of lamps on a red face ----------------------------------------------------

// Chicago Stadium's of 1975 to about 1984, off game film of 1975 and 1982 (and
// a drawing of it): a red face narrowing down, white strips with bulbs up its
// edges, the scores either side of the period, a pale strip by each for the
// bonus, PENALTY down the middle, the fouls either side of theirs - and the clock
// on a black box of its own under it. (Shares of its width and height; its foot's
// half width of the whole's.)
const RED = "#741711";
const UNLIT = "#3d0d0a";
const STRIP = "#e6e3d8";
const KEY_FOOT = 5.9 / 16;
const KEY_TEAMS = [0.183, 0.81] as const;
const KEY_BONUS = [0.344, 0.665] as const;
const KEY_FOULS = [0.235, 0.745] as const;
const KEY_ROWS = [0.355, 0.47, 0.575, 0.69, 0.795];

// Letters one under another.
const down = (
	ctx: PicPen,
	text: string,
	x: number,
	y0: number,
	y1: number,
	tall: number,
	wide: number,
	color: string,
) => {
	const signs = [...text];
	for (const [i, c] of signs.entries()) {
		fitText(
			ctx,
			c,
			x,
			y0 + ((i + 0.5) / signs.length) * (y1 - y0),
			tall,
			wide,
			color,
			{ face: "grotesque" },
		);
	}
};
const lamps = (
	ctx: PicPen,
	value: number | string | undefined,
	x: number,
	y: number,
	tall: number,
	color = BULB,
) => {
	drawBulbs(ctx, String(value ?? ""), x, y, tall, color);
};
export const paintKeyFace = (
	ctx: PicPen,
	w: number,
	h: number,
	live: JumboLive | undefined,
) => {
	ctx.fillStyle = RED;
	ctx.fillRect(0, 0, w, h);
	const strip = 0.03 * w;
	const foot = (0.5 - KEY_FOOT) * w;
	for (const side of [-1, 1]) {
		const x = (from: number) => w / 2 + side * (w / 2 - from);
		ctx.fillStyle = STRIP;
		ctx.beginPath();
		ctx.moveTo(x(0), 0);
		ctx.lineTo(x(strip), 0);
		ctx.lineTo(x(foot + strip), h);
		ctx.lineTo(x(foot), h);
		ctx.fill();
		for (let i = 0; i < 10; i++) {
			const k = (i + 0.6) / 10;
			disc(ctx, x(foot * k + strip / 2), k * h, strip * 0.24, "#2a2522");
		}
	}
	for (const [i, x] of KEY_TEAMS.entries()) {
		fitText(
			ctx,
			i === 0 ? "VISITOR" : "HOME",
			x * w,
			0.07 * h,
			0.082 * h,
			0.2 * w,
			WHITE,
			{
				face: "grotesque",
			},
		);
		lamps(ctx, live?.score?.[i as 0 | 1], x * w, 0.13 * h, 0.125 * h);
	}
	// (PERIOD over its digit on a bow.)
	const word = [..."PERIOD"];
	for (const [i, c] of word.entries()) {
		const a = ((i - (word.length - 1) / 2) / word.length) * 1.25;
		const r = 0.15 * w;
		ctx.save();
		ctx.translate(0.5 * w + Math.sin(a) * r, 0.055 * h + (1 - Math.cos(a)) * r);
		ctx.rotate(a);
		fitText(ctx, c, 0, 0, 0.07 * h, 0.027 * w, WHITE, { face: "grotesque" });
		ctx.restore();
	}
	lamps(ctx, /\d/.exec(live?.period ?? "")?.[0], 0.5 * w, 0.135 * h, 0.125 * h);
	for (const [i, x] of KEY_BONUS.entries()) {
		ctx.fillStyle = live?.bonus?.[i as 0 | 1] ? "#fff6d8" : "#a9a69c";
		ctx.fillRect((x - 0.026) * w, 0.03 * h, 0.052 * w, 0.24 * h);
		down(
			ctx,
			"BONUS",
			x * w,
			0.035 * h,
			0.265 * h,
			0.05 * h,
			0.04 * w,
			"#2f5a3a",
		);
	}
	ctx.fillStyle = STRIP;
	ctx.fillRect(0.47 * w, 0.305 * h, 0.06 * w, 0.535 * h);
	down(
		ctx,
		"PENALTY",
		0.5 * w,
		0.315 * h,
		0.83 * h,
		0.062 * h,
		0.045 * w,
		"#46433d",
	);
	// (Nobody in the box: its lamps out.)
	for (const y of KEY_ROWS) {
		for (const x of [0.2, 0.34, 0.63, 0.77]) {
			const small = x === 0.2 || x === 0.63;
			lamps(ctx, small ? "88" : "8:88", x * w, y * h, 0.075 * h, UNLIT);
		}
	}
	ctx.fillStyle = STRIP;
	ctx.fillRect(0.375 * w, 0.885 * h, 0.25 * w, 0.075 * h);
	fitText(
		ctx,
		"TEAM FOULS",
		0.5 * w,
		0.923 * h,
		0.062 * h,
		0.225 * w,
		"#46433d",
		{
			face: "grotesque",
		},
	);
	for (const [i, x] of KEY_FOULS.entries()) {
		lamps(ctx, live?.fouls?.[i as 0 | 1], x * w, 0.885 * h, 0.075 * h);
	}
};
const KEY_CLOCK = { x: 0.16, y: 0.29, w: 0.68, h: 0.6 };
const keyClockBox = (w: number, h: number): PicBox => [
	Math.round(KEY_CLOCK.x * w),
	Math.round(KEY_CLOCK.y * h),
	Math.round(KEY_CLOCK.w * w),
	Math.round(KEY_CLOCK.h * h),
];
const paintKeyClockLamps = (
	ctx: PicPen,
	w: number,
	h: number,
	live: JumboLive | undefined,
) => {
	const [x, y, bw, bh] = keyClockBox(w, h);
	cutPaint(ctx, { x, y, w: bw, h: bh }, (ctx) => {
		ctx.fillStyle = BLACK;
		ctx.fillRect(x, y, bw, bh);
		const { text } = gameCells(live?.clock ?? "");
		lamps(ctx, text.trim(), x + bw / 2, y, bh, "#ffd98a");
	});
};
export const paintKeyClock = (
	ctx: PicPen,
	w: number,
	h: number,
	live: JumboLive | undefined,
) => {
	ctx.fillStyle = BLACK;
	ctx.fillRect(0, 0, w, h);
	ctx.fillStyle = STRIP;
	ctx.fillRect(0.31 * w, 0.03 * h, 0.38 * w, 0.21 * h);
	fitText(ctx, "TIME OUTS", 0.5 * w, 0.135 * h, 0.17 * h, 0.33 * w, "#46433d", {
		face: "grotesque",
	});
	for (const side of [-1, 1]) {
		for (let i = 0; i < 4; i++) {
			disc(
				ctx,
				(0.5 + side * (0.24 + i * 0.05)) * w,
				0.135 * h,
				0.04 * h,
				UNLIT,
			);
		}
	}
	paintKeyClockLamps(ctx, w, h, live);
};
// The three panels over it, each in a white frame: the team's own mark, a
// sponsor's sign, and the hockey team's (plain red here: whose, a league of its
// own would say).
export const paintKeyOver = (
	ctx: PicPen,
	w: number,
	h: number,
	logo: PicCanvas | undefined,
	over: ArenaAd | undefined,
) => {
	ctx.fillStyle = BLACK;
	ctx.fillRect(0, 0, w, h);
	const line = 0.018 * w;
	for (const [i, [x0, x1]] of (
		[
			[0, 0.186],
			[0.189, 0.811],
			[0.814, 1],
		] as const
	).entries()) {
		ctx.fillStyle = WHITE;
		ctx.fillRect(x0 * w, 0, (x1 - x0) * w, h);
		const box = [
			x0 * w + line,
			line,
			(x1 - x0) * w - 2 * line,
			h - 2 * line,
		] as const;
		if (i === 1 && over) {
			paintAd(ctx, ...box, over);
			continue;
		}
		ctx.fillStyle = RED;
		ctx.fillRect(...box);
		if (i === 0 && logo) {
			drawLogo(
				ctx,
				logo,
				box[0] + box[2] / 2,
				h / 2,
				Math.min(box[2], box[3]) * 0.9,
			);
		}
	}
};

// ---- of colored lamps ----------------------------------------------------------

// Its last, to 1994 (photos of the late 1980s): each side's name, score and five
// men down one edge of the face, the clock between them, and under it a sheet of
// red, white and yellow lamps that shows a picture or says something. (Shares of
// its width and height.)
const WARM = "#ffdca6";
const ROW_RED = "#ff5638";
const SMALL = "#c9d84a";
const SHEET = { x: 0.248, y: 0.2, w: 0.504, h: 0.775 };
const COLUMNS = [0.118, 0.882] as const;
// (The home side on the left, there.)
const SIDES = [1, 0] as const;
const DOT = 11;
const MATRIX_CLOCK = { x: 0.47, y: 0.035, w: 0.16, h: 0.12 };
const matrixClockBox = (w: number, h: number): PicBox => [
	Math.round(MATRIX_CLOCK.x * w),
	Math.round(MATRIX_CLOCK.y * h),
	Math.round(MATRIX_CLOCK.w * w),
	Math.round(MATRIX_CLOCK.h * h),
];
const paintMatrixClock = (
	ctx: PicPen,
	w: number,
	h: number,
	live: JumboLive | undefined,
) => {
	const [x, y, bw, bh] = matrixClockBox(w, h);
	cutPaint(ctx, { x, y, w: bw, h: bh }, (ctx) => {
		ctx.fillStyle = BLACK;
		ctx.fillRect(x, y, bw, bh);
		const { text } = gameCells(live?.clock ?? "");
		lamps(ctx, text.trim(), x + bw / 2, y + bh * 0.06, bh * 0.88, WARM);
	});
};
// A picture on a sheet of lamps: painted a pixel to a lamp, then as big as it is
// with the dark between them.
export const onLamps = (
	ctx: PicPen,
	[x, y, w, h]: PicBox,
	paint: (g: PicPen, cols: number, rows: number) => void,
	dot = DOT,
) => {
	const [cols, rows] = [Math.floor(w / dot), Math.floor(h / dot)];
	const small = makeCanvas(cols, rows);
	const g = pen2d(small);
	if (!g) {
		return;
	}
	g.fillStyle = BLACK;
	g.fillRect(0, 0, cols, rows);
	paint(g, cols, rows);
	ctx.save();
	ctx.imageSmoothingEnabled = false;
	ctx.drawImage(small, x, y, cols * dot, rows * dot);
	ctx.restore();
	ctx.fillStyle = "#08090ccc";
	const line = (3 * dot) / DOT;
	for (let i = 0; i <= cols; i++) {
		ctx.fillRect(x + i * dot - line / 2, y, line, rows * dot);
	}
	for (let i = 0; i <= rows; i++) {
		ctx.fillRect(x, y + i * dot - line / 2, cols * dot, line);
	}
};
// What it says between pictures: WELCOME TO THE and the building's name, a word
// or two to a line.
const welcome = (name: string): string[] => {
	const lines = ["WELCOME", "TO THE"];
	for (const word of name.replace(/^THE /, "").split(/\s+/)) {
		const last = lines.at(-1)!;
		if (lines.length > 2 && `${last} ${word}`.length <= 9) {
			lines[lines.length - 1] = `${last} ${word}`;
		} else {
			lines.push(word);
		}
	}
	return lines.slice(0, 5);
};
export const paintMatrixFace = (
	ctx: PicPen,
	w: number,
	h: number,
	teams: Pick<JumboTeams, "home" | "away" | "host" | "logos">,
	logo: PicCanvas | undefined,
	live: JumboLive | undefined,
) => {
	ctx.fillStyle = BLACK;
	ctx.fillRect(0, 0, w, h);
	const says = (
		text: string,
		x: number,
		y: number,
		tall: number,
		wide: number,
		color: string,
	) =>
		fitText(ctx, text, x * w, y * h, tall * h, wide * w, color, {
			face: "condensed",
		});
	for (const [i, x] of COLUMNS.entries()) {
		const k = SIDES[i]!;
		const team = i === 0 ? teams.home : teams.away;
		says(
			(
				team?.name ??
				team?.region ??
				(i === 0 ? "HOME" : "GUEST")
			).toUpperCase(),
			x,
			0.075,
			0.115,
			0.2,
			WARM,
		);
		lamps(ctx, live?.score?.[k], x * w, 0.15 * h, 0.105 * h, WARM);
		if (live?.bonus?.[k]) {
			down(
				ctx,
				"BONUS",
				(x + (i === 0 ? -0.095 : 0.095)) * w,
				0.14 * h,
				0.27 * h,
				0.034 * h,
				0.02 * w,
				ROW_RED,
			);
		}
		const cells = [-0.068, 0.002, 0.066] as const;
		for (const [n, word] of ["PLR", "F", "PTS"].entries()) {
			says(word, x + cells[n]!, 0.345, 0.095, 0.075, WARM);
		}
		for (const [n, man] of (live?.men?.[k] ?? []).entries()) {
			const y = (0.4 + n * 0.0845) * h;
			for (const [c, value] of [man.no, man.pf, man.pts].entries()) {
				lamps(ctx, value, (x + cells[c]!) * w, y, 0.066 * h, ROW_RED);
			}
		}
		const s = i === 0 ? -1 : 1;
		lamps(
			ctx,
			live?.fouls?.[k],
			(x + s * 0.07) * w,
			0.865 * h,
			0.085 * h,
			WARM,
		);
		says("TEAM FOULS", x - s * 0.022, 0.9, 0.05, 0.115, SMALL);
	}
	// (A lit pane by the clock: whose, not known.)
	ctx.fillStyle = "#b9cbe0";
	ctx.fillRect(0.262 * w, 0.045 * h, 0.185 * w, 0.105 * h);
	says("PERIOD", 0.672, 0.085, 0.05, 0.06, SMALL);
	lamps(
		ctx,
		/\d/.exec(live?.period ?? "")?.[0],
		0.73 * w,
		0.04 * h,
		0.105 * h,
		WARM,
	);
	const sheet: PicBox = [SHEET.x * w, SHEET.y * h, SHEET.w * w, SHEET.h * h];
	onLamps(ctx, sheet, (g, cols, rows) => {
		if (logo) {
			drawLogo(g, logo, cols / 2, rows / 2, Math.min(rows, cols) * 0.96);
			return;
		}
		const lines = welcome(arenaSign(teams.host ?? teams.home));
		for (const [i, line] of lines.entries()) {
			fitText(
				g,
				line,
				cols / 2,
				((i + 0.5) / lines.length) * rows,
				(rows / lines.length) * 1.05,
				cols * 0.96,
				"#ffb9a4",
				{ face: "grotesque" },
			);
		}
	});
	paintMatrixClock(ctx, w, h, live);
};
// The little ones along a balcony at one end: the two sides' names and scores
// round the period; the clock.
export const paintMatrixScore = (
	ctx: PicPen,
	w: number,
	h: number,
	teams: Pick<JumboTeams, "home" | "away">,
	live: JumboLive | undefined,
) => {
	ctx.fillStyle = BLACK;
	ctx.fillRect(0, 0, w, h);
	for (const [i, x] of [0.23, 0.77].entries()) {
		const team = i === 0 ? teams.home : teams.away;
		fitText(
			ctx,
			(
				team?.name ??
				team?.region ??
				(i === 0 ? "HOME" : "GUEST")
			).toUpperCase(),
			x * w,
			0.23 * h,
			0.36 * h,
			0.42 * w,
			WARM,
			{ face: "condensed" },
		);
		lamps(ctx, live?.score?.[SIDES[i]!], x * w, 0.48 * h, 0.4 * h, WARM);
	}
	lamps(
		ctx,
		/\d/.exec(live?.period ?? "")?.[0],
		0.5 * w,
		0.5 * h,
		0.36 * h,
		ROW_RED,
	);
};

// ---- which of them a region is ---------------------------------------------------

const CLOCKED = {
	lampFace: [paintLampFace, lampClockBox, paintLampClock],
	dialFace: [paintDialFace, dialClockBox, paintDialClock],
	timerFace: [
		(ctx, w, h, live) => paintDialFace(ctx, w, h, live, DIAL_PAINT.timer),
		dialClockBox,
		(ctx, w, h, live) => paintDialClock(ctx, w, h, live, DIAL_PAINT.timer),
	],
	keyClock: [paintKeyClock, keyClockBox, paintKeyClockLamps],
} satisfies Record<
	string,
	[LivePaint, (w: number, h: number) => PicBox, LivePaint]
>;
type LivePaint = (
	ctx: PicPen,
	w: number,
	h: number,
	live: JumboLive | undefined,
) => void;

export const signPic = (name: string, ad: ArenaAd | undefined): BoardPic => ({
	key: `${name}|${ad?.text ?? ""}|${!!ad?.picture}`,
	paint: (ctx, w, h) => {
		if (ad) {
			paintAd(ctx, 0, 0, w, h, ad);
		} else {
			ctx.fillStyle = "#111215";
			ctx.fillRect(0, 0, w, h);
		}
	},
});

// What a region of an old building's board shows now (see jumbotron.ts
// boardPicture), or nothing: not one of theirs. `alt`: the break's turn for the
// other thing a sheet of lamps shows.
export const oldBoardPicture = (
	name: string,
	teams: JumboTeams,
	logo: PicCanvas | undefined,
	alt: boolean,
	live: JumboLive | undefined,
): BoardPic | undefined => {
	const { painted } = teams;
	const scores = `${live?.score?.join("-") ?? ""}|${live?.period}`;
	const fouls = `${live?.fouls?.join("-") ?? ""}|${live?.bonus?.join() ?? ""}`;
	switch (name) {
		case "lampFace":
		case "dialFace":
		case "timerFace":
		case "keyClock": {
			const [paint, box, clock] = CLOCKED[name];
			return {
				key: `${name}|${live ? `${scores}|${live.clock}` : ""}`,
				paint: (ctx, w, h) => paint(ctx, w, h, live),
				...(live
					? {
							clock: {
								still: `${name}|${name === "keyClock" ? "" : scores}`,
								box,
								paint: (ctx, w, h) => clock(ctx, w, h, live),
							},
						}
					: {}),
			};
		}
		case "keyFace":
			return {
				key: `${name}|${scores}|${fouls}`,
				paint: (ctx, w, h) => paintKeyFace(ctx, w, h, live),
			};
		case "keyOver":
			return {
				key: `${name}|${!!logo}|${painted?.overs[0]?.text ?? ""}|${!!painted?.overs[0]?.picture}`,
				paint: (ctx, w, h) => paintKeyOver(ctx, w, h, logo, painted?.overs[0]),
			};
		case "matrixFace": {
			const shown = alt ? undefined : logo;
			const men = live?.men
				?.flat()
				.map((m) => `${m.no}.${m.pf}.${m.pts}`)
				.join();
			const still = `${name}|${scores}|${fouls}|${men ?? ""}|${!!shown}`;
			return {
				key: `${still}|${live?.clock ?? ""}`,
				paint: (ctx, w, h) => paintMatrixFace(ctx, w, h, teams, shown, live),
				...(live
					? {
							clock: {
								still,
								box: matrixClockBox,
								paint: (ctx, w, h) => paintMatrixClock(ctx, w, h, live),
							},
						}
					: {}),
			};
		}
		case "matrixScore":
			return {
				key: `${name}|${scores}`,
				paint: (ctx, w, h) => paintMatrixScore(ctx, w, h, teams, live),
			};
		case "matrixTime": {
			const { text } = gameCells(live?.clock ?? "");
			return {
				key: `${name}|${text}`,
				paint: (ctx, w, h) => {
					ctx.fillStyle = BLACK;
					ctx.fillRect(0, 0, w, h);
					lamps(ctx, text.trim(), w / 2, 0.22 * h, 0.56 * h, WARM);
				},
			};
		}
		// (Lit from behind, white: whose they were no picture of them says.)
		case "matrixPane":
			return {
				key: name,
				paint: (ctx, w, h) => {
					ctx.fillStyle = "#dfe6ef";
					ctx.fillRect(0, 0, w, h);
				},
			};
		// (The sign on the gate at that end, letters on gold; plain with none.)
		case "matrixGate": {
			const ad = painted?.overs[2];
			return ad
				? signPic(name, ad)
				: {
						key: name,
						paint: (ctx, w, h) => {
							ctx.fillStyle = "#b58a2a";
							ctx.fillRect(0, 0, w, h);
						},
					};
		}
		case "dialWatch":
		case "timerWatch": {
			const minutes = timeOfNight(live);
			return {
				key: `${name}|${minutes}`,
				paint: (ctx, w, h) =>
					paintDialWatch(ctx, w, h, painted?.watch, minutes),
			};
		}
		case "signOver":
		case "matrixOverA":
			return signPic(name, painted?.overs[0]);
		case "matrixOverB":
			return signPic(name, painted?.overs[1]);
		case "signUnder":
		case "matrixUnderA":
			return signPic(name, painted?.unders[0]);
		case "matrixUnderB":
			return signPic(name, painted?.unders[1]);
		default:
			return archBoardPicture(name, teams, logo, alt, live);
	}
};
