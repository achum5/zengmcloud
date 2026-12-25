import type { BoardFace } from "./boardArt.ts";
import type { ArenaAd } from "./arenaAds.ts";
import type { PicPen } from "./canvases.ts";
import { cutPaint } from "./cut.ts";
import { fitText, type JumboLive, type PicBox } from "./jumbotron.ts";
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
) => {
	const [x0, y0, size] = dialClockBox(w, h);
	const [x, y, r] = [x0 + size / 2, y0 + size / 2, DIAL.r * w];
	cutPaint(ctx, { x: x0, y: y0, w: size, h: size }, (ctx) => {
		ctx.fillStyle = PANEL;
		ctx.fillRect(x0, y0, size, size);
		disc(ctx, x, y, r, WHITE);
		disc(ctx, x, y, r * 0.95, PALE);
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
) => {
	const edge = 0.013 * w;
	ctx.fillStyle = WHITE;
	ctx.fillRect(0, 0, w, h);
	ctx.fillStyle = PANEL;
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
		disc(ctx, dx, dy, r, PALE);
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
		says("SCORE", ax - s * 0.006, 0.826, 0.07, 0.09, PANEL);
		says(team, ax, 0.915, 0.09, 0.125);
		const digits = String(live?.score?.[i] ?? "").padStart(3, " ");
		const x0 = x + (i === 0 ? 0.02 : -0.02 - 3 * 0.048);
		for (const [n, digit] of [...digits].entries()) {
			slot(x0 + n * 0.048, 0.785, 0.045, 0.175);
			says(digit, x0 + n * 0.048 + 0.0225, 0.873, 0.2, 0.042, PALE);
		}
	}
	says("TIME - OUT", 0.5, 0.925, 0.075, 0.2);
	paintDialClock(ctx, w, h, live);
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
