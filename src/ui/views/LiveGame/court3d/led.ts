import type { PicPen } from "./canvases.ts";
import { shade } from "./figure.ts";

// THE DIGITS OF AN OLD CLOCK OR SCOREBOARD, lit one bar at a time.

// Seven-segment digits, lit (and every segment of an 8 faintly under them).
const SEGMENTS: Record<string, string> = {
	"0": "abcdef",
	"1": "bc",
	"2": "abged",
	"3": "abgcd",
	"4": "fgbc",
	"5": "afgcd",
	"6": "afgedc",
	"7": "abc",
	"8": "abcdefg",
	"9": "abcdfg",
};
export const drawLed = (
	ctx: PicPen,
	// What is lit, and the cells it is lit in (each an 8, or a : or .).
	text: string,
	cells: string,
	cx: number,
	top: number,
	h: number,
	color: string,
) => {
	const w = h * 0.52;
	const t = Math.max(1.5, h * 0.14);
	const gap = h * 0.2;
	const sep = h * 0.24;
	const widthOf = (c: string) => (c === ":" || c === "." ? sep : w + gap);
	let x = cx - ([...cells].reduce((a, c) => a + widthOf(c), 0) - gap) / 2;
	const segment = (s: string) => {
		const half = h / 2;
		const [sx, sy, sw, sh] =
			s === "a"
				? [x + t * 0.6, top, w - t * 1.2, t]
				: s === "b"
					? [x + w - t, top + t * 0.6, t, half - t * 0.9]
					: s === "c"
						? [x + w - t, top + half + t * 0.3, t, half - t * 0.9]
						: s === "d"
							? [x + t * 0.6, top + h - t, w - t * 1.2, t]
							: s === "e"
								? [x, top + half + t * 0.3, t, half - t * 0.9]
								: s === "f"
									? [x, top + t * 0.6, t, half - t * 0.9]
									: [x + t * 0.6, top + half - t / 2, w - t * 1.2, t];
		ctx.fillRect(sx, sy, sw, sh);
	};
	for (let i = 0; i < cells.length; i++) {
		const cell = cells[i]!;
		const ch = text[i] ?? " ";
		if (cell === ":" || cell === ".") {
			const dots = cell === ":" ? [0.3, 0.7] : [0.92];
			for (const lit of [false, true]) {
				if (lit && ch !== cell) {
					continue;
				}
				ctx.fillStyle = lit ? color : shade(color, -0.86);
				for (const d of dots) {
					ctx.fillRect(x + (sep - t) / 2 - gap / 2, top + d * h - t / 2, t, t);
				}
			}
			x += sep;
			continue;
		}
		ctx.fillStyle = shade(color, -0.86);
		for (const s of SEGMENTS["8"]!) {
			segment(s);
		}
		ctx.fillStyle = color;
		for (const s of SEGMENTS[ch] ?? "") {
			segment(s);
		}
		x += w + gap;
	}
};

// The game clock as the clock shows it - 5:57 in four cells round its
// colon, 45.3 in three round a point - and nothing (just the unlit
// segments) for anything else (FINAL, HALF).
export const gameCells = (clock: string): { text: string; cells: string } => {
	const mm = /^(\d{1,2}):(\d\d)$/.exec(clock);
	if (mm) {
		return { text: `${mm[1]!.padStart(2, " ")}:${mm[2]}`, cells: "88:88" };
	}
	const ss = /^(\d{1,2})\.(\d)$/.exec(clock);
	if (ss) {
		return { text: `${ss[1]!.padStart(2, " ")}.${ss[2]}`, cells: "88.8" };
	}
	return { text: "", cells: "88:88" };
};
