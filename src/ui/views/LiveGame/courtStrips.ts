import {
	COACHING_BOX,
	COLLEGE_MARKS,
	type CourtMarks,
	PRO_MARKS,
} from "../../../common/courtMarks.ts";
import type { CourtLinePart } from "../../../common/courtInks.ts";
import { COURT_H, COURT_W, RIM_INSET } from "./courtSpots.ts";

// THE LINES ON THE FLOOR, each a strip of paint and which of the court's
// lines it is one of (see courtInks.ts): the page's court and the 3D one
// (see court3d/courtLines.ts) both drawn from these.

// Two inches of paint.
export const LINE_W = 2 / 12;
const LANE_LEN = 19;
const MID = COURT_H / 2;

type Pt = { x: number; y: number };
export type Strip = {
	part: CourtLinePart;
	pts: Pt[];
	closed: boolean;
	// Through center court, where the logo lies over it: half court and the
	// center circle.
	mid?: true;
};

const arc = (
	cx: number,
	cy: number,
	r: number,
	from: number,
	to: number,
	stepDeg = 2,
): Pt[] => {
	const n = Math.max(
		2,
		Math.ceil(Math.abs(to - from) / ((stepDeg * Math.PI) / 180)),
	);
	const out: Pt[] = [];
	for (let i = 0; i <= n; i++) {
		const a = from + ((to - from) * i) / n;
		out.push({ x: cx + Math.cos(a) * r, y: cy + Math.sin(a) * r });
	}
	return out;
};

// One end's markings, for the end whose baseline is at x = 0: a pro floor's
// or a college one's (see courtMarks.ts).
const halfStrips = (marks: CourtMarks): Strip[] => {
	const THREE_R = marks.arc;
	const CORNER_DIST = marks.corner;
	const out: Strip[] = [];
	const top = MID - marks.laneHalf;
	const bottom = MID + marks.laneHalf;
	out.push(
		// The lane.
		{
			part: "lane",
			pts: [
				{ x: 0, y: top },
				{ x: LANE_LEN, y: top },
				{ x: LANE_LEN, y: bottom },
				{ x: 0, y: bottom },
			],
			closed: false,
		},
		// The free-throw circle: solid outside the lane, dashed inside it.
		{
			part: "circle",
			pts: arc(LANE_LEN, MID, 6, -Math.PI / 2, Math.PI / 2),
			closed: false,
		},
	);
	const dashes = 9;
	for (let i = 0; i < dashes; i++) {
		const a0 = Math.PI / 2 + (Math.PI * (i + 0.2)) / dashes;
		const a1 = Math.PI / 2 + (Math.PI * (i + 0.8)) / dashes;
		out.push({
			part: "key",
			pts: arc(LANE_LEN, MID, 6, a0, a1, 4),
			closed: false,
		});
	}
	// The sides of the old 12 ft lane, inside a pro one, up to the circle: on
	// a floor that has them.
	if (!marks.college) {
		for (const y of [MID - 6, MID + 6]) {
			out.push({
				part: "inner",
				pts: [
					{ x: 0, y },
					{ x: LANE_LEN, y },
				],
				closed: false,
			});
		}
	}
	// The restricted area: four feet round the basket, straight back to the
	// face of the backboard.
	out.push({
		part: "key",
		pts: [
			{ x: 4, y: MID - 4 },
			...arc(RIM_INSET, MID, 4, -Math.PI / 2, Math.PI / 2),
			{ x: 4, y: MID + 4 },
		],
		closed: false,
	});
	// The three-point line: the corners, then the arc.
	const cornerAngle = Math.asin(CORNER_DIST / THREE_R);
	out.push({
		part: "arc",
		pts: [
			{ x: 0, y: MID - CORNER_DIST },
			...arc(RIM_INSET, MID, THREE_R, -cornerAngle, cornerAngle, 1.5),
			{ x: 0, y: MID + CORNER_DIST },
		],
		closed: false,
	});
	// Lane space marks: the block, then a tick every three feet up the lane.
	for (const [y, out1] of [
		[top, -1],
		[bottom, 1],
	] as const) {
		for (const d of [7, 8, 11, 14, 17]) {
			out.push({
				part: "lane",
				pts: [
					{ x: d, y },
					{ x: d, y: y + out1 * 0.6 },
				],
				closed: false,
			});
		}
	}
	// The hash marks on each sideline, 28 feet up the floor.
	for (const [y0, y1] of [
		[0, 3],
		[COURT_H, COURT_H - 3],
	] as const) {
		out.push({
			part: "edge",
			pts: [
				{ x: 28, y: y0 },
				{ x: 28, y: y1 },
			],
			closed: false,
		});
	}
	// A college floor's coaching box line, 38 feet up, out past the sideline
	// on the benches' side.
	if (marks.college) {
		out.push({
			part: "edge",
			pts: [
				{ x: COACHING_BOX, y: 0 },
				{ x: COACHING_BOX, y: -2 },
			],
			closed: false,
		});
	}
	return out;
};

const mirror = (s: Strip): Strip => ({
	...s,
	pts: s.pts.map((p) => ({ x: COURT_W - p.x, y: p.y })),
});

const stripsOf = (marks: CourtMarks): Strip[] => {
	const half = halfStrips(marks);
	return [
		// The boundary and the half-court line.
		{
			part: "edge",
			pts: [
				{ x: 0, y: 0 },
				{ x: COURT_W, y: 0 },
				{ x: COURT_W, y: COURT_H },
				{ x: 0, y: COURT_H },
			],
			closed: true,
		},
		{
			part: "edge",
			pts: [
				{ x: COURT_W / 2, y: 0 },
				{ x: COURT_W / 2, y: COURT_H },
			],
			mid: true,
			closed: false,
		},
		// The center circle.
		{
			part: "center",
			pts: arc(COURT_W / 2, MID, 6, 0, Math.PI * 2).slice(0, -1),
			mid: true,
			closed: true,
		},
		...half,
		...half.map(mirror),
	];
};

// A pro floor's lines, and a college floor's - each once one is wanted.
const strips: Partial<Record<"pro" | "college", Strip[]>> = {};
export const courtStrips = (college: boolean): readonly Strip[] =>
	(strips[college ? "college" : "pro"] ??= stripsOf(
		college ? COLLEGE_MARKS : PRO_MARKS,
	));

// THE LINES THROUGH CENTER COURT, less what lies over them: a floor's logo is
// painted on top of its lines, and they stop at its edge. What is left of
// each, in pieces - none of them a scrap showing between two letters.
const STEP = 0.2;
const SCRAP = 1.2;
export const midStripsClear = (
	covered: (x: number, y: number) => boolean,
): Strip[] => {
	const out: Strip[] = [];
	for (const strip of courtStrips(false)) {
		if (!strip.mid) {
			continue;
		}
		const pts: Pt[] = [];
		const around = strip.closed ? [...strip.pts, strip.pts[0]!] : strip.pts;
		for (let i = 1; i < around.length; i++) {
			const a = around[i - 1]!;
			const b = around[i]!;
			const n = Math.ceil(Math.hypot(b.x - a.x, b.y - a.y) / STEP);
			for (let j = 0; j < n; j++) {
				pts.push({
					x: a.x + ((b.x - a.x) * j) / n,
					y: a.y + ((b.y - a.y) * j) / n,
				});
			}
		}
		pts.push(around.at(-1)!);
		const under = pts.map((q) => covered(q.x, q.y));
		if (!under.includes(true)) {
			out.push(strip);
			continue;
		}
		// (A circle: from a point under the logo, so no piece is cut where its
		// points begin.)
		const from = strip.closed ? under.indexOf(true) : 0;
		let run: Pt[] = [];
		const end = () => {
			if ((run.length - 1) * STEP >= SCRAP) {
				// (Its ends, and a line's bends: a straight one needs no more.)
				out.push({
					part: strip.part,
					pts: strip.closed ? run : [run[0]!, run.at(-1)!],
					closed: false,
				});
			}
			run = [];
		};
		for (let i = 0; i < pts.length; i++) {
			const k = (from + i) % pts.length;
			if (under[k]) {
				end();
			} else {
				run.push(pts[k]!);
			}
		}
		end();
	}
	return out;
};
