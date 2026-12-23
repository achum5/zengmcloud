import type { Bowl } from "./bowlData.ts";
import type { Camera } from "./camera.ts";
import { SEAT } from "./courtsidePeople.ts";
import { COURT_H, COURT_W } from "./geometry.ts";

// THE FRONT ROWS OF THE NEAR SIDE, IN FRONT OF THE CAMERA. A broadcast's
// camera is up in the near side's stands, looking out over the rows below it:
// those are left out of the building behind the court (see bowlGl.ts
// nearShown), so past the seats on the floor there was nothing at the foot of
// the picture but the dark. So the rows from the front of the stands back are
// drawn after the floor, in front of it - as many of them as he can look out
// over - with whoever has a ticket there in them, solid as those courtside in
// front of them are (see nearRowPeople.ts).

export type NearRow = {
	// How far back from the front of the stands its seats are (feet), how
	// high their pans are.
	back: number;
	z: number;
};

// A row's seats are no further apart, front to back, than this (feet); the
// next one no further back or up from it than these (a walk across between two
// of them no wider) - or it is the next deck.
const SAME_ROW = 0.5;
const NEXT_BACK = 6;
export const NEXT_UP = 3;
// A row is most of the way along the side: a few seats of a box between two
// of them (under this much of the longest one's) are none of their own.
const A_ROW = 0.2;
// No more of them than this.
const MOST_ROWS = 12;
// A row's floor ends this much of the way on to the next one's seats.
const FLOOR_ENDS = 0.3;

// How far back something is from the front of the near side's stands: a
// straight front, rounded at the corners - or an oval's (sideRound: see
// bowl.py OVAL), a slow arc between its two ends' quicker ones.
const backOf = (a: Bowl["anchors"], x: number, y: number) => {
	if (a.sideRound > 0) {
		const mid = (a.x0 + a.x1) / 2;
		const across = Math.abs(x - mid);
		const end = a.x1 - a.corner - mid;
		const from = a.y1 - a.sideRound;
		return across * (COURT_H / 2 - from) < (y - from) * end
			? Math.hypot(across, y - from) - a.sideRound
			: Math.hypot(across - end, y - COURT_H / 2) - a.corner;
	}
	const over = Math.max(a.x0 + a.corner - x, x - (a.x1 - a.corner), 0);
	return over === 0
		? y - a.y1
		: Math.hypot(over, Math.max(0, y - (a.y1 - a.corner))) - a.corner;
};

// The rows, front to back: read off the seats square to the court there.
export const nearRowsOf = (
	bowl: Pick<Bowl, "unit" | "seat" | "seats" | "anchors"> & {
		near: { seats: number };
	},
): NearRow[] => {
	const { unit: u, seat, seats, anchors, near } = bowl;
	const at: NearRow[] = [];
	for (let s = seats - near.seats; s < seats; s++) {
		const x = seat[s * 4]! * u;
		const toCourt = Math.sin((seat[s * 4 + 3]! / 32767) * Math.PI);
		if (Math.abs(x - COURT_W / 2) < COURT_W / 2 && toCourt < -0.98) {
			at.push({
				back: backOf(anchors, x, seat[s * 4 + 1]! * u),
				z: seat[s * 4 + 2]! * u,
			});
		}
	}
	at.sort((a, b) => a.back - b.back || a.z - b.z);
	const across: (NearRow & { seats: number })[] = [];
	for (const r of at) {
		const last = across.at(-1);
		if (last && r.back - last.back < SAME_ROW) {
			last.seats += 1;
		} else {
			across.push({ ...r, seats: 1 });
		}
	}
	const longest = Math.max(0, ...across.map((r) => r.seats));
	const rows: NearRow[] = [];
	for (const { seats: long, ...r } of across) {
		if (long < longest * A_ROW) {
			continue;
		}
		const last = rows.at(-1);
		if (
			rows.length === MOST_ROWS ||
			(last && (r.back - last.back > NEXT_BACK || r.z - last.z > NEXT_UP))
		) {
			break;
		}
		rows.push(r);
	}
	return rows;
};

// Which of the rows something on the floor is in - as many as there are, for
// what is behind them all.
export const rowFinder = (
	rows: readonly NearRow[],
	anchors: Bowl["anchors"],
) => {
	// (How far back the floor of each ends.)
	const ends = rows.map((r, i) => {
		const pitch =
			i + 1 < rows.length
				? rows[i + 1]!.back - r.back
				: i > 0
					? r.back - rows[i - 1]!.back
					: 2.8;
		return r.back + pitch * FLOOR_ENDS;
	});
	return (x: number, y: number) => {
		const back = backOf(anchors, x, y);
		let row = 0;
		while (row < ends.length && back >= ends[row]!) {
			row += 1;
		}
		return row;
	};
};

// HOW MANY OF THEM ARE DRAWN for a camera up in the stands. From the front
// back, no further than the heads of one would be further up over the floor
// than those sat courtside are already (or a step more: OVER, feet) - the
// front row's, this far off the sideline - or it is up beside the camera.
const HEAD = 2.85;
const FRONT_ROW = { back: 6, head: SEAT + HEAD };
const OVER = 2.4;
const BY_CAMERA = 4;
// And of those, no more than it takes: each hides the one in front of it from
// the laps down, so once one's own seats are out of the picture's foot (`foot`
// past the sideline: see tvCamera.ts tvFoot) nobody behind it is missed. Up
// steep stands their seats all come down about as far: then as many as get
// within this much of the most of any (feet).
const AS_FAR = 0.8;
export const nearRowsInView = (
	cam: Camera,
	bowl: Pick<Bowl, "rows" | "anchors">,
): number => {
	const { y, z } = cam.pos;
	// (Where along the floor the line from him over a head comes down.)
	const reach = (at: number, head: number) => y - ((y - at) * z) / (z - head);
	const front = COURT_H + FRONT_ROW.back;
	if (z <= FRONT_ROW.head || y <= front) {
		return 0;
	}
	const most = reach(front, FRONT_ROW.head) - OVER;
	const seats: number[] = [];
	for (const r of bowl.rows) {
		const at = bowl.anchors.y1 + r.back;
		const head = r.z + HEAD;
		if (at > y - BY_CAMERA || head >= z || reach(at, head) < most) {
			break;
		}
		seats.push(reach(at, r.z));
	}
	const enough = Math.min(
		COURT_H + (cam.foot ?? Infinity),
		Math.max(...seats) - AS_FAR,
	);
	return seats.findIndex((s) => s >= enough) + 1;
};

// THE LIGHT ON THEM: the floor's, that the ones in front have, going down
// from the front of the stands to the last of them drawn (and gone so far
// down this many feet past it) - as a broadcast's own near rows are: darker
// than the floor and those sat on it, each of them still plain to see. (Down
// to next to none over the last few, they were a black wall along the foot of
// the picture.)
const GONE_PAST = 3;
export const ROW_DARK = 0.42;
export type RowsLight = { from: number; to: number; rows: number[] };
const lights = new WeakMap<readonly NearRow[], RowsLight[]>();
export const rowsLight = (rows: readonly NearRow[], n: number): RowsLight => {
	let of = lights.get(rows);
	if (!of) {
		of = [];
		lights.set(rows, of);
	}
	return (of[n] ??= (() => {
		const last = rows[Math.min(n, rows.length) - 1]!.back;
		const from = rows[0]!.back;
		const to = last + GONE_PAST;
		return {
			from,
			to,
			// (On whoever is in each: as the shader has it where he sits.)
			rows: rows.map(({ back }) => {
				const t = Math.min(1, Math.max(0, (back - from) / (to - from)));
				return 1 + (ROW_DARK - 1) * t * t * (3 - 2 * t);
			}),
		};
	})());
};
// The same for a point of the building: uDim (and uDimSide, an oval's sides)
// the front of the stands (see backOf), uDimOver how far back it goes over.
export const ROW_LIGHT_GLSL = `
uniform vec4 uDim;
uniform float uDimSide;
uniform vec2 uDimOver;
float rowLight(vec3 p) {
	float over = max(max(uDim.x - p.x, p.x - uDim.y), 0.0);
	float back = length(vec2(over, max(p.y - uDim.z, 0.0))) - uDim.w;
	if (uDimSide > 0.0) {
		float across = abs(p.x - (uDim.x + uDim.y) * 0.5);
		float end = (uDim.y - uDim.x) * 0.5;
		float from = uDim.z + uDim.w - uDimSide;
		back = across * (${(COURT_H / 2).toFixed(1)} - from) < (p.y - from) * end
			? length(vec2(across, p.y - from)) - uDimSide
			: length(vec2(across - end, p.y - ${(COURT_H / 2).toFixed(1)})) - uDim.w;
	}
	return mix(1.0, ${ROW_DARK.toFixed(2)}, smoothstep(uDimOver.x, uDimOver.y, back));
}`;
export const rowDim = (a: Bowl["anchors"]) => [
	a.x0 + a.corner,
	a.x1 - a.corner,
	a.y1 - a.corner,
	a.corner,
];
