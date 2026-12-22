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
// next one no further back or up from it than these - or it is the next deck.
const SAME_ROW = 0.5;
const NEXT_BACK = 5;
export const NEXT_UP = 3;
// No more of them than this.
const MOST_ROWS = 12;
// A row's floor ends this much of the way on to the next one's seats.
const FLOOR_ENDS = 0.3;

// How far back something is from the front of the near side's stands: a
// straight front, rounded at the corners.
const backOf = (a: Bowl["anchors"], x: number, y: number) => {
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
	const rows: NearRow[] = [];
	for (const r of at) {
		const last = rows.at(-1);
		if (last && r.back - last.back < SAME_ROW) {
			continue;
		}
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

// HOW MANY OF THEM ARE DRAWN for a camera up in the stands: from the front
// back, till the heads of one would be further up over the floor than those
// sat courtside are already - the front row's, this far off the sideline -
// or it is up beside the camera.
const HEAD = 2.85;
const FRONT_ROW = { back: 6, head: SEAT + HEAD };
const OVER = 1;
const BY_CAMERA = 4;
export const nearRowsInView = (cam: Camera, bowl: Bowl): number => {
	const { y, z } = cam.pos;
	// (Where along the floor the line from him over a head comes down.)
	const reach = (at: number, head: number) => y - ((y - at) * z) / (z - head);
	const front = COURT_H + FRONT_ROW.back;
	if (z <= FRONT_ROW.head || y <= front) {
		return 0;
	}
	const most = reach(front, FRONT_ROW.head) - OVER;
	let n = 0;
	for (const r of bowl.rows) {
		const at = bowl.anchors.y1 + r.back;
		const head = r.z + HEAD;
		if (at > y - BY_CAMERA || head >= z || reach(at, head) < most) {
			break;
		}
		n += 1;
	}
	return n;
};
