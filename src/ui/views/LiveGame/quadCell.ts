import { NARROW_W } from "../../components/pictureControls.tsx";

// HOW BIG EACH PICTURE IN THE QUAD BOX IS (see SideGames.tsx): two across, in
// the width there is, and - full size - the height; 16:9, or 4:3 where that
// would come out under NARROW_W wide, as every 3D picture goes.
export const QUAD_GAP = 4;
export const quadCell = ({
	n,
	width,
	height = Infinity,
}: {
	n: number;
	width: number;
	height?: number;
}): { width: number; ratio: "16 / 9" | "4 / 3" } => {
	const down = Math.ceil(n / 2);
	const w = Math.floor((width - QUAD_GAP) / 2);
	const h = (height - QUAD_GAP * (down - 1)) / down;
	const wide = Math.min(w, Math.floor((h * 16) / 9));
	return wide >= NARROW_W
		? { width: wide, ratio: "16 / 9" }
		: { width: Math.min(w, Math.floor((h * 4) / 3)), ratio: "4 / 3" };
};

// AND WITH ONE BIG, FULL SIZE: it and those beside it (`n`) as big as the
// screen takes them all - down its right side, or in a row under it,
// whichever leaves more of the screen to them; on a phone held upright, one
// under the other, all as wide as it is. Each is the shape a picture that
// wide goes.
type Cell = { width: number; ratio: "16 / 9" | "4 / 3" };
export type FocusCells = {
	big: Cell;
	side: Cell;
	way: "beside" | "row" | "column";
};
const cellIn = (width: number, height: number): Cell => {
	const wide = Math.floor(Math.min(width, (height * 16) / 9));
	return wide >= NARROW_W
		? { width: wide, ratio: "16 / 9" }
		: { width: Math.floor(Math.min(width, (height * 4) / 3)), ratio: "4 / 3" };
};
const heightOf = ({ width, ratio }: Cell) =>
	ratio === "16 / 9" ? (width * 9) / 16 : (width * 3) / 4;
// (One of those beside it no more than this much of the screen across, or of
// the big one.)
const SIDE_MOST = 0.3;
const UNDER_MOST = 1 / 3;
export const focusCells = ({
	n,
	width,
	height,
}: {
	n: number;
	width: number;
	height: number;
}): FocusCells => {
	const all = cellIn(width, height);
	if (n === 0) {
		return { big: all, side: all, way: "row" };
	}
	const areaOf = ({ big, side }: FocusCells) =>
		big.width * heightOf(big) + n * side.width * heightOf(side);
	// (Down its side: 16:9 or, narrower, 4:3 - taller for their width.)
	const ways = [SIDE_MOST * width, NARROW_W - 1].map((most): FocusCells => {
		const side = cellIn(
			Math.min(SIDE_MOST * width, most),
			(height - QUAD_GAP * (n - 1)) / n,
		);
		return {
			big: cellIn(width - QUAD_GAP - side.width, height),
			side,
			way: "beside",
		};
	});
	// (As wide as it goes with room for them under it.)
	const upright = width < NARROW_W;
	const down = upright ? n : 1;
	for (let wide = all.width; wide > 0; wide--) {
		const big = cellIn(wide, height);
		const side = cellIn(upright ? wide : wide * UNDER_MOST - QUAD_GAP, height);
		if (heightOf(big) + down * (heightOf(side) + QUAD_GAP) <= height) {
			ways.push({ big, side, way: upright ? "column" : "row" });
			break;
		}
	}
	return ways.reduce((best, way) => (areaOf(way) > areaOf(best) ? way : best));
};
