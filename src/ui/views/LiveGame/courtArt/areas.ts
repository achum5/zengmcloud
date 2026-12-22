import type { CourtArtArea } from "../../../../common/courtArt.ts";
import {
	cornerLength,
	type CourtMarks,
} from "../../../../common/courtMarks.ts";
import { COURT_H, COURT_W, RIM_INSET } from "../courtSpots.ts";

// Each part of the floor art can go on, as an outline in the court's feet
// (filled even-odd: what is inside another outline is out of it).

const LANE = 19;
const CIRCLE = 6;
const box = (x: number, y: number, w: number, h: number) =>
	`M${x} ${y}h${w}v${h}h${-w}Z`;
// (Past anything a floor picture holds.)
const ALL = box(-14, -10, COURT_W + 28, COURT_H + 20);
const COURT = box(0, 0, COURT_W, COURT_H);

export const areaPath = (
	area: CourtArtArea,
	marks: CourtMarks,
	// (Inside the trim round the lane.)
	trimmed = false,
): string => {
	const top = COURT_H / 2 - marks.corner;
	const bottom = COURT_H / 2 + marks.corner;
	const corner = cornerLength(marks, RIM_INSET);
	const inside =
		`M0 ${top}H${corner}A${marks.arc} ${marks.arc} 0 0 1 ${corner} ${bottom}H0Z` +
		`M${COURT_W} ${top}H${COURT_W - corner}A${marks.arc} ${marks.arc} 0 0 0 ${COURT_W - corner} ${bottom}H${COURT_W}Z`;
	const laneTop = COURT_H / 2 - marks.laneHalf;
	const lane =
		box(0, laneTop, LANE, marks.laneHalf * 2) +
		box(COURT_W - LANE, laneTop, LANE, marks.laneHalf * 2);
	const half = (x: number, sweep: 0 | 1) =>
		`M${x} ${COURT_H / 2 - CIRCLE}A${CIRCLE} ${CIRCLE} 0 0 ${sweep} ${x} ${COURT_H / 2 + CIRCLE}Z`;
	switch (area) {
		case "court":
			return COURT;
		case "outside":
			return COURT + inside;
		case "inside":
			return inside;
		case "arc":
			return inside + lane;
		case "lane": {
			const inner = marks.laneHalf * 2 - 2;
			return trimmed
				? box(1, laneTop + 1, LANE - 2, inner) +
						box(COURT_W - LANE + 1, laneTop + 1, LANE - 2, inner)
				: lane;
		}
		case "top":
			return half(LANE, 1) + half(COURT_W - LANE, 0);
		case "circle":
			return `M${COURT_W / 2 - CIRCLE} ${COURT_H / 2}a${CIRCLE} ${CIRCLE} 0 1 0 ${2 * CIRCLE} 0a${CIRCLE} ${CIRCLE} 0 1 0 ${-2 * CIRCLE} 0Z`;
		case "apron":
			return ALL + COURT;
	}
};
// Of a pattern in many small pieces, those by the lanes (for what goes on
// them and nowhere else): a floor's worth of tiles is half a megabyte of
// drawing, most of it cut off again. (Each piece a few feet across.)
const PIECES = 200;
const NEAR = 8;
export const byLanes = (d: string, marks: CourtMarks): string => {
	const pieces = d.split("M").slice(1);
	if (pieces.length < PIECES) {
		return d;
	}
	const kept = pieces.filter((piece) => {
		const [x, y] = piece.split(/[ ,A-Za-z]/, 2).map(Number.parseFloat);
		return (
			Math.abs(y! - COURT_H / 2) < marks.laneHalf + NEAR &&
			(x! < LANE + CIRCLE + NEAR || x! > COURT_W - LANE - CIRCLE - NEAR)
		);
	});
	return kept.map((piece) => `M${piece}`).join("");
};

// The court less its lanes: where what goes down over the paint - the logo
// stained into the wood - keeps to.
export const lessLanes = (path: string, marks: CourtMarks) =>
	path === COURT ? COURT + areaPath("lane", marks) : path;
