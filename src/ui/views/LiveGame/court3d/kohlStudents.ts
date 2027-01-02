import type { Bowl } from "./bowlData.ts";
import { rankSeats } from "./rankSeats.ts";
import { houseSeats, houseSections } from "./seatMap.ts";
import { realRows } from "./seatRows.ts";
import { sectionPlaces } from "./seatSections.ts";

const students = new Set(["114", "116", "117", "214", "215", "216", "314", "315", "316"]);
const masks = new WeakMap<Bowl, { mask: Uint8Array; spare: Uint8Array; stripes: Uint8Array }>();

const banks = (bowl: Bowl) => {
	const cached = masks.get(bowl);
	if (cached) return cached;
	const spare = new Uint8Array(bowl.seats);
	const stripes = new Uint8Array(bowl.seats);
	const mask = new Uint8Array(bowl.seats);
	// UW chart and mixed-section row sources in tools/court3d-arena/kohl.md.
	for (const group of houseSections(bowl, sectionPlaces("college2"), realRows("college2"))) {
		for (const i of group.spare) spare[i] = 1;
		// UW's stripe maps use cardinal on even sections except the
		// continuous white student end. Leave unmapped seats unassigned.
		if (/^[123]\d{2}$/.test(group.name)) {
			const section = Number(group.name) % 100;
			const white = section % 2 === 1 || section === 14 || section === 16;
			for (const row of group.rows) {
				for (const seat of row.seats) stripes[seat] = white ? 2 : 1;
			}
		}
		const upperCorner = group.name === "313" || group.name === "317";
		const bandEnd = group.name === "115";
		if (!students.has(group.name) && !upperCorner && !bandEnd) continue;
		for (const row of group.rows) {
			if (upperCorner && !/^[GHJKL]$/.test(row.name)) continue;
			for (const i of row.seats) {
				// The half toward 116 is entirely red. Leave the mixed
				// half toward 114 alone until the band depth is known.
				if (bandEnd && bowl.seat[4 * i + 1]! * bowl.unit >= 25) continue;
				mask[i] = 1;
			}
		}
	}
	const result = { mask, spare, stripes };
	masks.set(bowl, result);
	return result;
};

export const kohlStudents = (bowl: Bowl) => banks(bowl).mask;

export const seatKohl = (
	bowl: Bowl,
	crowd: { seat: Uint16Array; wants: Uint16Array; fill: number },
) => {
	rankSeats(bowl, crowd, banks(bowl).spare);
	// UW's reported capacity includes chairs drawn outside the bowl shader.
	const chairs = houseSeats(bowl).seats - bowl.seats;
	const count = Math.round(16838 * crowd.fill) - chairs;
	crowd.fill = bowl.seats ? Math.max(0, Math.min(1, count / bowl.seats)) : 0;
};


// February 13, 2026 regular-season game. See kohl.md for map provenance.
export const kohlStripes = (bowl: Bowl) => banks(bowl).stripes;
