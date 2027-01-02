import type { Bowl } from "./bowlData.ts";
import { houseSections } from "./seatMap.ts";
import { realRows } from "./seatRows.ts";
import { sectionPlaces } from "./seatSections.ts";

const students = new Set(["114", "116", "117", "214", "215", "216", "314", "315", "316"]);
const masks = new WeakMap<Bowl, Uint8Array>();

export const kohlStudents = (bowl: Bowl) => {
	const cached = masks.get(bowl);
	if (cached) return cached;
	const mask = new Uint8Array(bowl.seats);
	// Keep the band and mixed allocations out of the all-student banks.
	for (const group of houseSections(bowl, sectionPlaces("college2"), realRows("college2"))) {
		if (!students.has(group.name)) continue;
		for (const row of group.rows) {
			for (const i of row.seats) mask[i] = 1;
		}
	}
	masks.set(bowl, mask);
	return mask;
};
