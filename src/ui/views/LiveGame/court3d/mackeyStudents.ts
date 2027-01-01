import type { Bowl } from "./bowlData.ts";
import { houseSeats, houseSections } from "./seatMap.ts";
import { realRows } from "./seatRows.ts";
import { sectionPlaces } from "./seatSections.ts";

const masks = new WeakMap<Bowl, Uint8Array>();
// Approximate Paint Crew banks behind both baskets (see mackey.md).
const reserved = new Set(["4", "5", "13", "14", "104", "105", "106", "107", "114", "115", "116"]);
export const mackeyStudents = (bowl: Bowl) => {
	const prior = masks.get(bowl);
	if (prior) return prior;
	const mask = new Uint8Array(bowl.seats);
	for (const group of houseSections(
		bowl,
		sectionPlaces("college3"),
		realRows("college3"),
	)) {
		if (!reserved.has(group.name)) continue;
		for (const row of group.rows) {
			for (const i of row.seats) mask[i] = 1;
		}
	}
	masks.set(bowl, mask);
	return mask;
};

// Purdue's 2025–26 sellout includes the separate floor chairs. Their
// spectators are rendered outside the bowl's occupancy shader.
export const mackeyBowlFill = (bowl: Bowl, fill: number) => {
	const floorFans = houseSeats(bowl).seats - bowl.seats;
	const target = 14876 * fill - floorFans;
	return bowl.seats ? Math.max(0, Math.min(1, target / bowl.seats)) : 0;
};
