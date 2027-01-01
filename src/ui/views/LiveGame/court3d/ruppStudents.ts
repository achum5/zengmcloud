import type { Bowl } from "./bowlData.ts";
import { houseSections } from "./seatMap.ts";
import { realRows } from "./seatRows.ts";
import { sectionPlaces } from "./seatSections.ts";

const masks = new WeakMap<Bowl, Uint8Array>();
// Reserved banks only. The standing zone has no assigned row inventory.
const reserved = new Set(["33", "34", "238", "240", "241"]);
export const ruppStudents = (bowl: Bowl) => {
	const prior = masks.get(bowl);
	if (prior) return prior;
	const mask = new Uint8Array(bowl.seats);
	for (const group of houseSections(
		bowl,
		sectionPlaces("college1"),
		realRows("college1"),
	)) {
		if (!reserved.has(group.name)) continue;
		for (const row of group.rows) {
			for (const i of row.seats) mask[i] = 1;
		}
	}
	masks.set(bowl, mask);
	return mask;
};
