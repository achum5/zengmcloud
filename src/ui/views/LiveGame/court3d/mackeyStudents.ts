import type { Bowl } from "./bowlData.ts";
import { houseSeats, houseSections } from "./seatMap.ts";
import { realRows } from "./seatRows.ts";
import { sectionPlaces } from "./seatSections.ts";

const masks = new WeakMap<Bowl, { students: Uint8Array; lower: Uint8Array; spare: Uint8Array }>();
// Approximate Paint Crew banks behind both baskets (see mackey.md).
const reserved = new Set(["4", "5", "13", "14", "104", "105", "106", "107", "114", "115", "116"]);
const banks = (bowl: Bowl) => {
	const prior = masks.get(bowl);
	if (prior) return prior;
	const mask = new Uint8Array(bowl.seats);
	const lower = new Uint8Array(bowl.seats);
	const spare = new Uint8Array(bowl.seats);
	for (const group of houseSections(
		bowl,
		sectionPlaces("college3"),
		realRows("college3"),
	)) {
		// Section 110 only lists rows 12–20. Other spare banks alone
		// cover the 288 overflow places needed even at sellout.
		for (const i of group.spare) spare[i] = group.name === "110" ? 2 : 1;
		if (!reserved.has(group.name)) continue;
		for (const row of group.rows) {
			for (const i of row.seats) {
				mask[i] = 1;
				if (Number(group.name) < 100) lower[i] = 1;
			}
		}
	}
	const result = { students: mask, lower, spare };
	masks.set(bowl, result);
	return result;
};

// Purdue's 2025–26 sellout includes the separate floor chairs. Their
// spectators are rendered outside the bowl's occupancy shader.
export const mackeyBowlFill = (bowl: Bowl, fill: number) => {
	const floorFans = houseSeats(bowl).seats - bowl.seats;
	const target = 14876 * fill - floorFans;
	return bowl.seats ? Math.max(0, Math.min(1, target / bowl.seats)) : 0;
};

export const mackeyStudents = (bowl: Bowl) => banks(bowl).students;

// Keep the seeded preferences within each bank. Rank once at crowd creation
// so the same seats empty in reverse order as fans leave.
export const seatMackey = (
	bowl: Bowl,
	crowd: { seat: Uint16Array; wants: Uint16Array; fill: number },
) => {
	const { spare } = banks(bowl);
	const order = Array.from({ length: bowl.seats }, (_, i) => i);
	order.sort((a, b) =>
		spare[a]! - spare[b]! || crowd.seat[a * 4 + 1]! - crowd.seat[b * 4 + 1]!,
	);
	for (const [rank, i] of order.entries()) {
		crowd.seat[i * 4 + 1] = rank;
		crowd.wants[rank] = rank;
	}
	crowd.fill = mackeyBowlFill(bowl, crowd.fill);
};

// Reuse the existing draw and pool. Only the lower Paint Crew banks
// have the apparel preference, and only when black is a home color.
export const paintCrew = (
	bowl: Bowl,
	looks: readonly { homeFan: boolean; kid: boolean; color: string; fan: { jacket?: string } }[],
) => {
	const { lower } = banks(bowl);
	const shirts = looks.flatMap((look, i) =>
		look.homeFan && !look.kid && !look.fan.jacket && /^#(?:000|000000)$/.test(look.color)
			? [i] : [],
	);
	return (seat: number, draw: number, usual: number) =>
		lower[seat] ? shirts[Math.floor(draw * shirts.length / looks.length)] ?? usual : usual;
};
