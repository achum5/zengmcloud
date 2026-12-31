import type { Bowl } from "./bowlData.ts";

// Minnesota's men's ticket map (barn.md). Sections 109–113, including
// the two rear wedges, are the flat lower bank facing the left basket.
export const barnStudents = (
	bowl: Bowl,
	looks: readonly { homeFan: boolean; kid: boolean }[],
	playoffs: boolean,
	mask?: Uint8Array,
) => {
	// Reuse the existing draw so moving students doesn't reroll other
	// seats. Keep the two shirt groups separate on color-out nights.
	const half = Math.floor(looks.length / 2);
	const home: [number[], number[]] = [[], []];
	for (let i = 0; i < looks.length; i++) {
		if (looks[i]!.homeFan) {
			home[playoffs && i >= half ? 1 : 0].push(i);
		}
	}
	// Prefer adult supporters within each shirt group for student tickets.
	for (const group of home) {
		const adults = group.filter(i => !looks[i]!.kid);
		if (adults.length) group.splice(0, group.length, ...adults);
	}
	return (who: number, x: number, z: number, facing: number, index = 0) => {
		if (mask ? !mask[index] : x <= 94 || z >= bowl.anchors.upperFront || facing >= -0.99) {
			return who;
		}
		const second = playoffs && who >= half;
		const group = home[second ? 1 : 0];
		const local = second ? who - half : who;
		const size = playoffs ? half : looks.length;
		return group[Math.floor((local * group.length) / size)] ?? who;
	};
};
