// THE LINES ON THE FLOOR that change from a pro court to a college one, in
// feet, measured from the center of the basket (5.25 ft out from the
// baseline on both).
//
// Pro (NBA): the arc 23 ft 9 in, the corners 22 ft straight along each
// sideline, a 16 ft lane.
//
// College (NCAA men, since 2019-20): the arc 22 ft 1.75 in, the corners
// 21 ft 7.875 in - so the straight part along the sideline is shorter, under
// 10 ft from the baseline - and a 12 ft lane. The free-throw line (15 ft from
// the backboard), its 6 ft circle, the 4 ft restricted arc and the court
// itself are the same. College floors also mark the 38 ft coaching box line
// out past the sideline on the benches' side.

export type CourtMarks = {
	college: boolean;
	// Basket center to the arc.
	arc: number;
	// Basket center to each corner line, across the floor.
	corner: number;
	// Half the lane's width.
	laneHalf: number;
	// The lane spaces a free throw is lined up in, up each side of the lane
	// (from the baseline, feet): the defense's, the offense's, the
	// defense's again - and where in each a man stands.
	laneSpaces: [number, number][];
	laneStands: number[];
};

export const PRO_MARKS: CourtMarks = {
	college: false,
	arc: 23.75,
	corner: 22,
	laneHalf: 8,
	// The block 7 to 8 feet out, a neutral zone: the defense below it, the
	// offense above it, the defense again above that. (NBA free throws on
	// broadcast film, the camera solved off the painted lines: the low
	// defenders 5.6 to 7.2 feet out, up against the block; the shooter's men
	// 8.6 to 9.8; the man in the third 12.2 to 12.7. Ours had stood a space
	// further up each, as a college lane lines up.)
	laneSpaces: [
		[4, 7],
		[8, 11],
		[11, 14],
	],
	laneStands: [5.8, 9.4, 12.5],
};

export const COLLEGE_MARKS: CourtMarks = {
	college: true,
	arc: 22 + 1.75 / 12,
	corner: 21 + 7.875 / 12,
	laneHalf: 6,
	// The defense in the first space above the block, the offense above
	// them, the defense again above that - each man in the middle of his.
	laneSpaces: [
		[8, 11],
		[11, 14],
		[14, 17],
	],
	laneStands: [9.5, 12.5, 15.5],
};

export const courtMarksFor = (college: boolean | undefined): CourtMarks =>
	college ? COLLEGE_MARKS : PRO_MARKS;

// How far out from the baseline the corners run straight before the arc
// takes over (rim 5.25 ft out from the baseline).
export const cornerLength = (m: CourtMarks, rimInset = 5.25): number =>
	rimInset + Math.sqrt(m.arc ** 2 - m.corner ** 2);

// The coaching box line on a college floor, from each baseline.
export const COACHING_BOX = 38;

// A school's floor when the school has set none of its own: its color in the
// lane and round the edges, like a college court - the darker of its first
// two colors, so the white lines and the letter mark stand out.
export const schoolCourtColors = (
	colors: readonly string[] | undefined,
): { paint: string; apron: string } | undefined => {
	const lum = (hex: string | undefined) => {
		const m = /^#?([\da-f]{6})$/i.exec(hex ?? "");
		if (!m) {
			return undefined;
		}
		const n = Number.parseInt(m[1]!, 16);
		return (
			(0.2126 * ((n >> 16) & 255) +
				0.7152 * ((n >> 8) & 255) +
				0.0722 * (n & 255)) /
			255
		);
	};
	const a = colors?.[0];
	const b = colors?.[1];
	const la = lum(a);
	const lb = lum(b);
	const pick =
		la === undefined
			? lb === undefined
				? undefined
				: b
			: la > 0.75 && lb !== undefined && lb < la
				? b
				: a;
	return pick ? { paint: pick, apron: pick } : undefined;
};
