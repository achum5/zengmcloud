// Approximate the block M in the 2025–26 and 2026–27 ticket diagrams (barn.md).
// The default logo slot is 30 ft square. Leave the clear space inside
// the SVG so both floor renderers use the same placement and line mask.
export const barnMark = "data:image/svg+xml," + encodeURIComponent(
	`<svg xmlns="http://www.w3.org/2000/svg" width="960" height="960" viewBox="-10 -45 190 190">
	<path d="M3 97V77H12L46 24H35V4H80V24H70L85 48L100 24H90V4H135V24H124L158 77H167V97H122V77H133L112 44L99 65H110V85H60V65H71L58 44L37 77H48V97Z" fill="#7a0019" stroke="#ffcc33" stroke-width="4"/>
</svg>`,
);

export const barnCourt = (
	home: { abbrev?: string; region?: string } | undefined,
	sid: number | undefined,
	season: number | undefined,
) =>
	sid !== undefined &&
	(season === 2026 || season === 2027) &&
	home?.abbrev === "MIN" &&
	home.region === "Minnesota";

// The flat renderer has no building selection and retains its school fallback.
export const barnFloorArt = (
	venue: boolean | undefined,
	school: boolean,
	season: number | undefined,
	custom: boolean,
) => (venue ?? school) && season === 2026 && !custom;
