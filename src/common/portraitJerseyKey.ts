import { DEFAULT_JERSEY, DEFAULT_TEAM_COLORS } from "./constants.ts";

// WHICH TEAM A PORTRAIT IS DRESSED FOR, as the portrait knows it: a face is
// drawn with a team's three colors and its jersey style and nothing else (see
// MyFace), so a team's look is told by those - the key its jersey picture is
// found by (see worker/util/portraitJerseys.ts). The default look (no team,
// the All-Star teams) is no team's.
export const portraitJerseyKey = (
	colors: readonly string[] | undefined,
	jersey: string | undefined,
): string | undefined => {
	const c = colors ?? DEFAULT_TEAM_COLORS;
	const j = jersey ?? DEFAULT_JERSEY;
	const key = `${c.join(",").toLowerCase()}|${j}`;
	return key ===
		`${DEFAULT_TEAM_COLORS.join(",").toLowerCase()}|${DEFAULT_JERSEY}`
		? undefined
		: key;
};
