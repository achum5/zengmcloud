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

// In the book in a picture's place: the team wore something else that season,
// and no picture of it is known - the plain jersey, never today's.
export const NO_PICTURE = -1;

// Which pictures a face in this look (in this season, if not today's) wears
// (worker/util/portraitJerseys.ts): its team's, if the face says which
// (tid), or else the look's - an index into the book's skins.
export const portraitJerseyFor = (
	byKey: Record<string, number>,
	key: string,
	season?: number,
	tid?: number,
): number | undefined => {
	const at = (k: string) =>
		(season === undefined ? undefined : byKey[`${k}@${season}`]) ?? byKey[k];
	const i = (tid === undefined ? undefined : at(`${key}#${tid}`)) ?? at(key);
	return i === NO_PICTURE ? undefined : i;
};
