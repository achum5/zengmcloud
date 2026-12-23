import type { PlayerFace } from "../../../util/playerFaces.ts";
import { headbandWorn } from "./gearEra.ts";
import { bareFace } from "./offCourt.ts";

// A PLAYER'S FACE AS A GAME DRAWS HIM, from his face as the league has it: a
// made-up player's headband comes off in a season hardly anybody wore one (see
// gearEra.ts headbandWorn). The one way the court has his face and the heads
// made ahead for it (see headsAhead.ts) have it - so that his head made ahead
// is the head the court asks for.
// (The same one back for the same one in, each time.)
const bare = new WeakMap<PlayerFace, PlayerFace>();
export const courtFace = (
	pid: number,
	face: PlayerFace,
	season: number | undefined,
): PlayerFace => {
	if (
		!face.madeUp ||
		!face.face ||
		face.face.accessories?.id === "none" ||
		headbandWorn(pid, season)
	) {
		return face;
	}
	let made = bare.get(face);
	if (!made) {
		made = { ...face, face: bareFace(face.face) };
		bare.set(face, made);
	}
	return made;
};
