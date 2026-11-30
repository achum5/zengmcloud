import type { FaceConfig } from "facesjs";
import type { Look } from "./figure.ts";

// OFF THE COURT - on the team's plane, at a press conference, on draft
// night: nothing on his head he plays in. No headband, no eye black, no cap
// of his own (the draft's is put on him - see capHead.ts) - his face as it
// is, glasses and all.
export const bareFace = <F extends FaceConfig | undefined>(face: F): F =>
	face && face.accessories.id !== "none"
		? { ...face, accessories: { ...face.accessories, id: "none" } }
		: face;

// (And none side on: see faces.ts profileOf.)
export const bareLook = (look: Look): Look => {
	const pro = look.profile;
	if (!pro?.band && !pro?.eyeBlack) {
		return look;
	}
	const profile = { ...pro };
	delete profile.band;
	delete profile.eyeBlack;
	return { ...look, profile };
};
