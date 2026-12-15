import useLocalStorageState from "use-local-storage-state";
import { parseCourt3DSpeed, type Court3DSpeed } from "./setting.ts";

// THE 3D COURT'S SPEED ON THIS DEVICE, as picked in a game's gear menu (see
// LiveGame): every court that plays some of a game goes at it - the live
// game's, and a play opened on its own (a highlight, a play of the night:
// see HighlightClip). (Kept where it always was, so a pick made before
// still holds.)
const KEY = "live-game-speed-25d";

export const useCourt3DSpeed = (): [
	Court3DSpeed,
	(speed: Court3DSpeed) => void,
] => {
	const [raw, setRaw] = useLocalStorageState(KEY, { defaultValue: "1" });
	return [
		parseCourt3DSpeed(raw),
		(speed) => {
			setRaw(String(speed));
		},
	];
};
