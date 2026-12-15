import useLocalStorageState from "use-local-storage-state";
import { parseCourt3DSpeed, type Court3DSpeed } from "./setting.ts";

// THE 3D COURT'S SPEED ON THIS DEVICE, one for every 3D picture: picked
// under the gear of any of them (see WatchMenu, CourtControls), it is the
// speed of them all - a game live or replayed, a player's highlights, the
// Nightly Recap's plays, a play opened on its own (see HighlightClip).
// (Kept where it always was, so a pick made before still holds.)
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
