// REAL MOVEMENT, ON THIS DEVICE OR NOT (Global Settings, "3D Movement"): off
// until it is ready - today's bodies exactly as they were. Staged games go by
// it (see stageCourt.ts).

const KEY = "court3dRealMoves";

export const realMovesHere = (): boolean => {
	try {
		return localStorage.getItem(KEY) === "1";
	} catch {
		return false;
	}
};

export const setRealMoves = (on: boolean) => {
	try {
		if (on) {
			localStorage.setItem(KEY, "1");
		} else {
			localStorage.removeItem(KEY);
		}
	} catch {
		// (Nowhere to keep it: today's, as ever.)
	}
};
