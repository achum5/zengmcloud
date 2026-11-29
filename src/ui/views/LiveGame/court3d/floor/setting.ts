// THE SEE-AND-DECIDE FLOOR IN THE GAME, ON THIS DEVICE OR NOT (Global
// Settings, "3D Plays"): off until it is ready - today's plays exactly as
// they were. Staged games go by it (see stageCourt.ts, inGame.ts).

const KEY = "court3dFloor";

export const floorHere = (): boolean => {
	try {
		return localStorage.getItem(KEY) === "1";
	} catch {
		return false;
	}
};

export const setFloor = (on: boolean) => {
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
