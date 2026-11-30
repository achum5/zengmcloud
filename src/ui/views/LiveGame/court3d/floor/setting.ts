// THE PLAYS IN THE GAME, ON THIS DEVICE (Global Settings, "3D Plays"): the
// learned engine's (see learned/), the see-and-decide floor's (see
// inGame.ts), or today's exactly as they were. Staged games go by it (see
// stageCourt.ts).

const KEY = "court3dFloor";

export type Plays = "learned" | "floor" | "off";

export const playsHere = (): Plays => {
	try {
		const v = localStorage.getItem(KEY);
		return v === "learned" ? "learned" : v === "1" ? "floor" : "off";
	} catch {
		return "off";
	}
};
export const floorHere = (): boolean => playsHere() === "floor";
export const learnedHere = (): boolean => playsHere() === "learned";

export const setPlays = (plays: Plays) => {
	try {
		if (plays === "off") {
			localStorage.removeItem(KEY);
		} else {
			localStorage.setItem(KEY, plays === "learned" ? "learned" : "1");
		}
	} catch {
		// (Nowhere to keep it: today's, as ever.)
	}
};
export const setFloor = (on: boolean) => setPlays(on ? "floor" : "off");
