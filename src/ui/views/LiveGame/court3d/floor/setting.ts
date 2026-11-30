// THE PLAYS IN THE GAME: every shot's half-court possession by the engine
// learned from NBA tracking (see learned/), on every device. The
// see-and-decide floor (see inGame.ts) and today's plays as they were are no
// longer to be picked in Global Settings (Alex, 2026-11-30, once the learned
// plays staged on phones too) - the old choice ("court3dFloor" in this
// browser) is not read. Staged games go by it (see stageCourt.ts).

export type Plays = "learned" | "floor" | "off";

export const playsHere = (): Plays => "learned";
export const floorHere = (): boolean => false;
export const learnedHere = (): boolean => true;
