import { safeLocalStorage } from "../../../../util/safeLocalStorage.ts";

// MEN MOVING BY THEMSELVES (see men.ts): on, but on a device where it is turned
// off (Global Settings, see trial.ts). Only the picture's: the game staged is the
// same either way.
export const MOVER_KEY = "court3dMover";
export const moverHere = (): boolean =>
	safeLocalStorage.getItem(MOVER_KEY) !== "0";
