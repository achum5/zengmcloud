import { safeLocalStorage } from "../../../../util/safeLocalStorage.ts";

// MEN MOVING AS MEN ON FILM DO (see evaluate.ts AS FILMED): on trial till all
// of it is built - off but on a device that asks for it (Global Settings, see
// trial.ts), where every game staged from then on goes by it. Off, none of the
// film is fetched, and men move as they did before it.
export const FILM_KEY = "court3dFilm";
export const filmHere = (): boolean =>
	safeLocalStorage.getItem(FILM_KEY) === "1";
