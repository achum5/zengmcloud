import type { FirebaseConfig } from "../../common/firebaseConfig.ts";
import { configFrom, unpackConfig } from "../../common/leagueInvite.ts";
import { isValidFirebaseConfig } from "../../common/syncInvite.ts";
import { safeLocalStorage } from "./safeLocalStorage.ts";

// WHERE A PERSON'S ONLINE LEAGUES LIVE: a free Google (Firebase) project of
// their own, set up once (components/OnlineStorage.tsx) and used for every
// league they start. The game keeps none itself. Which one it is stays on this
// device, and goes along in each league's link.

const KEY = "leagueHome";

export const getLeagueHome = (): FirebaseConfig | undefined => {
	try {
		const config = JSON.parse(safeLocalStorage.getItem(KEY) ?? "null");
		return isValidFirebaseConfig(config) ? config : undefined;
	} catch {}
};

export const setLeagueHome = (config: FirebaseConfig) => {
	safeLocalStorage.setItem(KEY, JSON.stringify(config));
};

export const forgetLeagueHome = () => {
	safeLocalStorage.removeItem(KEY);
};

// What somebody typed or pasted about a project they've set up: the link its
// setup ended with, or only the project's name. Undefined when it isn't either.
export const findLeagueHome = async (
	text: string,
): Promise<FirebaseConfig | undefined> => {
	const typed = text.trim();
	const linked = unpackConfig(typed.split("#").at(-1)!);
	if (linked) {
		return linked;
	}
	const name = typed.toLowerCase();
	if (!/^[a-z][\da-z-]{4,28}[\da-z]$/.test(name)) {
		return;
	}
	const response = await fetch(
		`https://firestore.googleapis.com/v1/projects/${name}/databases/(default)/documents/game/app`,
	);
	if (!response.ok) {
		return;
	}
	const { fields } = await response.json();
	const config = configFrom(
		name,
		fields?.apiKey?.stringValue ?? "",
		fields?.appId?.stringValue ?? "",
	);
	return isValidFirebaseConfig(config) ? config : undefined;
};
