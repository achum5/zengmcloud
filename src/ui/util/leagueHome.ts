import type { FirebaseConfig } from "../../common/firebaseConfig.ts";
import { configFrom } from "../../common/leagueInvite.ts";
import {
	isOwnServer,
	type OwnersServer,
	type OwnServer,
} from "../../common/leagueServer.ts";
import { isValidFirebaseConfig } from "../../common/syncInvite.ts";
import { safeLocalStorage } from "./safeLocalStorage.ts";

// WHERE A PERSON'S ONLINE LEAGUES LIVE: a Google (Firebase) project of their
// own, with a server that plays them, set up once (components/ServerField.tsx)
// and used for every league they start. The game keeps none itself. Which one
// it is stays on this device; the project goes along in each league's link.

export type LeagueHome = { config: FirebaseConfig; server: OwnServer };

const KEY = "leagueHome";

export const getLeagueHome = (): LeagueHome | undefined => {
	try {
		const home = JSON.parse(safeLocalStorage.getItem(KEY) ?? "null");
		return isValidFirebaseConfig(home?.config) && isOwnServer(home.server)
			? home
			: undefined;
	} catch {}
};

export const setLeagueHome = (home: LeagueHome) => {
	safeLocalStorage.setItem(KEY, JSON.stringify(home));
};

export const forgetLeagueHome = () => {
	safeLocalStorage.removeItem(KEY);
};

// What its owner types on another device: the project's name, and the key the
// server takes leagues on for.
export const nameOfHome = ({ config, server }: LeagueHome) =>
	`${config.projectId}-${server.key}`;

const askAsOwner = async (
	{ server: { url, key } }: LeagueHome,
	what: string,
) => {
	const response = await fetch(`${url}/${what}`, {
		method: "POST",
		body: JSON.stringify({ key }),
	});
	if (!response.ok) {
		throw new Error(`The server said ${response.status}`);
	}
	return response;
};

// What is on it, and what it costs.
export const askOwnServer = async (home: LeagueHome): Promise<OwnersServer> =>
	(await askAsOwner(home, "leagues")).json();

export const endOnOwnServer = async (home: LeagueHome, code: string) => {
	await askAsOwner(home, `end/${code}`);
};

// (With a project as the setup names them: all of it is there.)
export const isWholeName = (text: string) =>
	/^bbgm-[\da-z]{10}-[\da-z]{8}$/i.test(text.trim());

// The one somebody typed the name of, or pasted the link its setup ended with.
// Undefined when there's none like it.
export const findLeagueHome = async (
	text: string,
): Promise<LeagueHome | undefined> => {
	const name = text.trim().split("#").at(-1)!.toLowerCase();
	const [, projectId, key] =
		/^([a-z][\da-z-]{4,28}[\da-z])-([\da-z]{8})$/.exec(name) ?? [];
	if (!projectId || !key) {
		return;
	}
	const response = await fetch(
		`https://firestore.googleapis.com/v1/projects/${projectId}/databases/(default)/documents/game/app`,
	);
	if (!response.ok) {
		return;
	}
	const { fields } = await response.json();
	const config = configFrom(
		projectId,
		fields?.apiKey?.stringValue ?? "",
		fields?.appId?.stringValue ?? "",
	);
	const url = fields?.[`${__SPORT}Server`]?.stringValue;
	if (!url || !isValidFirebaseConfig(config)) {
		return;
	}
	const known = await fetch(`${url}/key`, {
		method: "POST",
		body: JSON.stringify({ key }),
	});
	if (known.status === 403) {
		return;
	}
	if (!known.ok) {
		throw new Error(`The server said ${known.status}`);
	}
	return { config, server: { url, key } };
};
