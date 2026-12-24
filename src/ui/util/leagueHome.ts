import type { FirebaseConfig } from "../../common/firebaseConfig.ts";
import { isValidFirebaseConfig } from "../../common/syncInvite.ts";
import { safeLocalStorage } from "./safeLocalStorage.ts";

// WHERE A PERSON'S ONLINE LEAGUES LIVE: a free Google (Firebase) project of
// their own, set up once (components/LeagueHomeSetup.tsx) and used for every
// league they start. The game keeps none itself. Which one it is stays on this
// device, and goes along in each league's link.

const KEY = "leagueHome";
const SETTING_UP_KEY = "leagueHomeSettingUp";

const read = (key: string): FirebaseConfig | undefined => {
	try {
		const config = JSON.parse(safeLocalStorage.getItem(key) ?? "null");
		return isValidFirebaseConfig(config) ? config : undefined;
	} catch {}
};

export const getLeagueHome = () => read(KEY);

export const setLeagueHome = (config: FirebaseConfig) => {
	safeLocalStorage.setItem(KEY, JSON.stringify(config));
	safeLocalStorage.removeItem(SETTING_UP_KEY);
};

export const forgetLeagueHome = () => {
	safeLocalStorage.removeItem(KEY);
};

// One whose setup is under way: it takes trips to other pages, and on a phone
// this one can be gone by the time you're back.
export const getHomeSettingUp = () => read(SETTING_UP_KEY);

export const setHomeSettingUp = (config: FirebaseConfig | undefined) => {
	if (config) {
		safeLocalStorage.setItem(SETTING_UP_KEY, JSON.stringify(config));
	} else {
		safeLocalStorage.removeItem(SETTING_UP_KEY);
	}
};

export type HomeCheck = {
	// The details pasted are a project's.
	found: boolean;
	database: boolean;
	signIn: boolean;
	rules: boolean;
};

export const isHomeReady = ({ found, database, signIn, rules }: HomeCheck) =>
	found && database && signIn && rules;

// (One sign-in a visit: each makes an account in the project.)
const tokens = new Map<string, { idToken: string; uid: string }>();

const signIn = async ({ apiKey, projectId }: FirebaseConfig) => {
	const there = tokens.get(projectId);
	if (there) {
		return { there, problem: "" };
	}
	const response = await fetch(
		`https://identitytoolkit.googleapis.com/v1/accounts:signUp?key=${encodeURIComponent(apiKey)}`,
		{
			method: "POST",
			headers: { "Content-Type": "application/json" },
			body: JSON.stringify({ returnSecureToken: true }),
		},
	);
	const body = await response.json();
	if (!response.ok) {
		return { problem: String(body?.error?.message ?? response.status) };
	}
	const token = { idToken: body.idToken, uid: body.localId };
	tokens.set(projectId, token);
	return { there: token, problem: "" };
};

// How far a project's setup is, asked of the project itself: the same sign-in
// and the same kind of write a league makes, on a page of its own there.
export const checkLeagueHome = async (
	config: FirebaseConfig,
): Promise<HomeCheck> => {
	const { there, problem } = await signIn(config);
	const found =
		!/api[ _]key[ _]?(not[ _]valid|invalid)|api key not valid/i.test(problem);
	const documents = `https://firestore.googleapis.com/v1/projects/${encodeURIComponent(config.projectId)}/databases/(default)/documents`;
	const page = `${documents}/leagues/_setup/control/${there?.uid ?? "nobody"}`;
	const ask = (method: string, body?: unknown) =>
		fetch(`${page}?key=${encodeURIComponent(config.apiKey)}`, {
			method,
			headers: {
				"Content-Type": "application/json",
				...(there ? { Authorization: `Bearer ${there.idToken}` } : {}),
			},
			...(body ? { body: JSON.stringify(body) } : {}),
		});

	const looked = await ask("GET");
	const answer = looked.ok ? "" : await looked.text();
	// (With no database, that is what "does not exist", and the service may not
	// even be on. With one, nobody has written this page yet, or may read it.)
	const database =
		looked.ok ||
		(looked.status === 404 && !/does not exist/i.test(answer)) ||
		(looked.status === 403 &&
			!/SERVICE_DISABLED|has not been used/.test(answer));
	let rules = false;
	if (there && database && looked.status !== 403) {
		const wrote = await ask("PATCH", {
			fields: { holderId: { stringValue: there.uid } },
		});
		if (wrote.ok) {
			// (Google's "test mode" rules let everybody write, for 30 days.)
			const { status } = await fetch(
				`${page}?key=${encodeURIComponent(config.apiKey)}`,
			);
			rules = status === 403;
			await ask("DELETE");
		}
	}
	return { found, database, signIn: there !== undefined, rules };
};
