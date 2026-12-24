import { firebaseConfig } from "../../common/firebaseConfig.ts";

// A LOG SENT, NOT PASTED: put up whole in the game's own Firestore, under a
// code made for it - the code is what is passed on, and the log is read by it.
// (public/firestore.rules `logs`: opened by its code, listed by nothing.) By
// Firestore's plain web interface, not its library: that is the worker's, for a
// room, and this is to work whatever state that is in.

// (No I, L, O, U, 0 or 1: none taken for another where one is read out.)
const LETTERS = "ABCDEFGHJKMNPQRSTVWXYZ23456789";
const LENGTH = 8;
export const newLogCode = () => {
	const some = crypto.getRandomValues(new Uint32Array(LENGTH));
	return Array.from(some, (n) => LETTERS[n % LETTERS.length]).join("");
};

const DOCUMENTS = `https://firestore.googleapis.com/v1/projects/${firebaseConfig.projectId}/databases/(default)/documents`;

const ask = async (
	url: string,
	init: NonNullable<Parameters<typeof fetch>[1]>,
) => {
	const response = await fetch(url, {
		...init,
		headers: { "Content-Type": "application/json", ...init.headers },
	});
	if (!response.ok) {
		throw new Error(`Sending the log: ${response.status}`);
	}
	return response;
};

// THE ONES SENT FROM THIS DEVICE, taken down again once this old, as the next
// is sent.
const SENT_KEY = "logsSent";
const KEPT_MS = 14 * 24 * 60 * 60_000;
type Sent = { code: string; at: number };
const sentBefore = (): Sent[] => {
	try {
		const v = JSON.parse(localStorage.getItem(SENT_KEY) ?? "[]") as unknown;
		return Array.isArray(v)
			? v.filter(
					(s): s is Sent =>
						typeof s?.code === "string" && typeof s.at === "number",
				)
			: [];
	} catch {
		return [];
	}
};
const keepSent = (sent: Sent[]) => {
	try {
		localStorage.setItem(SENT_KEY, JSON.stringify(sent));
	} catch {
		// (Nowhere to keep it: it stays up.)
	}
};

export const sendLog = async (code: string, text: string) => {
	const signedIn = await ask(
		`https://identitytoolkit.googleapis.com/v1/accounts:signUp?key=${firebaseConfig.apiKey}`,
		{ method: "POST", body: JSON.stringify({ returnSecureToken: true }) },
	);
	const { idToken } = (await signedIn.json()) as { idToken: string };
	const headers = { Authorization: `Bearer ${idToken}` };
	const now = Date.now();
	await ask(`${DOCUMENTS}/logs?documentId=${code}`, {
		method: "POST",
		headers,
		body: JSON.stringify({
			fields: {
				at: { integerValue: String(now) },
				text: { stringValue: text },
			},
		}),
	});
	const sent = sentBefore();
	const old = sent.filter(({ at }) => now - at > KEPT_MS);
	keepSent([...sent.filter((s) => !old.includes(s)), { code, at: now }]);
	for (const { code: gone } of old) {
		ask(`${DOCUMENTS}/logs/${gone}`, { method: "DELETE", headers }).catch(
			() => {},
		);
	}
};
