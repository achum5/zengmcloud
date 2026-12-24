// The trial's project, for the programs that play its GMs and check on it.
// They run on GitHub as the project's deployer (GOOGLE_TOKEN), or here against
// the emulators (LOCAL=1).

import type { ServerCall, ServerOrder } from "../../src/common/leagueServer.ts";
import {
	compressSerialized,
	serializeChangeset,
} from "../../src/worker/core/sync/serialize.ts";
import type { Google } from "../googleCalls.ts";

const env = (name: string) => {
	const value = process.env[name];
	if (!value) {
		throw new Error(`${name} isn't set`);
	}
	return value;
};

export const local = process.env.LOCAL === "1";
const project = local ? "demo-zengm" : env("PROJECT");
export const google: Google = {
	project,
	bucket: local ? (process.env.BUCKET ?? "copies") : env("BUCKET"),
	queue: { location: "", name: "" },
	wakeUrl: env("WAKE_URL"),
	account: "",
	hosts: local
		? { firestore: "127.0.0.1:8080", storage: "127.0.0.1:9199" }
		: undefined,
};

const ownerToken = () => (local ? "owner" : env("GOOGLE_TOKEN"));

// (The server asks Google's own machine who it is. There is none here.)
if (!local) {
	const realFetch = globalThis.fetch;
	globalThis.fetch = (async (input: any, init?: any) =>
		String(input).startsWith("http://metadata.google.internal/")
			? Response.json({ access_token: ownerToken(), expires_in: 3600 })
			: realFetch(input, init)) as typeof fetch;
}

export const documents = `projects/${project}/databases/(default)/documents`;
const firestoreBase = local
	? "http://127.0.0.1:8080/v1"
	: "https://firestore.googleapis.com/v1";
const storageBase = local
	? "http://127.0.0.1:9199"
	: "https://storage.googleapis.com";

const send = async (
	url: string,
	token: string,
	init: { method?: string; body?: unknown } = {},
) => {
	const raw = init.body instanceof Uint8Array;
	const response = await fetch(url, {
		method: init.method ?? (init.body === undefined ? "GET" : "POST"),
		headers: {
			Authorization: `Bearer ${token}`,
			"Content-Type": raw ? "application/gzip" : "application/json",
		},
		body: raw
			? (init.body as Uint8Array<ArrayBuffer>)
			: init.body === undefined
				? undefined
				: JSON.stringify(init.body),
	});
	const text = await response.text();
	if (!response.ok) {
		throw new Error(`${url.slice(0, 160)}: ${response.status} ${text}`);
	}
	return text === "" ? undefined : (JSON.parse(text) as any);
};

export const asOwner = {
	firestore: (path: string, init?: { method?: string; body?: unknown }) =>
		send(`${firestoreBase}/${path}`, ownerToken(), init),
	upload: (path: string, body: Uint8Array) =>
		send(
			`${storageBase}/upload/storage/v1/b/${google.bucket}/o?uploadType=media&name=${encodeURIComponent(path)}`,
			ownerToken(),
			{ body },
		),
};

const DOOR_EVERY_MS = 2300;

// A GM's device: signed in as the game signs one in, with nothing but what the
// room's rules let it do.
export const device = async () => {
	const signIn = await send(
		`${local ? "http://127.0.0.1:9099/identitytoolkit.googleapis.com" : "https://identitytoolkit.googleapis.com"}/v1/accounts:signUp?key=${local ? "key" : env("API_KEY")}`,
		"",
		{ body: { returnSecureToken: true } },
	);
	const token = signIn.idToken as string;
	const uid = signIn.localId as string;
	// What it asks the league's server, stamped with Google's time. Whoever has
	// no part in it has one place to ask from, for one thing at a time. (Past
	// the rules: to see what the server says to what they stop.)
	const door = `door_${uid}`;
	let lastAtDoor = 0;
	const order = async (
		code: string,
		{ tid, name, param, key }: ServerOrder,
		isPastRules = false,
	) => {
		const isAtDoor = name === "hello" || name === "password";
		const id = isAtDoor ? door : crypto.randomUUID();
		if (isAtDoor) {
			const wait = lastAtDoor + DOOR_EVERY_MS - Date.now();
			lastAtDoor = Date.now() + Math.max(0, wait);
			await new Promise((resolve) => {
				setTimeout(resolve, Math.max(0, wait));
			});
		}
		const by = isPastRules ? ownerToken() : token;
		await send(`${firestoreBase}/${documents}:commit`, by, {
			body: {
				writes: [
					{
						update: {
							name: `${documents}/leagues/${code}/orders/${id}`,
							fields: {
								tid: { integerValue: String(tid) },
								name: { stringValue: name },
								param: { stringValue: JSON.stringify(param) },
								...(key === undefined ? {} : { key: { stringValue: key } }),
								uid: { stringValue: uid },
								answer: { nullValue: null },
							},
						},
						updateTransforms: [
							{ fieldPath: "at", setToServerValue: "REQUEST_TIME" },
						],
						...(isAtDoor ? {} : { currentDocument: { exists: false } }),
					},
				],
			},
		});
		return id;
	};
	return {
		uid,
		order,
		// Straight to the room, as only its rules can stop.
		firestore: (path: string, init?: { method?: string; body?: unknown }) =>
			send(`${firestoreBase}/${path}`, token, init),
		// One of the game's own calls (../calls.ts), with the key of whoever makes
		// it.
		call: async (
			code: string,
			call: ServerCall,
			key?: string,
			isPastRules?: boolean,
		) =>
			order(
				code,
				{
					tid: call.tid,
					name: "call",
					param: await compressSerialized(serializeChangeset(call as any)),
					key,
				},
				isPastRules,
			),
		// How long the answer to the wake-up took, and what the server says it did.
		wake: async (code: string) => {
			const started = performance.now();
			// (A call that doesn't get through is made again: nothing else would
			// tell the server before its next tip.)
			for (let tries = 1; ; tries++) {
				try {
					const report = await send(`${google.wakeUrl}/wake/${code}`, token, {
						method: "POST",
					});
					return {
						ms: Math.round(performance.now() - started),
						report,
						tries,
					};
				} catch (error) {
					if (tries >= 8) {
						throw error;
					}
					await new Promise((resolve) => {
						setTimeout(resolve, 500 * 2 ** (tries - 1));
					});
				}
			}
		},
	};
};
