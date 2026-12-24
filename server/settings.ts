// What the server is told as it is put on: its environment.

import type { Google } from "./googleCalls.ts";

const env = (name: string) => {
	const value = process.env[name];
	if (!value) {
		throw new Error(`${name} isn't set`);
	}
	return value;
};

export const local = process.env.LOCAL_FIRESTORE !== undefined;

export const google: Google = {
	project: env("GOOGLE_CLOUD_PROJECT"),
	bucket: env("COPIES_BUCKET"),
	queue: { location: env("QUEUE_LOCATION"), name: env("QUEUE_NAME") },
	wakeUrl: env("WAKE_URL"),
	account: env("SERVICE_ACCOUNT"),
	hosts: local
		? {
				firestore: env("LOCAL_FIRESTORE"),
				storage: env("LOCAL_STORAGE"),
				tasks: env("LOCAL_TASKS"),
			}
		: undefined,
};

// Where the game is played, and its updates are.
export const site = env("GAME_SITE");
// (Cloud Run's own name for this server.)
export const service = process.env.K_SERVICE ?? "server";
// The most it may cost in a month, in dollars, and since when that counts.
export const cost =
	process.env.COST_LIMIT && !local
		? {
				limit: Number(env("COST_LIMIT")),
				from: Date.parse(env("COST_SINCE")),
			}
		: undefined;
// What the owner's own devices start leagues on it with.
export const ownerKey = env("OWNER_KEY");
