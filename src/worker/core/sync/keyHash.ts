import { deviceIdFrom } from "../../../common/leaguePeople.ts";

const sha256 = async (text: string) =>
	new Uint8Array(
		await crypto.subtle.digest("SHA-256", new TextEncoder().encode(text)),
	);

// A key as the league's server knows it (server/key.ts).
export const hashOf = async (key: string) =>
	[...(await sha256(key))]
		.map((byte) => byte.toString(16).padStart(2, "0"))
		.join("");

// The ID its screen shows (common/leaguePeople.ts), as the server makes it of
// the uid itself.
export const deviceIdOf = async (uid: string) =>
	deviceIdFrom(await sha256(uid));
