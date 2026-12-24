// Who may wake the server: Cloud Tasks (as this project's own account), and
// anybody signed in to this project's Firebase, as every GM's device is. All a
// call can do is have it look at what is due - what a GM may do is for the
// room's rules and orders.ts - so this only keeps strangers from running it up.

import { createPublicKey, verify } from "node:crypto";

const KEYS = {
	"https://accounts.google.com": "https://www.googleapis.com/oauth2/v3/certs",
	firebase:
		"https://www.googleapis.com/service_accounts/v1/jwk/securetoken@system.gserviceaccount.com",
};

const cached = new Map<string, { keys: any[]; till: number }>();
const keyFor = async (url: string, kid: string) => {
	let known = cached.get(url);
	if (!known || known.till < Date.now()) {
		const { keys } = (await (
			await fetch(url, { signal: AbortSignal.timeout(10_000) })
		).json()) as any;
		known = { keys, till: Date.now() + 60 * 60_000 };
		cached.set(url, known);
	}
	return known.keys.find((key) => key.kid === kid);
};

const part = (text: string | undefined) =>
	JSON.parse(Buffer.from(text ?? "", "base64url").toString("utf8"));

export const mayWake = async (
	authorization: string | undefined,
	{
		project,
		wakeUrl,
		account,
	}: { project: string; wakeUrl: string; account: string },
): Promise<boolean> => {
	try {
		const [head, body, signature] = /^Bearer (.+)$/
			.exec(authorization ?? "")![1]!
			.split(".");
		const { alg, kid } = part(head);
		const claims = part(body);
		if (alg !== "RS256" || !(claims.exp * 1000 > Date.now())) {
			return false;
		}
		let url: string;
		if (claims.iss === `https://securetoken.google.com/${project}`) {
			if (claims.aud !== project || !claims.sub) {
				return false;
			}
			url = KEYS.firebase;
		} else if (claims.iss === "https://accounts.google.com") {
			if (
				claims.aud !== wakeUrl ||
				claims.email !== account ||
				claims.email_verified !== true
			) {
				return false;
			}
			url = KEYS["https://accounts.google.com"];
		} else {
			return false;
		}
		const jwk = await keyFor(url, kid);
		return (
			jwk !== undefined &&
			verify(
				"RSA-SHA256",
				Buffer.from(`${head}.${body}`),
				createPublicKey({ key: jwk, format: "jwk" }),
				Buffer.from(signature!, "base64url"),
			)
		);
	} catch {
		return false;
	}
};
