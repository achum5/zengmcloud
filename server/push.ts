// A NOTIFICATION ON A PHONE, sent by the server itself: standard Web Push,
// which every browser's own service takes from whoever has the subscription a
// device made for them. No account anywhere, and nothing it costs.
//
// The server is known to those services by a key pair of its own (VAPID, RFC
// 8292), worked out from the key it already has: a device subscribes with the
// public half, and only the other can send to it. What is in one, only the
// device can read (RFC 8291).

import {
	createCipheriv,
	createECDH,
	createHmac,
	createPrivateKey,
	hkdfSync,
	randomBytes,
	sign,
} from "node:crypto";
import type { PhonePush } from "../src/common/leagueServer.ts";

export type Push = {
	title: string;
	body: string;
	// The page it leads to, in the league.
	path?: string;
	// It takes the place of the last one with the same.
	tag?: string;
};

const CURVE = "prime256v1";

const pairs = new Map<string, { publicKey: Buffer; privateKey: Buffer }>();
const pairOf = (ownerKey: string) => {
	let pair = pairs.get(ownerKey);
	for (let i = 0; !pair; i++) {
		const ecdh = createECDH(CURVE);
		try {
			// (One in four billion numbers of this size isn't a key.)
			ecdh.setPrivateKey(
				createHmac("sha256", ownerKey).update(`web push ${i}`).digest(),
			);
			pair = {
				publicKey: ecdh.getPublicKey(),
				privateKey: ecdh.getPrivateKey(),
			};
		} catch {
			continue;
		}
		pairs.set(ownerKey, pair);
	}
	return pair;
};

// What a device subscribes with.
export const pushKey = (ownerKey: string) =>
	pairOf(ownerKey).publicKey.toString("base64url");

// Where browsers have theirs. (The server calls nobody else's address on a
// device's word for it.)
const SERVICES =
	/(?:^|\.)(?:googleapis\.com|google\.com|mozilla\.com|mozaws\.net|windows\.com|apple\.com)$/;
const isPoint = (key: unknown) =>
	typeof key === "string" && Buffer.from(key, "base64url").length === 65;

export const isPhonePush = (value: any): value is PhonePush => {
	if (
		typeof value?.endpoint !== "string" ||
		value.endpoint.length > 1000 ||
		!isPoint(value.p256dh) ||
		typeof value.auth !== "string" ||
		Buffer.from(value.auth, "base64url").length !== 16
	) {
		return false;
	}
	const url = URL.parse(value.endpoint);
	return (
		url?.protocol === "https:" && url.port === "" && SERVICES.test(url.hostname)
	);
};

const RECORD_SIZE = 4096;
// (What a service takes at the most is that, with all that goes with it.)
export const LONGEST_PUSH = 3800;

// `once`: what is random about it.
export const encrypt = (
	text: string,
	{ p256dh, auth }: Pick<PhonePush, "p256dh" | "auth">,
	once: { salt: Buffer; privateKey?: Buffer } = { salt: randomBytes(16) },
) => {
	const theirs = Buffer.from(p256dh, "base64url");
	const ecdh = createECDH(CURVE);
	if (once.privateKey) {
		ecdh.setPrivateKey(once.privateKey);
	} else {
		ecdh.generateKeys();
	}
	const ours = ecdh.getPublicKey();
	const derive = (
		key: Uint8Array,
		salt: Uint8Array,
		info: Uint8Array,
		length: number,
	) => Buffer.from(hkdfSync("sha256", key, salt, info, length));
	const secret = derive(
		ecdh.computeSecret(theirs),
		Buffer.from(auth, "base64url"),
		Buffer.concat([Buffer.from("WebPush: info\0"), theirs, ours]),
		32,
	);
	const { salt } = once;
	const cipher = createCipheriv(
		"aes-128-gcm",
		derive(secret, salt, Buffer.from("Content-Encoding: aes128gcm\0"), 16),
		derive(secret, salt, Buffer.from("Content-Encoding: nonce\0"), 12),
	);
	const size = Buffer.alloc(4);
	size.writeUInt32BE(RECORD_SIZE);
	return Buffer.concat([
		salt,
		size,
		Buffer.from([ours.length]),
		ours,
		cipher.update(text, "utf8"),
		// (The last record there is.)
		cipher.update(Buffer.from([2])),
		cipher.final(),
		cipher.getAuthTag(),
	]);
};

const GOOD_FOR_MS = 12 * 60 * 60_000;
export const authorization = (
	endpoint: string,
	ownerKey: string,
	// Who a service could turn to about it.
	site: string,
	now = Date.now(),
) => {
	const { publicKey, privateKey } = pairOf(ownerKey);
	const coordinate = (from: number) =>
		publicKey.subarray(from, from + 32).toString("base64url");
	const key = createPrivateKey({
		format: "jwk",
		key: {
			kty: "EC",
			crv: "P-256",
			x: coordinate(1),
			y: coordinate(33),
			d: privateKey.toString("base64url").padStart(43, "A"),
		},
	});
	const said = [
		{ typ: "JWT", alg: "ES256" },
		{
			aud: new URL(endpoint).origin,
			exp: Math.floor((now + GOOD_FOR_MS) / 1000),
			sub: site,
		},
	]
		.map((part) => Buffer.from(JSON.stringify(part)).toString("base64url"))
		.join(".");
	const signature = sign("sha256", Buffer.from(said), {
		key,
		dsaEncoding: "ieee-p1363",
	}).toString("base64url");
	return `vapid t=${said}.${signature}, k=${publicKey.toString("base64url")}`;
};

const LONGEST_MS = 10_000;

// `for`: how long it's still news, for a phone that is off. "gone": the device
// has none any more.
export const sendPush = async (
	push: Push,
	phone: PhonePush,
	{
		ownerKey,
		site,
		forMs,
		urgent = false,
	}: { ownerKey: string; site: string; forMs: number; urgent?: boolean },
): Promise<"sent" | "gone" | "failed"> => {
	try {
		const response = await fetch(phone.endpoint, {
			method: "POST",
			redirect: "error",
			signal: AbortSignal.timeout(LONGEST_MS),
			headers: {
				Authorization: authorization(phone.endpoint, ownerKey, site),
				"Content-Encoding": "aes128gcm",
				"Content-Type": "application/octet-stream",
				TTL: String(Math.max(0, Math.round(forMs / 1000))),
				Urgency: urgent ? "high" : "normal",
			},
			// (As public/firebase-messaging-sw.js reads them all.)
			body: encrypt(JSON.stringify({ data: push }), phone),
		});
		await response.body?.cancel();
		return response.ok
			? "sent"
			: response.status === 404 || response.status === 410
				? "gone"
				: "failed";
	} catch {
		return "failed";
	}
};
