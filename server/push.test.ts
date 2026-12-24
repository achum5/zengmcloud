import {
	createDecipheriv,
	createECDH,
	createPublicKey,
	hkdfSync,
	verify,
} from "node:crypto";
import { assert, test } from "vitest";
import { authorization, encrypt, isPhonePush, pushKey } from "./push.ts";

// RFC 8291, appendix A.
const PHONE = {
	endpoint: "https://fcm.googleapis.com/fcm/send/abc",
	p256dh:
		"BCVxsr7N_eNgVRqvHtD0zTZsEc6-VV-JvLexhqUzORcxaOzi6-AYWXvTBHm4bjyPjs7Vd8pZGH6SRpkNtoIAiw4",
	auth: "BTBZMqHH6r4Tts7J_aSIgg",
};

test("what is sent is as the standard has it", () => {
	const sent = encrypt("When I grow up, I want to be a watermelon", PHONE, {
		salt: Buffer.from("DGv6ra1nlYgDCS1FRnbzlw", "base64url"),
		privateKey: Buffer.from(
			"yfWPiYE-n46HLnH0KqZOF1fJJU3MYrct3AELtAQ-oRw",
			"base64url",
		),
	});
	assert.equal(
		sent.toString("base64url"),
		"DGv6ra1nlYgDCS1FRnbzlwAAEABBBP4z9KsN6nGRTbVYI_c7VJSPQTBtkgcy27mlmlMoZIIgDll6e3vCYLocInmYWAmS6TlzAC8wEqKK6PBru3jl7A_yl95bQpu6cVPTpK4Mqgkf1CXztLVBSt2Ks3oZwbuwXPXLWyouBWLVWGNWQexSgSxsj_Qulcy4a-fN",
	);
});

test("a device reads what is sent to it", () => {
	const device = createECDH("prime256v1");
	const p256dh = device.generateKeys("base64url");
	const auth = Buffer.alloc(16, 7);
	const text = "Zdravko Tešić is out for 3 weeks 🏀";
	const sent = encrypt(text, { p256dh, auth: auth.toString("base64url") });

	const [salt, theirs, body] = [
		sent.subarray(0, 16),
		sent.subarray(21, 86),
		sent.subarray(86),
	];
	const secret = hkdfSync(
		"sha256",
		device.computeSecret(theirs),
		auth,
		Buffer.concat([
			Buffer.from("WebPush: info\0"),
			device.getPublicKey(),
			theirs,
		]),
		32,
	);
	const derive = (info: string, length: number) =>
		Buffer.from(
			hkdfSync("sha256", Buffer.from(secret), salt, `${info}\0`, length),
		);
	const decipher = createDecipheriv(
		"aes-128-gcm",
		derive("Content-Encoding: aes128gcm", 16),
		derive("Content-Encoding: nonce", 12),
	);
	decipher.setAuthTag(body.subarray(-16));
	const read = Buffer.concat([
		decipher.update(body.subarray(0, -16)),
		decipher.final(),
	]);
	assert.equal(read.at(-1), 2);
	assert.equal(read.subarray(0, -1).toString("utf8"), text);
});

test("the server signs with the key devices subscribe with", () => {
	const now = Date.parse("2026-12-24T12:00:00Z");
	const header = authorization(
		PHONE.endpoint,
		"the owner's key",
		"https://example.com",
		now,
	);
	const [, said, signature, key] =
		/^vapid t=([\w-]+\.[\w-]+)\.([\w-]+), k=([\w-]+)$/.exec(header)!;
	assert.equal(key, pushKey("the owner's key"));
	assert.notEqual(key, pushKey("another"));
	const point = Buffer.from(key!, "base64url");
	assert(
		verify(
			"sha256",
			Buffer.from(said!),
			{
				key: createPublicKey({
					format: "jwk",
					key: {
						kty: "EC",
						crv: "P-256",
						x: point.subarray(1, 33).toString("base64url"),
						y: point.subarray(33).toString("base64url"),
					},
				}),
				dsaEncoding: "ieee-p1363",
			},
			Buffer.from(signature!, "base64url"),
		),
	);
	assert.deepEqual(
		JSON.parse(Buffer.from(said!.split(".")[1]!, "base64url").toString()),
		{
			aud: "https://fcm.googleapis.com",
			exp: now / 1000 + 12 * 60 * 60,
			sub: "https://example.com",
		},
	);
});

test("only a browser's own service is ever called", () => {
	assert(isPhonePush(PHONE));
	for (const endpoint of [
		"https://web.push.apple.com/QOh",
		"https://updates.push.services.mozilla.com/wpush/v2/gAAA",
		"https://wns2-by3p.notify.windows.com/w/?token=B",
	]) {
		assert(isPhonePush({ ...PHONE, endpoint }), endpoint);
	}
	for (const endpoint of [
		"http://fcm.googleapis.com/fcm/send/abc",
		"https://metadata.google.internal/computeMetadata/v1/",
		"https://fcm.googleapis.com.example.com/",
		"https://examplegoogleapis.com/",
		"https://169.254.169.254/",
		"https://fcm.googleapis.com:8080/",
		"not an address",
		undefined,
	]) {
		assert(!isPhonePush({ ...PHONE, endpoint }), endpoint);
	}
	assert(!isPhonePush({ ...PHONE, p256dh: "short" }));
	assert(!isPhonePush({ ...PHONE, auth: "short" }));
	assert(!isPhonePush(null));
});
