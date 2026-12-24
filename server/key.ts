// What a device proves with who it is: its own key, whose hash is kept with
// the person it's of, a password somebody gave its owner, or the key of the
// server's owner.

import { createHash, createHmac, timingSafeEqual } from "node:crypto";
import { deviceIdFrom } from "../src/common/leaguePeople.ts";

export const hashOfKey = (key: string) =>
	createHash("sha256").update(key).digest("hex");

export const isOwner = (key: unknown, ownerKey: string) =>
	typeof key === "string" &&
	timingSafeEqual(
		Buffer.from(hashOfKey(key)),
		Buffer.from(hashOfKey(ownerKey)),
	);

// (A password is short enough to try them all, for whoever got to see its
// hash: not without the server's key as well.)
export const hashOfPassword = (password: string, ownerKey: string) =>
	createHmac("sha256", ownerKey).update(password).digest("hex");

export const deviceIdOf = (uid: string) =>
	deviceIdFrom(createHash("sha256").update(uid).digest());
