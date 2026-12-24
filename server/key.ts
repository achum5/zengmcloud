// The keys a device sends with what it asks for: a commissioner's, whose hash
// the room keeps, and the server's owner's.

import { createHash, timingSafeEqual } from "node:crypto";

export const hashOfKey = (key: string) =>
	createHash("sha256").update(key).digest("hex");

export const isCommissioner = (key: unknown, hash: string | undefined) =>
	hash !== undefined && typeof key === "string" && hashOfKey(key) === hash;

export const isOwner = (key: unknown, ownerKey: string) =>
	typeof key === "string" &&
	timingSafeEqual(
		Buffer.from(hashOfKey(key)),
		Buffer.from(hashOfKey(ownerKey)),
	);
