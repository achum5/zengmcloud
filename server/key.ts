// The key a commissioner's device sends with what it asks for: the room keeps
// its hash.

import { createHash } from "node:crypto";

export const hashOfKey = (key: string) =>
	createHash("sha256").update(key).digest("hex");

export const isCommissioner = (
	key: string | undefined,
	hash: string | undefined,
) => hash !== undefined && key !== undefined && hashOfKey(key) === hash;
