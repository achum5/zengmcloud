// A delta's chunks read over plain HTTPS (Firestore's REST API) instead of the
// SDK's streaming channel.
//
// Every catch-up stall in the field captures has the same shape: one read on
// the SDK channel never comes back, the walk sits on it for the full timeout,
// and the cure is tearing the channel down. A plain request does not ride
// that channel, so it can fetch the same document while the channel is stuck.
// Committed delta chunks are immutable, so either copy is the same data.
//
// Same security rules as the SDK: the request carries the signed-in user's ID
// token, and control docs are readable by any signed-in user.

type RestValue = {
	stringValue?: string;
	integerValue?: string;
	doubleValue?: number;
	booleanValue?: boolean;
	nullValue?: null;
	mapValue?: { fields?: Record<string, RestValue> };
	arrayValue?: { values?: RestValue[] };
};

// One field's value, as the SDK would hand it back. Undefined for the types
// nothing read this way carries (timestamps, references, bytes).
const fromRestValue = (value: RestValue | undefined): unknown => {
	if (typeof value?.stringValue === "string") {
		return value.stringValue;
	}
	if (typeof value?.integerValue === "string") {
		return Number(value.integerValue);
	}
	if (typeof value?.doubleValue === "number") {
		return value.doubleValue;
	}
	if (typeof value?.booleanValue === "boolean") {
		return value.booleanValue;
	}
	if (value && "nullValue" in value) {
		return null;
	}
	if (value?.mapValue) {
		return fromRestFields(value.mapValue);
	}
	if (value?.arrayValue) {
		return (value.arrayValue.values ?? []).map(fromRestValue);
	}
	return undefined;
};

// A document's fields as plain values (maps and lists included). Anything
// else (timestamps) is left out - nothing here reads them.
export const fromRestFields = (doc: unknown): Record<string, unknown> => {
	const fields = (doc as { fields?: Record<string, RestValue> } | undefined)
		?.fields;
	const out: Record<string, unknown> = {};
	if (!fields || typeof fields !== "object") {
		return out;
	}
	for (const [key, value] of Object.entries(fields)) {
		const plain = fromRestValue(value);
		if (plain !== undefined) {
			out[key] = plain;
		}
	}
	return out;
};

// One document's fields over plain HTTPS - `path` from the database root,
// each segment encoded here - or undefined for anything but a document that is
// there to read (missing, refused, a network failure). Same security rules as
// the SDK read it stands in for.
export const fetchDocOverRest = async ({
	projectId,
	path,
	token,
	fetchFn = fetch,
	signal,
}: {
	projectId: string;
	path: string[];
	token: string;
	fetchFn?: typeof fetch;
	signal?: AbortSignal;
}): Promise<Record<string, unknown> | undefined> => {
	const url = `https://firestore.googleapis.com/v1/projects/${encodeURIComponent(
		projectId,
	)}/databases/(default)/documents/${path.map(encodeURIComponent).join("/")}`;
	const response = await fetchFn(url, {
		headers: { Authorization: `Bearer ${token}` },
		signal,
	});
	if (!response.ok) {
		return undefined;
	}
	return fromRestFields(await response.json());
};

// The same read, for a caller that must tell "not there" from "no answer":
// null for a document that doesn't exist, and a throw for anything else that
// isn't the document (refused, a server error, the network).
export const readDocOverRest = async ({
	projectId,
	path,
	token,
	fetchFn = fetch,
	signal,
}: {
	projectId: string;
	path: string[];
	token: string;
	fetchFn?: typeof fetch;
	signal?: AbortSignal;
}): Promise<Record<string, unknown> | null> => {
	const url = `https://firestore.googleapis.com/v1/projects/${encodeURIComponent(
		projectId,
	)}/databases/(default)/documents/${path.map(encodeURIComponent).join("/")}`;
	const response = await fetchFn(url, {
		headers: { Authorization: `Bearer ${token}` },
		signal,
	});
	if (response.status === 404) {
		return null;
	}
	if (!response.ok) {
		throw new Error(`REST read ${response.status}`);
	}
	return fromRestFields(await response.json());
};

export type RestDelta = {
	serialized: string;
	authorId: string;
	action: string;
	at: number;
};

// Undefined for anything short of a whole, consistent payload: a missing
// chunk, a refused request, chunks from two different writers. The caller
// treats that as "no rescue" and goes on waiting for the SDK read.
export const fetchDeltaOverRest = async ({
	projectId,
	code,
	token,
	version,
	docId,
	fetchFn = fetch,
	signal,
}: {
	projectId: string;
	code: string;
	token: string;
	version: number;
	docId: (version: number, index: number) => string;
	fetchFn?: typeof fetch;
	signal?: AbortSignal;
}): Promise<RestDelta | undefined> => {
	const base = `https://firestore.googleapis.com/v1/projects/${encodeURIComponent(
		projectId,
	)}/databases/(default)/documents/leagues/${encodeURIComponent(code)}/control/`;
	const get = async (index: number) => {
		const response = await fetchFn(base + docId(version, index), {
			headers: { Authorization: `Bearer ${token}` },
			signal,
		});
		if (!response.ok) {
			return undefined;
		}
		return fromRestFields(await response.json());
	};

	const head = await get(0);
	if (
		!head ||
		typeof head.data !== "string" ||
		typeof head.chunkCount !== "number" ||
		!(head.chunkCount >= 1) ||
		(head.version !== undefined && head.version !== version)
	) {
		return undefined;
	}
	const rest = await Promise.all(
		Array.from({ length: head.chunkCount - 1 }, (_, i) => get(i + 1)),
	);
	let serialized = head.data;
	for (const chunk of rest) {
		// Same agreement the SDK read demands: one writer, one chunk count.
		if (
			!chunk ||
			typeof chunk.data !== "string" ||
			chunk.authorId !== head.authorId ||
			chunk.chunkCount !== head.chunkCount
		) {
			return undefined;
		}
		serialized += chunk.data;
	}
	return {
		serialized,
		authorId: typeof head.authorId === "string" ? head.authorId : "",
		action: typeof head.action === "string" ? head.action : "",
		at: typeof head.at === "number" ? head.at : 0,
	};
};
