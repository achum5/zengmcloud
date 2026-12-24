// Google's own web addresses, called as the account the server runs as.

export type Google = {
	project: string;
	bucket: string;
	// Cloud Tasks: which queue, and the address it calls.
	queue: { location: string; name: string };
	wakeUrl: string;
	// Who Cloud Tasks calls as.
	account: string;
	// Where these are, when it isn't Google (the emulators).
	hosts?: { firestore?: string; storage?: string; tasks?: string };
};

export class GoogleError extends Error {
	readonly status: number;
	readonly body: string;

	constructor(what: string, status: number, body: string) {
		super(`${what}: ${status} ${body.slice(0, 300)}`);
		this.status = status;
		this.body = body;
	}
}

let token: { value: string; till: number } | undefined;
const accessToken = async () => {
	if (!token || token.till < Date.now() + 60_000) {
		const response = await fetch(
			"http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/token",
			{ headers: { "Metadata-Flavor": "Google" } },
		);
		const { access_token, expires_in } = (await response.json()) as any;
		token = { value: access_token, till: Date.now() + expires_in * 1000 };
	}
	return token.value;
};

// (One that never ends would keep the server up, which costs.)
const LONGEST_CALL_MS = 60_000;

export const call = async (
	base: string,
	local: boolean,
	path: string,
	init: {
		method?: string;
		body?: string | Uint8Array<ArrayBuffer>;
		type?: string;
	} = {},
) => {
	const response = await fetch(`${base}${path}`, {
		signal: AbortSignal.timeout(LONGEST_CALL_MS),
		method: init.method ?? (init.body === undefined ? "GET" : "POST"),
		body: init.body,
		headers: {
			Authorization: `Bearer ${local ? "owner" : await accessToken()}`,
			"Content-Type": init.type ?? "application/json",
		},
	});
	if (!response.ok) {
		throw new GoogleError(
			`${init.method ?? ""} ${path.slice(0, 120)}`,
			response.status,
			await response.text(),
		);
	}
	return response;
};

// Has Cloud Tasks call the server at a time. (Asked for twice by the same name,
// it comes once. A name it has had is refused for hours after.)
export const askForCall = async (
	{ project, queue: { location, name }, wakeUrl, account, hosts }: Google,
	path: string,
	at: number,
	taskName?: string,
) => {
	const queue = `projects/${project}/locations/${location}/queues/${name}`;
	const host = hosts?.tasks;
	try {
		await call(
			host ? `http://${host}` : "https://cloudtasks.googleapis.com",
			host !== undefined,
			`/v2/${queue}/tasks`,
			{
				body: JSON.stringify({
					task: {
						...(taskName === undefined
							? {}
							: { name: `${queue}/tasks/${taskName}` }),
						scheduleTime: new Date(at).toISOString(),
						dispatchDeadline: "1800s",
						httpRequest: {
							url: `${wakeUrl}${path}`,
							httpMethod: "POST",
							oidcToken: {
								serviceAccountEmail: account,
								audience: wakeUrl,
							},
						},
					},
				}),
			},
		);
	} catch (error) {
		if (!(error instanceof GoogleError && error.status === 409)) {
			throw error;
		}
	}
};

// The league's bucket in Cloud Storage.
export class Storage {
	private bucket: string;
	private host: string | undefined;

	constructor({ bucket, hosts }: Pick<Google, "bucket" | "hosts">) {
		this.bucket = bucket;
		this.host = hosts?.storage;
	}

	private call(path: string, init?: Parameters<typeof call>[3]) {
		return call(
			this.host ? `http://${this.host}` : "https://storage.googleapis.com",
			this.host !== undefined,
			path,
			init,
		);
	}

	private file(path: string) {
		return `/storage/v1/b/${this.bucket}/o/${encodeURIComponent(path)}`;
	}

	// (Undefined, from any of these: there's no such file.)
	private async ifThere<T>(what: Promise<T>) {
		try {
			return await what;
		} catch (error) {
			if (error instanceof GoogleError && error.status === 404) {
				return undefined;
			}
			throw error;
		}
	}

	async get(path: string) {
		const response = await this.ifThere(
			this.call(`${this.file(path)}?alt=media`),
		);
		return response && new Uint8Array(await response.arrayBuffer());
	}

	async has(path: string) {
		return (await this.ifThere(this.call(this.file(path)))) !== undefined;
	}

	async put(path: string, body: Uint8Array | string, type: string) {
		await this.call(
			`/upload/storage/v1/b/${this.bucket}/o?uploadType=media&name=${encodeURIComponent(path)}`,
			{ method: "POST", body: body as any, type },
		);
	}

	async list(prefix: string) {
		const names: string[] = [];
		let page = "";
		do {
			const response = await this.call(
				`/storage/v1/b/${this.bucket}/o?prefix=${encodeURIComponent(prefix)}${page && `&pageToken=${encodeURIComponent(page)}`}`,
			);
			const { items = [], nextPageToken } = (await response.json()) as any;
			names.push(...items.map(({ name }: { name: string }) => name));
			page = nextPageToken ?? "";
		} while (page);
		return names;
	}

	async drop(path: string) {
		await this.ifThere(this.call(this.file(path), { method: "DELETE" }));
	}
}
