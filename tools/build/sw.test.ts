import { createHash } from "node:crypto";
import vm from "node:vm";
import { rolldown } from "rolldown";
import { beforeAll, beforeEach, describe, expect, test } from "vitest";

// public/sw.js itself, run against a pretend site and a pretend Cache Storage
// that every version's service worker shares, as on a real device.

const ORIGIN = "https://game.test";

type Build = Record<string, string>;
const page = (version: string) => `<title>${version}</title>`;
const makeBuild = (version: string): Build => ({
	"/gen/shared.js": "shared",
	[`/gen/ui-${version}.js`]: version,
	"/img/logo.svg": `<svg>${version}</svg>`,
	"/index.html": page(version),
});
const sri = (text: string) =>
	`sha384-${createHash("sha384").update(text).digest("base64")}`;

type Input = string | URL | Request;
type Init = ConstructorParameters<typeof Request>[1];

// (Node's own takes only full addresses.)
class SwRequest extends Request {
	constructor(input: Input, init?: Init) {
		super(input instanceof Request ? input : urlOf(input), init);
	}
}
class FetchEvent {}

let code: string;
beforeAll(async () => {
	const bundle = await rolldown({
		input: "public/sw.js",
		transform: { define: { "process.env.NODE_ENV": '"production"' } },
	});
	const { output } = await bundle.generate({ format: "iife" });
	code = output[0].code;
}, 30_000);

let live: Build;
let online: boolean;
let windows: number;
let stored: Map<string, Response>;
let beforeFetch: ((path: string) => unknown) | undefined;

const urlOf = (request: Input) =>
	new URL(request instanceof Request ? request.url : request, ORIGIN).href;

// The site, with vercel.json's catch-all, and the browser's integrity check.
const siteFetch = async (input: Input, init?: Init) => {
	const request =
		input instanceof Request ? input : new Request(urlOf(input), init);
	const path = new URL(request.url).pathname;
	beforeFetch?.(path);
	const found = path in live;
	const body = found ? live[path]! : live["/index.html"]!;
	if (!online || (request.integrity && request.integrity !== sri(body))) {
		throw new TypeError("Load failed");
	}
	const type =
		!found || path.endsWith(".html")
			? "text/html"
			: path.endsWith(".js")
				? "application/javascript"
				: "image/svg+xml";
	return new Response(body, { headers: { "content-type": type } });
};

const cache = {
	match: async (request: Input) => stored.get(urlOf(request))?.clone(),
	put: async (request: Input, response: Response) => {
		stored.set(urlOf(request), response);
	},
	keys: async () => [...stored.keys()].map((url) => new Request(url)),
	delete: async (request: Input) => stored.delete(urlOf(request)),
};

type Registration = {
	scope: string;
	installing: unknown;
	waiting: unknown;
	active: unknown;
};

const start = (build: Build, registration: Registration) => {
	const listeners: Record<string, ((event: any) => void)[]> = {};
	let skipped = false;
	const manifest = Object.entries(build).map(([path, text]) => ({
		url: path,
		revision: path.startsWith("/gen/") ? null : sri(text),
		integrity: sri(text),
	}));
	const self: any = {
		Request: SwRequest,
		FetchEvent,
		Response,
		URL,
		crypto,
		btoa,
		setTimeout,
		console,
		fetch: siteFetch,
		caches: { open: async () => cache, match: cache.match },
		location: new URL(`${ORIGIN}/sw.js`),
		registration,
		clients: {
			claim: async () => {},
			matchAll: async () => Array.from({ length: windows }),
		},
		skipWaiting: async () => {
			skipped = true;
		},
		addEventListener: (type: string, fn: (event: any) => void) => {
			(listeners[type] ??= []).push(fn);
		},
	};
	self.self = self;
	vm.runInNewContext(
		code.replace("self.__WB_MANIFEST", JSON.stringify(manifest)),
		self,
	);

	const emit = async (type: string, extra: object = {}) => {
		const waits: Promise<unknown>[] = [];
		let answer: Promise<Response> | undefined;
		const event = {
			type,
			waitUntil: (promise: Promise<unknown>) => {
				// (Awaited below, in turn.)
				promise.catch(() => {});
				waits.push(promise);
			},
			respondWith: (promise: Promise<Response>) => {
				answer = promise;
			},
			...extra,
		};
		for (const fn of listeners[type] ?? []) {
			fn(event);
		}
		const response = await answer;
		for (const wait of waits) {
			await wait;
		}
		return response;
	};

	return {
		install: () => emit("install"),
		activate: () => emit("activate"),
		skipped: () => skipped,
		get: (path: string) => emit("fetch", { request: new SwRequest(path) }),
		// (Node won't make a request of mode "navigate" itself.)
		open: async (path: string) => {
			const request = new Proxy(new SwRequest(path), {
				get: (target, key) => {
					const value = Reflect.get(target, key, target);
					return key === "mode"
						? "navigate"
						: typeof value === "function"
							? value.bind(target)
							: value;
				},
			});
			return (await emit("fetch", { request }))!;
		},
	};
};

const drop = (path: string) => {
	for (const url of stored.keys()) {
		if (new URL(url).pathname === path) {
			stored.delete(url);
		}
	}
};
const paths = () => [...stored.keys()].map((url) => new URL(url).pathname);

describe("the offline copy (public/sw.js)", () => {
	let registration: Registration;

	beforeEach(() => {
		live = makeBuild("A");
		online = true;
		windows = 1;
		stored = new Map();
		beforeFetch = undefined;
		registration = {
			scope: `${ORIGIN}/`,
			installing: null,
			waiting: null,
			active: null,
		};
	});

	const installed = async (version = "A") => {
		live = makeBuild(version);
		const sw = start(live, registration);
		await sw.install();
		await sw.activate();
		registration.active = sw;
		return sw;
	};

	test("the saved page opens every address, offline too", async () => {
		const sw = await installed();
		online = false;
		for (const path of ["/", "/l/1/roster"]) {
			expect(await (await sw.open(path)).text()).toBe(page("A"));
		}
	});

	test("the saved page lost: the site's opens, whatever version is live", async () => {
		const sw = await installed();
		drop("/index.html");
		live = makeBuild("B");
		for (const path of ["/", "/index.html", "/l/1/roster"]) {
			expect(await (await sw.open(path)).text()).toBe(page("B"));
		}
		// ...and another version's page is never kept as this one's
		expect(paths()).not.toContain("/index.html");

		live = makeBuild("A");
		expect(await (await sw.open("/")).text()).toBe(page("A"));
		expect(paths()).toContain("/index.html");
	});

	test("no saved page and no site: a page with Reload, not an error", async () => {
		const sw = await installed();
		drop("/index.html");
		online = false;
		const response = await sw.open("/");
		expect(response.headers.get("content-type")).toContain("text/html");
		expect(await response.text()).toContain("Reload");
	});

	test("another saved file lost: the site's is served", async () => {
		const sw = await installed();
		drop("/img/logo.svg");
		live = makeBuild("B");
		expect(await (await sw.get("/img/logo.svg"))!.text()).toBe("<svg>B</svg>");
		expect(paths()).not.toContain("/img/logo.svg");
	});

	test("a version taking over leaves a newer one's files alone", async () => {
		await installed("A");
		live = makeBuild("B");
		const b = start(live, registration);
		await b.install();
		live = makeBuild("C");
		const c = start(live, registration);
		await c.install();

		registration.waiting = c;
		await b.activate();
		expect(paths()).toContain("/gen/ui-C.js");

		registration.waiting = null;
		await c.activate();
		live = makeBuild("D");
		expect(await (await c.open("/")).text()).toBe(page("C"));
		expect(paths().sort()).toEqual(Object.keys(makeBuild("C")).sort());
	});

	test("files deleted during an install are saved again before it is done", async () => {
		let dropped = false;
		beforeFetch = (path) => {
			if (path === "/index.html" && !dropped) {
				dropped = true;
				drop("/gen/ui-A.js");
			}
		};
		await installed();
		expect(dropped).toBe(true);
		expect(paths()).toContain("/gen/ui-A.js");
	});

	test("an install a newer deploy lands in fails", async () => {
		const sw = start(makeBuild("A"), registration);
		live = makeBuild("B");
		await expect(sw.install()).rejects.toThrow();
	});

	test("a new version waits its turn while the copy in use can open the game", async () => {
		await installed("A");
		live = makeBuild("B");
		const b = start(live, registration);
		await b.install();
		expect(b.skipped()).toBe(false);
		expect(paths()).toContain("/gen/ui-B.js");
	});

	test.each([
		["its page is gone", () => drop("/index.html")],
		["nobody is in the game", () => (windows = 0)],
	])(
		"a new version takes over at once, its files saved later, when %s",
		async (_name, broken) => {
			await installed("A");
			broken();
			live = makeBuild("B");
			const b = start(live, registration);
			const asked: string[] = [];
			beforeFetch = (path) => asked.push(path);
			await b.install();
			expect(b.skipped()).toBe(true);
			expect(asked).toEqual([]);

			await b.activate();
			expect(await (await b.open("/")).text()).toBe(page("B"));
			expect(paths().sort()).toEqual(Object.keys(live).sort());
			online = false;
			expect(await (await b.open("/")).text()).toBe(page("B"));
		},
	);
});
