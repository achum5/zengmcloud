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
// (The 3D game's files' own store.)
let kept: Map<string, Response>;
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

const cacheOf = (store: () => Map<string, Response>) => ({
	match: async (request: Input) => store().get(urlOf(request))?.clone(),
	put: async (request: Input, response: Response) => {
		store().set(urlOf(request), response);
	},
	keys: async () => [...store().keys()].map((url) => new Request(url)),
	delete: async (request: Input) => store().delete(urlOf(request)),
});
const cache = cacheOf(() => stored);
const keptCache = cacheOf(() => kept);

// (What the build writes in for them: see buildSw.ts gameFiles.)
const hashOf = (text: string) =>
	createHash("sha256")
		.update(text)
		.digest()
		.subarray(0, 9)
		.toString("base64url");
const gameFilesIn = (build: Build) => {
	const files: Record<string, Record<string, string>> = {};
	for (const [path, text] of Object.entries(build)) {
		const [, folder, name] = /^\/(img\/arena)\/(.+)$/.exec(path) ?? [];
		if (folder && name) {
			(files[folder] ??= {})[name] = hashOf(text);
		}
	}
	return files;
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
	const manifest = Object.entries(build)
		.filter(([path]) => !path.startsWith("/img/arena/"))
		.map(([path, text]) => ({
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
		caches: {
			open: async (name: string) => (name === "game-files" ? keptCache : cache),
			match: cache.match,
		},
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
		code
			.replace("self.__WB_MANIFEST", JSON.stringify(manifest))
			.replace("self.__GAME_FILES", JSON.stringify(gameFilesIn(build))),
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
		kept = new Map();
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

	// The 3D game's own files: saved once used, under what is in them.
	const ARENA = "/img/arena/bowl.bin";
	const withArena = (version: string, arena: string): Build => ({
		...makeBuild(version),
		[ARENA]: arena,
	});
	const playing = async (build: Build) => {
		live = build;
		const sw = start(build, registration);
		await sw.install();
		await sw.activate();
		return sw;
	};
	const asksOf = () => {
		const asked: string[] = [];
		beforeFetch = (path) => asked.push(path);
		return asked;
	};

	test("a 3D game's file is asked of the site once, there offline and in the next version", async () => {
		const a = await playing(withArena("A", "stands"));
		expect(kept.size).toBe(0);
		const asked = asksOf();
		expect(await (await a.get(`${ARENA}?v=1`))!.text()).toBe("stands");
		expect(asked).toEqual([ARENA]);
		online = false;
		expect(await (await a.get(`${ARENA}?v=1`))!.text()).toBe("stands");

		online = true;
		const b = await playing(withArena("B", "stands"));
		online = false;
		expect(await (await b.get(`${ARENA}?v=1`))!.text()).toBe("stands");
	});

	test("a 3D game's file built again is never the old one, its address the same", async () => {
		const a = await playing(withArena("A", "stands"));
		await a.get(`${ARENA}?v=1`);
		const b = await playing(withArena("B", "new stands"));
		expect(kept.size).toBe(0);
		expect(await (await b.get(`${ARENA}?v=1`))!.text()).toBe("new stands");
		online = false;
		expect(await (await b.get(`${ARENA}?v=1`))!.text()).toBe("new stands");
		expect(kept.size).toBe(1);
	});

	test("a 3D game's file from another version than the page's is not kept", async () => {
		const a = await playing(withArena("A", "stands"));
		live = withArena("B", "new stands");
		expect(await (await a.get(ARENA))!.text()).toBe("new stands");
		live = makeBuild("B");
		expect(await (await a.get(ARENA))!.text()).toBe(page("B"));
		expect(kept.size).toBe(0);
	});

	test("a 3D game's file asked for twice at once is one download", async () => {
		const a = await playing(withArena("A", "stands"));
		const asked = asksOf();
		const got = await Promise.all([a.get(ARENA), a.get(ARENA), a.get(ARENA)]);
		expect(await Promise.all(got.map((r) => r!.text()))).toEqual([
			"stands",
			"stands",
			"stands",
		]);
		expect(asked).toEqual([ARENA]);
	});

	test("no more of them kept than there is room for, the first saved gone first", async () => {
		// (150 MB at the most.)
		const big = (k: number) => String(k).repeat(40 * 1024 * 1024);
		const names = [1, 2, 3, 4].map((k) => `/img/arena/bowl-${k}.bin`);
		const a = await playing({
			...makeBuild("A"),
			...Object.fromEntries(names.map((name, i) => [name, big(i + 1)])),
		});
		for (const name of names) {
			await a.get(name);
		}
		expect([...kept.keys()].map((url) => new URL(url).pathname)).toEqual(
			names.slice(1),
		);
	});
});
