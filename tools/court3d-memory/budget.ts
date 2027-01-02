// THE 3D GAME'S MEMORY HELD TO A PHONE'S BUDGET. Safari gives a tab one
// allowance for everything in it - the page, every worker, the pictures on
// the card - and past about half of it every clean-up of the page's memory
// stops the whole page; past all of it iOS reloads the page. So the whole
// tab is held to a budget sized for a 6 GB iPhone ("3D on iPhones: the big
// picture", 2026-12-16), each holder to a share of it (BUDGET), and this
// plays what a phone does - a game watched from the tip, then a night's
// Nightly Recap, game after game on one page - in WebKit at an iPhone's
// size, and says what each holder took at its most. Any holder over its
// share, or the whole tab over its line: it fails (exit 1).
//
// Where each holder's number comes from:
// - the tab: the web process's own memory (Private_Dirty). WebKit here
//   draws in software, so the card's pictures are in the process too - as
//   on an iPhone, where the card's memory is charged to the tab.
// - WebKit's own part of it: its heaps, their arrays, its compiled code -
//   what a phone's tab holds too, without the graphics software this machine
//   draws with (see ownNow). Its heaps are let grow no more than a phone
//   lets them (see AS_A_PHONE).
// - each JavaScript engine - the page's, the game builders', the heads
//   worker's, the league's: its heap as the engine tells it at each
//   clean-up (JSC_logGC; what it had grown to, garbage and all, as the
//   phone counts it), each told apart by the worker the page started just
//   before its first clean-up (noted by NOTE_WORKERS).
// - what the 3D counts it holds (court3d/held.ts: the "memory held" lines
//   in its log): the card, 2D canvases and pictures, the staged game,
//   heads, sound. An engine's heap counts what it was told is held
//   outside it (a canvas's pixels, the card's pictures): those are taken
//   off the page's, to leave its own JavaScript.
// - code and the rest: the tab, less every engine's heap, the pictures and
//   the sound.
// WebKit on a computer, not an iPhone: good for holding each change to the
// budget and for comparing holders, not as a phone's exact totals (its
// software card keeps more than a phone's).
//
// From the repo root, with a build served (node --run build && node --run
// preview: port 3000) and WebKit installed (npx playwright install webkit;
// npx playwright install-deps webkit):
//   node tools/court3d-memory/budget.ts setup
//     once: a league, three days played, kept as the base each run starts
//     from a copy of (--base, default /tmp/court3d-memory/base).
//   node tools/court3d-memory/budget.ts run [--game 240] [--clips 6]
//     [--length medium] [--night 2026/2] [--recap 1200] [--out <dir>/run.json]
//     a game watched for --game s, then the recap of the night --night
//     (season/day: the base's 12-game night) at --length, for --clips games
//     (at most --recap s). Fails (exit 1) over the budget.
//   node tools/court3d-memory/budget.ts judge [run.json]
//     a run kept, judged again.
//   node tools/court3d-memory/budget.ts gate [--game 150] [--camera broadcast]
//     THE LINE every build is held to before it goes live (see PLAIN_LINES,
//     .github/workflows/deploy.yml): the league set up if there is none, a
//     game watched as every phone plays it, its 3D up at the plain step
//     once the first of it is built, the rest built beside it. Near the
//     line or over it, played again, and judged on the middle of up to three
//     games (see middle.ts). Fails (exit 1) over the line. (--camera, a run too: watched from that gear >
//     Camera spot, not the one a new device has. --whole: as a phone whose
//     page went that way plays it for a day, all of it built first. --thread
//     on | off: its frames worked out on a thread of their own, or not - see
//     court3d/courtHost.ts.)

/* global document, window, Worker, SharedWorker, WorkerOptions */
import {
	cpSync,
	existsSync,
	mkdirSync,
	readdirSync,
	readFileSync,
	rmSync,
	writeFileSync,
} from "node:fs";
import path from "node:path";
import type { BrowserContext, Page } from "playwright";
import {
	PHONE_PAGE_MB,
	PHONE_TAB_MB,
} from "../../src/ui/views/LiveGame/court3d/phoneBudget.ts";
import { GAMES_MOST, middleOf, wantsAnother } from "./middle.ts";

// THE BUDGET (MB): each holder's share of a phone's tab, the one table the
// 3D holds itself to in the game (src/.../court3d/phoneBudget.ts) - the
// page's own holders and the rest of the tab. (Here "canvases" is the 2D
// canvases and the pictures painted from, as one.) And the whole tab's
// lines: 1.1 GB at a game's start, 1 GB in play.
export const BUDGET = {
	builders: PHONE_TAB_MB.builders,
	pageJs: PHONE_TAB_MB.pageJs,
	card: PHONE_PAGE_MB.card,
	code: PHONE_TAB_MB.code,
	league: PHONE_TAB_MB.league,
	heads: PHONE_PAGE_MB.heads,
	canvases: PHONE_PAGE_MB.canvases + PHONE_PAGE_MB.pictures,
	sound: PHONE_TAB_MB.sound,
} as const;
export const TAB = { start: 1100, play: 1000 } as const;
type Holder = keyof typeof BUDGET;

const URL0 = process.env.BUDGET_URL ?? "http://localhost:3000";
const args = process.argv.slice(2);
const opt = (name: string, d: string) => {
	const i = args.indexOf(`--${name}`);
	return i >= 0 && args[i + 1] !== undefined ? args[i + 1]! : d;
};
const DIR = opt("dir", "/tmp/court3d-memory");
const BASE = opt("base", path.join(DIR, "base"));
// (How long a game's start is: its pregame, the first part staged, the
// game up - on a phone up to a minute; then it is in play.)
const START_MS = 90_000;

const say = (s: string) => {
	process.stdout.write(`${s}\n`);
};
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
const median = (xs: number[]) => {
	const s = [...xs].sort((a, b) => a - b);
	return s.length === 0 ? 0 : s[Math.floor(s.length / 2)]!;
};

// EACH ENGINE'S CLEAN-UPS, as WebKit's own log has them (JSC_logGC=1),
// handed on by Playwright's (DEBUG=pw:browser) - kept here, not printed:
// "<time> pw:browser [pid=…][err] [GC<0x…>: START M <heap>kb => <kind>, …"
// then "… => <live>kb, p=… END]".
type Gc = { t: number; vm: string; before: number; live: number; kind: string };
const gcs: Gc[] = [];
const opened = new Map<string, { kb: number; kind: string }>();
const heard = (line: string) => {
	const m = /^(\S+) pw:browser .*\[GC<(0x[\da-f]+)>: (.*)$/.exec(line);
	if (!m) {
		return;
	}
	const [, at, vm, rest] = m as unknown as [string, string, string, string];
	const start = /START \S+ (\d+)kb => (\w+)/.exec(rest);
	if (start) {
		opened.set(vm, { kb: Number(start[1]), kind: start[2]! });
	}
	const end = /=> (\d+)kb, p=/.exec(rest);
	const o = opened.get(vm);
	if (end && o) {
		opened.delete(vm);
		gcs.push({
			t: Date.parse(at),
			vm,
			before: o.kb / 1024,
			live: Number(end[1]) / 1024,
			kind: o.kind,
		});
	}
};
let hearing = false;
const hearGcs = () => {
	// (Another game in the same go - see gate: its own clean-ups only.)
	gcs.length = 0;
	opened.clear();
	if (hearing) {
		return;
	}
	hearing = true;
	process.env.DEBUG = "pw:browser";
	const write = process.stderr.write.bind(process.stderr);
	let rest = "";
	process.stderr.write = ((chunk: string | Uint8Array, ...more: unknown[]) => {
		const s = rest + String(chunk);
		if (!s.includes("pw:browser")) {
			return (write as (...a: unknown[]) => boolean)(chunk, ...more);
		}
		const lines = s.split("\n");
		rest = lines.pop() ?? "";
		for (const line of lines) {
			heard(line);
		}
		return true;
	}) as typeof process.stderr.write;
};

// The phone, and WebKit (loaded once its log is to be heard: see hearGcs).
const browser = async () => {
	const pw = await import("playwright");
	const phone = { ...pw.devices["iPhone 15 Pro"] } as Record<string, unknown>;
	delete phone.defaultBrowserType;
	return { webkit: pw.webkit, phone };
};

// (To a page - and again, if the page went somewhere else meanwhile: a
// build newer than the base's, its service worker taking over, loads the
// page it is on again once.)
const goTo = async (page: Page, url: string) => {
	for (let i = 0; ; i++) {
		try {
			await page.goto(url, { waitUntil: "domcontentloaded" });
			return;
		} catch (error) {
			if (i >= 2 || !/interrupted by another navigation/.test(String(error))) {
				throw error;
			}
			await sleep(4000);
		}
	}
};

const clearNotes = (page: Page) =>
	page
		.evaluate(() => {
			for (const e of document.querySelectorAll(".notification-container")) {
				e.remove();
			}
		})
		.catch(() => {});

// (Played till the menu has "One day" again, and no "Stop": the day,
// or the days up to the season, done.)
const playTill = async (page: Page, label: RegExp) => {
	await clearNotes(page);
	await page.locator("#play-button").first().click({ force: true });
	await sleep(800);
	await page.getByText(label).first().click({ force: true });
	for (let i = 0; i < 300; i++) {
		await sleep(3000);
		await page.locator("#play-button").first().click({ force: true });
		await sleep(500);
		const items = await page
			.locator(".dropdown-menu.show")
			.first()
			.innerText()
			.catch(() => "");
		await page.keyboard.press("Escape").catch(() => {});
		if (/one day/i.test(items) && !/stop/i.test(items)) {
			return;
		}
	}
	throw new Error(`still playing: ${label}`);
};

// ONCE: a league played into its regular season, three days of it - a
// night's games to recap, more to watch. Each run starts from a copy.
const setup = async () => {
	const { webkit } = await browser();
	// (--resume: the league there already, played on from where it is.)
	const resume = args.includes("--resume") && existsSync(BASE);
	if (!resume) {
		rmSync(BASE, { recursive: true, force: true });
		mkdirSync(BASE, { recursive: true });
	}
	const ctx = await webkit.launchPersistentContext(BASE, {
		viewport: { width: 1280, height: 900 },
	});
	const page = ctx.pages()[0] ?? (await ctx.newPage());
	page.on("dialog", (d) => {
		void d.accept();
	});
	if (resume) {
		await page.goto(`${URL0}/l/1`, { waitUntil: "domcontentloaded" });
	} else {
		await page.goto(`${URL0}/new_league`, { waitUntil: "domcontentloaded" });
		await sleep(8000);
		await clearNotes(page);
		await page
			.getByRole("button", { name: /create league/i })
			.first()
			.click({ force: true });
		await page.waitForURL(/\/l\/\d+/, { timeout: 300_000 });
	}
	say(`league at ${page.url()}`);
	await sleep(8000);
	await clearNotes(page);
	const play = (label: RegExp) => playTill(page, label);
	const top = (await page.locator("body").innerText()).slice(0, 1500);
	if (!/regular season/i.test(top) || /preseason/i.test(top)) {
		await play(/until regular season/i);
	}
	say("regular season");
	for (let d = 0; d < 3; d++) {
		await play(/^one day\s*(alt\+p)?$/i);
		say(`day ${d + 1} played`);
	}
	await sleep(5000);
	await ctx.close();
	say(`base kept at ${BASE}`);
};

// THE TAB: the web process's own memory (MB) - the busiest one, the others
// blank pages.
const tabMb = () => {
	let most = 0;
	for (const pid of readdirSync("/proc").filter((p) => /^\d+$/.test(p))) {
		try {
			const cmd = readFileSync(`/proc/${pid}/cmdline`, "utf8");
			if (!/WPEWebProcess|WebKitWebProcess/.test(cmd)) {
				continue;
			}
			const r = readFileSync(`/proc/${pid}/smaps_rollup`, "utf8");
			most = Math.max(
				most,
				Number(/Private_Dirty:\s+(\d+)/.exec(r)?.[1] ?? 0) / 1024,
			);
		} catch {
			// (Gone.)
		}
	}
	return most;
};

// ... AND WHAT OF IT A PHONE'S TAB HOLDS TOO (MB): WebKit's own - its heaps,
// their arrays, its compiled code -, told by the names it gives its memory,
// where the machine's kernel keeps those (GitHub's does; undefined: not told
// apart here). The rest of the tab here is this machine's graphics, drawn by
// software: 600-650 MB of its own and the C library's pools for it another
// 155-245 from run to run (GitHub's machine, 2026-12-22, 22 runs) - on a phone
// the card's, which the 3D counts itself (see PLAIN_LINES).
const OWN = /^\[anon:(?:WK|JS)/;
// (`by`: how much under each name.)
type Own = { mb: number; by: Record<string, number> };
const ownNow = (): Own | undefined => {
	let most: Own | undefined;
	for (const pid of readdirSync("/proc").filter((p) => /^\d+$/.test(p))) {
		try {
			const cmd = readFileSync(`/proc/${pid}/cmdline`, "utf8");
			if (!/WPEWebProcess|WebKitWebProcess/.test(cmd)) {
				continue;
			}
			let kb = 0;
			const by: Record<string, number> = {};
			let own = "";
			for (const l of readFileSync(`/proc/${pid}/smaps`, "utf8").split("\n")) {
				const map = /^[\da-f]+-[\da-f]+(?: \S+){4}\s*(.*)$/.exec(l);
				if (map) {
					own = OWN.test(map[1]!) ? map[1]!.slice(6, -1) : "";
				} else if (own && l.startsWith("Private_Dirty:")) {
					const here = Number(/\d+/.exec(l)?.[0] ?? 0);
					kb += here;
					by[own] = (by[own] ?? 0) + here / 1024;
				}
			}
			if (kb / 1024 > (most?.mb ?? 0)) {
				most = { mb: kb / 1024, by };
			}
		} catch {
			// (Gone.)
		}
	}
	return most;
};

// THE WORKERS THE PAGE STARTED AND PUT DOWN, noted as they are (run in the
// page before anything of it: each Worker and SharedWorker made - its
// script, when - and each put down, or gone with the page it was made on).
// Kept for the tab (sessionStorage) from page to page.
type Note = {
	t: number;
	url: string;
	name: string;
	shared: boolean;
	end?: number;
};
const NOTE_WORKERS = () => {
	type N = {
		t: number;
		url: string;
		name: string;
		shared: boolean;
		end?: number;
	};
	const KEY = "__budgetWorkers";
	const notes = JSON.parse(sessionStorage.getItem(KEY) ?? "[]") as N[];
	const keep = () => {
		sessionStorage.setItem(KEY, JSON.stringify(notes));
	};
	const mine: N[] = [];
	const noted = (n: N) => {
		notes.push(n);
		mine.push(n);
		keep();
	};
	window.addEventListener("pagehide", () => {
		for (const n of mine) {
			n.end ??= Date.now();
		}
		keep();
	});
	const W = window.Worker;
	if (W) {
		const Noted = function (url: string | URL, opts?: WorkerOptions) {
			const w = new W(url, opts);
			const note: N = {
				t: Date.now(),
				url: String(url),
				name: opts?.name ?? "",
				shared: false,
			};
			noted(note);
			const end = w.terminate.bind(w);
			w.terminate = () => {
				note.end ??= Date.now();
				keep();
				end();
			};
			return w;
		};
		Noted.prototype = W.prototype;
		window.Worker = Noted as unknown as typeof Worker;
	}
	const S = window.SharedWorker;
	if (S) {
		const Noted = function (url: string | URL, opts?: string | WorkerOptions) {
			const w = new S(url, opts);
			noted({
				t: Date.now(),
				url: String(url),
				name: typeof opts === "string" ? opts : (opts?.name ?? ""),
				shared: true,
			});
			return w;
		};
		Noted.prototype = S.prototype;
		window.SharedWorker = Noted as unknown as typeof SharedWorker;
	}
};
const roleOf = (n: Note): string =>
	/\/heads[.-]/.test(n.url)
		? "heads"
		: /\/court[.-]/.test(n.url)
			? n.name === "courtDraws"
				? "court"
				: "builder"
			: /\/worker[.-]/.test(n.url)
				? "league"
				: "other";

// EACH ENGINE NAMED, as its clean-ups come: the first to clean up, the
// page's; one cleaning up for the first time, the worker started latest
// before then and not named yet, not put down before it. One that cleans up
// past its worker's end (and the slack for its last) is another engine at
// the same address - a worker put down, the next one up where it was.
// (Two started together can come out the other way round: a builder's heap
// runs to hundreds of MB, the heads' to tens - its "most" in the report says
// which it was.)
// An engine is up from its first clean-up till its worker's end - its
// heap meanwhile as at its last clean-up (one idle cleans up seldom) - or,
// its worker unknown, till just after its last. (The league's is put down
// with the page, one page at a time: noted ended once the next page's is
// up, if its page couldn't note it as it went.)
type Vm = {
	vm: string;
	role: string;
	first: number;
	last: number;
	until?: number;
	gcs: Gc[];
};
const nameVms = (all: Gc[], notes: Note[]): Vm[] => {
	const SLACK = 2000;
	const free = [...notes]
		.sort((a, b) => a.t - b.t)
		.map((n, i, sorted) => ({
			...n,
			end:
				n.end ??
				(n.shared
					? sorted.find((m, j) => j > i && m.shared && m.url === n.url)?.t
					: undefined),
		}));
	const vms: Vm[] = [];
	const now = new Map<string, { v: Vm; end?: number }>();
	for (const g of [...all].sort((a, b) => a.t - b.t)) {
		let cur = now.get(g.vm);
		if (cur?.end !== undefined && g.t > cur.end + SLACK) {
			cur = undefined;
		}
		if (!cur) {
			const v: Vm = { vm: g.vm, role: "?", first: g.t, last: g.t, gcs: [] };
			cur = { v };
			if (vms.length === 0) {
				v.role = "page";
			} else {
				let pick = -1;
				for (let i = 0; i < free.length; i++) {
					const n = free[i]!;
					if (n.t > g.t + 50) {
						break;
					}
					if (n.end === undefined || g.t <= n.end + SLACK) {
						pick = i;
					}
				}
				if (pick >= 0) {
					const n = free.splice(pick, 1)[0]!;
					v.role = roleOf(n);
					v.until = n.end ?? Infinity;
					cur.end = n.end;
				}
			}
			vms.push(v);
			now.set(g.vm, cur);
		}
		cur.v.gcs.push(g);
		cur.v.last = g.t;
	}
	return vms;
};

// WHAT THE 3D COUNTS IT HOLDS (court3d/held.ts): its "memory held" lines,
// each holder's MB.
type Held = { t: number; at: Record<string, number> };
const parseHeld = (runAt: number, lines: string[]): Held[] => {
	const out: Held[] = [];
	for (const line of lines) {
		const m = /^([+-][\d.]+)s memory held(?: at a new high)?: (.*)$/.exec(line);
		if (!m) {
			continue;
		}
		const at: Record<string, number> = {};
		for (const part of m[2]!.split(" · ")) {
			const p = /^([a-z][ a-z]*?) (\d+) MB/.exec(part);
			if (p) {
				at[p[1]!] = Number(p[2]);
			}
		}
		out.push({ t: runAt + Number(m[1]) * 1000, at });
	}
	return out;
};

// A HEAP LET GROW NO MORE THAN A PHONE LETS IT between two clean-ups through
// all of it: past half of what its tab may have, by a quarter, not to twice
// what was kept (JavaScriptCore's Heap.cpp, proportionalHeapSize - by the
// tab's memory on a phone, by the heap's own size here).
const AS_A_PHONE = {
	JSC_smallHeapGrowthFactor: "1.24",
	JSC_mediumHeapGrowthFactor: "1.24",
	JSC_largeHeapGrowthFactor: "1.24",
};

type Run3d = { at: number; head: string; lines: string[] };
type Sample = {
	t: number;
	tab: number;
	own?: number;
	by?: Record<string, number>;
};
type Kept = {
	t0: number;
	gameAt: number;
	recapAt: number;
	endAt: number;
	cleanedAt?: number;
	samples: Sample[];
	gcs: Gc[];
	notes: Note[];
	runs: Run3d[];
	errors: string[];
};

// (The 3D's log: each run kept, the one now at its latest.)
const logOf = (page: Page): Promise<Run3d[]> =>
	page.evaluate(() => {
		type R = { at: number; head: string; lines: string[] };
		const all = JSON.parse(localStorage.getItem("court3dLog") ?? "[]") as R[];
		const now = JSON.parse(
			localStorage.getItem("court3dLogNow") ?? "null",
		) as R | null;
		if (now) {
			const i = all.findIndex((r) => r.at === now.at);
			if (i >= 0) {
				all[i] = now;
			} else {
				all.push(now);
			}
		}
		return all;
	});

// (A clean-up of all of the page's memory, asked of WebKit's inspector -
// what is still held after it is held, not garbage yet to go.)
const inspector = (page: Page) => {
	const impl = (
		page as unknown as {
			_connection?: { toImpl?: (p: unknown) => unknown };
		}
	)._connection?.toImpl?.(page) as
		| { delegate?: { _session?: { send: (m: string) => Promise<unknown> } } }
		| undefined;
	return impl?.delegate?._session;
};
const cleanUp = async (page: Page) => {
	await inspector(page)?.send("Heap.gc");
};

// WEBKIT'S INSPECTOR KEEPS A COPY OF EVERY FILE THE PAGE AND ITS WORKERS
// FETCH, in the tab's own memory, for whoever asks to see it - Playwright has
// it do so. Nobody's phone does. It went up all through a game: each builder
// started had the 3D's scripts kept once more, so the further a machine got
// with a game's parts the more the same build "held" (52 MB of it at 115 s of
// a game, the tab's memory read page by page, 2026-12-27: much of why one
// build read 713 and 773 in two games of one deploy). So it is told not to
// while a game is on: what it has kept goes with it. (Playwright waits on
// what it hears of the network as a page is opened: on again for that.)
const keepsCopies = async (page: Page, on: boolean) => {
	const to = inspector(page);
	if (!to) {
		throw new Error("no way to WebKit's inspector: its copies would count");
	}
	await to.send(on ? "Network.enable" : "Network.disable");
};

const run = async (
	outFile = opt("out", path.join(DIR, "run.json")),
): Promise<string> => {
	const gameSecs = Number(opt("game", "240"));
	const clips = Number(opt("clips", "6"));
	if (!existsSync(BASE)) {
		throw new Error(`no league at ${BASE}: run "budget.ts setup" first`);
	}
	hearGcs();
	const { webkit, phone } = await browser();
	const prof = path.join(DIR, "profile");
	rmSync(prof, { recursive: true, force: true });
	cpSync(BASE, prof, { recursive: true });
	const ctx: BrowserContext = await webkit.launchPersistentContext(prof, {
		...phone,
		env: { ...process.env, ...AS_A_PHONE, JSC_logGC: "1" },
	});
	const page = ctx.pages()[0] ?? (await ctx.newPage());
	const errors: string[] = [];
	page.on("pageerror", (e) => errors.push(`pageerror ${e.message}`));
	page.on("dialog", (d) => {
		void d.accept();
	});
	await page.addInitScript(NOTE_WORKERS);
	const t0 = Date.now();
	await goTo(page, `${URL0}/`);
	// (The base's own build loaded again for a newer one, if it is.)
	await sleep(5000);
	await page.evaluate(
		({ spot, whole, thread, keyPlays, speed }) => {
			localStorage.setItem("court3dMeter", "1");
			localStorage.removeItem("court3dLog");
			localStorage.removeItem("court3dLogNow");
			if (thread) {
				localStorage.setItem("court3dThreadAs", thread);
			} else {
				localStorage.removeItem("court3dThreadAs");
			}
			if (spot) {
				// (As picked: see cameraSetting.ts savedOf.)
				localStorage.setItem("court3dCamera", JSON.stringify({ v: 2, spot }));
			} else {
				localStorage.removeItem("court3dCamera");
			}
			if (whole) {
				localStorage.setItem("court3dNoRoomBeside", String(Date.now()));
			}
			// (Key Plays, as fast as asked: a phone's fullest, its frames 60 a
			// second and the game wanted sooner than it is built.)
			if (keyPlays > 0) {
				localStorage.setItem(
					"bbgmKeyPlays",
					JSON.stringify({
						on: true,
						minutes: keyPlays,
						closePoints: 8,
						closeMinutes: 3,
					}),
				);
				localStorage.setItem("live-game-speed-25d", speed);
			}
		},
		{
			keyPlays: Number(opt("keyplays", "0")),
			speed: opt("speed", "2"),
			spot: opt("camera", ""),
			whole: args.includes("--whole"),
			thread: opt("thread", ""),
		},
	);
	const samples: Sample[] = [];
	let sampling = true;
	const sampler = (async () => {
		while (sampling) {
			const own = ownNow();
			samples.push({ t: Date.now(), tab: tabMb(), own: own?.mb, by: own?.by });
			await sleep(2000);
		}
	})();
	const stamp = () => `${Math.round((Date.now() - t0) / 1000)} s`;

	// 1. A GAME WATCHED FROM THE TIP.
	await goTo(page, `${URL0}/l/1/daily_schedule`);
	await sleep(10_000);
	await clearNotes(page);
	// (--simmed N: that many weeks simmed on this very page first, as its user
	// does of an evening - what that leaves is there as the 3D comes up.)
	const simmed = Number(opt("simmed", "0"));
	for (let w = 0; w < simmed; w++) {
		await playTill(page, /^one week/i);
		say(
			`${stamp()} week ${w + 1} simmed: own ${Math.round(ownNow()?.mb ?? 0)}`,
		);
	}
	if (simmed > 0) {
		await sleep(12_000);
		// (To the day it is now, as by the game's own links: on the same page.)
		for (const to of ["standings", "daily_schedule"]) {
			await page.evaluate((href) => {
				const a = document.createElement("a");
				a.href = href;
				document.querySelector("#content")!.append(a);
				a.click();
				a.remove();
			}, `/l/1/${to}`);
			await sleep(4000);
		}
		await clearNotes(page);
	}
	await keepsCopies(page, false);
	// (The button that says just that: a night's stories say "to watch" too.)
	await page
		.locator("button:visible")
		.filter({ hasText: /^\s*watch(\s*game)?\s*$/i })
		.first()
		.click();
	const gameAt = Date.now();
	say(`${stamp()} a game watched`);
	let lastSay = 0;
	const skips = Number(opt("keyplays", "0")) > 0;
	while (Date.now() - gameAt < gameSecs * 1000) {
		await sleep(2000);
		// (On past what comes before the tip.)
		if (skips) {
			await page
				.getByRole("button", { name: /^\s*skip/i })
				.first()
				.click({ timeout: 500 })
				.catch(() => {});
		}
		const s = (Date.now() - gameAt) / 1000;
		if (s - lastSay >= 20) {
			lastSay = s;
			say(`${stamp()} game +${Math.round(s)} s: tab ${Math.round(tabMb())} MB`);
		}
	}

	// 2. A NIGHT'S RECAP, GAME AFTER GAME ON ONE PAGE (the page Safari
	// reloaded on its fifth game, 12-15): the night asked for, at the length
	// asked (this device's own pick, as a phone has it).
	// (--clips 0: no recap - the gate's run, see gate.)
	const recapAt = Date.now();
	if (clips > 0) {
		await page.evaluate(
			(length) => {
				localStorage.setItem("nightlyRecapLength", length);
			},
			opt("length", "medium"),
		);
		await keepsCopies(page, true);
		await goTo(page, `${URL0}/l/1/daily_schedule/${opt("night", "2026/2")}`);
		await sleep(8000);
		await clearNotes(page);
		await keepsCopies(page, false);
		await page
			.getByRole("button", { name: /play the recap/i })
			.first()
			.click({ force: true });
		say(`${stamp()} the recap`);
		const recapGames = async () =>
			(await logOf(page).catch(() => [] as Run3d[])).filter(
				(r) => r.at >= recapAt,
			).length;
		const recapSecs = Number(opt("recap", "1200"));
		let had = 0;
		// (Till the game after the last asked for begins - the last played
		// through - or time's up.)
		while (Date.now() - recapAt < recapSecs * 1000) {
			await sleep(2000);
			const n = await recapGames();
			if (n !== had) {
				had = n;
				say(`${stamp()} recap game ${n}: tab ${Math.round(tabMb())} MB`);
			}
			if (n > clips) {
				break;
			}
		}
	}
	const endAt = Date.now();
	// 3. WHAT IS STILL HELD once all of the page's memory is cleaned up
	// (the next "memory held" line, at most 10 s on).
	await cleanUp(page).catch(() => {});
	const cleanedAt = Date.now();
	await sleep(12_000);
	sampling = false;
	await sampler;
	const notes = await page.evaluate(
		() =>
			JSON.parse(sessionStorage.getItem("__budgetWorkers") ?? "[]") as Note[],
	);
	const runs = await logOf(page);
	await page.screenshot({ path: path.join(DIR, "last.png") }).catch(() => {});
	await ctx.close();
	const kept: Kept = {
		t0,
		gameAt,
		recapAt,
		endAt,
		cleanedAt,
		samples,
		gcs,
		notes,
		runs,
		errors,
	};
	writeFileSync(outFile, JSON.stringify(kept));
	say(`kept ${outFile}`);
	return outFile;
};

// HOW IT CAME OUT.
type Phase = "before" | "start" | "play" | "recap" | "after";
type Row = {
	holder: string;
	most: number;
	mostly: number;
	budget: number;
	where: string;
};
export const judge = (file: string) => {
	const r = JSON.parse(readFileSync(file, "utf8")) as Kept;
	const phaseAt = (t: number): Phase =>
		t < r.gameAt
			? "before"
			: t >= r.endAt
				? "after"
				: t >= r.recapAt
					? "recap"
					: t - r.gameAt < START_MS
						? "start"
						: "play";
	const vms = nameVms(r.gcs, r.notes);
	// An engine's heap at a moment: what it had grown to by its last
	// clean-up before then (its heap then, garbage and all).
	const heapAt = (roles: string[], t: number) => {
		let sum = 0;
		for (const v of vms) {
			if (
				!roles.includes(v.role) ||
				t < v.first ||
				t > Math.max(v.last + 2000, v.until ?? 0)
			) {
				continue;
			}
			let g: Gc | undefined;
			for (const x of v.gcs) {
				if (x.t > t) {
					break;
				}
				g = x;
			}
			sum += g ? Math.max(g.before, g.live) : 0;
		}
		return sum;
	};
	const held = r.runs
		.flatMap((run) => parseHeld(run.at, run.lines))
		.sort((a, b) => a.t - b.t);
	// (The 3D's count nearest before `t`, within a line's time.)
	const heldAt = (key: string, t: number) => {
		let v = 0;
		for (const h of held) {
			if (h.t > t) {
				break;
			}
			v = h.t >= t - 12_000 ? (h.at[key] ?? 0) : 0;
		}
		return v;
	};
	const tab = (t: number) => r.samples.find((s) => s.t >= t)?.tab ?? 0;
	const card = (t: number) => heldAt("card", t);
	const canv = (t: number) => heldAt("canvases", t);
	const pics = (t: number) => heldAt("pictures", t);
	const sound = (t: number) => heldAt("sound", t);
	const headsPage = (t: number) => heldAt("heads", t);
	const pageVm = (t: number) => heapAt(["page"], t);
	const builders = (t: number) => heapAt(["builder", "court"], t);
	const headsVm = (t: number) => heapAt(["heads"], t);
	const league = (t: number) => heapAt(["league", "other", "?"], t);
	// THE REST OF THE TAB: past every engine's heap, the pictures and the
	// sound - WebKit's own, and each engine's code. What the 3D adds to it
	// is its code: the rest less as it was on the page before the game
	// (its schedule, the league up; the last few seconds before Watch).
	// (Each engine's heap is known only at its clean-ups, so the rest is
	// taken at its least over three samples: not a heap not yet told.)
	const restAt = (t: number) =>
		tab(t) -
		pageVm(t) -
		builders(t) -
		headsVm(t) -
		league(t) -
		pics(t) -
		sound(t);
	const rest = (t: number) =>
		Math.min(restAt(t), restAt(t - 2000), restAt(t - 4000));
	const beforeTimes = r.samples
		.filter((x) => x.t >= r.gameAt - 6000 && x.t < r.gameAt)
		.map((x) => x.t);
	const restBefore = median(beforeTimes.map(rest));
	const tabBefore = median(beforeTimes.map(tab));
	const each: Record<Holder, (t: number) => number> = {
		builders,
		// (The page's own: its heap less what it counts held outside it.)
		pageJs: (t) => Math.max(0, pageVm(t) - card(t) - canv(t) - headsPage(t)),
		card,
		code: (t) => Math.max(0, rest(t) - restBefore),
		league,
		heads: (t) => headsVm(t) + headsPage(t),
		canvases: (t) => canv(t) + pics(t),
		sound,
	};
	const during: Phase[] = ["start", "play", "recap"];
	const where = (t: number) => {
		const ph = phaseAt(t);
		return `${ph} +${Math.round((t - (ph === "recap" ? r.recapAt : r.gameAt)) / 1000)} s`;
	};
	// Each at its most, and as it mostly was (the median). (Each holder
	// apart, not in the first seconds on a page just come to: the page's
	// heap still has the last page's in it, not cleaned up yet, which only
	// the whole tab's count can say.)
	const NEW_PAGE_MS = 10_000;
	const mostOf = (
		f: (t: number) => number,
		phases = during,
		newPage = false,
	) => {
		let m = 0;
		let at = 0;
		const all: number[] = [];
		for (const s of r.samples) {
			if (
				!phases.includes(phaseAt(s.t)) ||
				(!newPage && s.t >= r.recapAt && s.t < r.recapAt + NEW_PAGE_MS)
			) {
				continue;
			}
			const v = f(s.t);
			all.push(v);
			if (v > m) {
				m = v;
				at = s.t;
			}
		}
		return {
			most: Math.round(m),
			mostly: Math.round(median(all)),
			where: at ? where(at) : "",
		};
	};
	const rows: Row[] = (Object.keys(BUDGET) as Holder[]).map((h) => ({
		holder: h,
		budget: BUDGET[h],
		...mostOf(each[h]),
	}));
	rows.push(
		{
			holder: "tab at start",
			budget: TAB.start,
			...mostOf(tab, ["start"], true),
		},
		{
			holder: "tab in play",
			budget: TAB.play,
			...mostOf(tab, ["play", "recap"], true),
		},
	);
	// EACH RECAP GAME: the tab at its most, and the page's heap after its
	// last clean-up through all of it (what it really held) - growing game
	// to game, something is kept from one to the next.
	const pageGcs = vms.filter((v) => v.role === "page").flatMap((v) => v.gcs);
	const recap = r.runs
		.filter((x) => x.at >= r.recapAt)
		.map((x, k, all) => {
			const from = x.at;
			const to = all[k + 1]?.at ?? r.endAt;
			const tabs = r.samples
				.filter((s) => s.t >= from && s.t < to)
				.map((s) => s.tab);
			if (tabs.length < 5) {
				// (Begun as the run ended.)
				return undefined;
			}
			const tabMost = Math.max(...tabs);
			const full = pageGcs
				.filter((g) => g.t >= from && g.t < to && /Full/.test(g.kind))
				.at(-1);
			const last = held.filter((h) => h.t >= from && h.t < to).at(-1);
			return {
				game: k + 1,
				head: x.head.split(" · ")[0]!,
				tabMost: Math.round(tabMost),
				pageLive: full ? Math.round(full.live) : undefined,
				heads: last?.at.heads,
				canvases: last?.at.canvases,
				counted: last?.at.counted,
			};
		})
		.filter((x) => x !== undefined);
	// (After the clean-up asked for at the end.)
	const cleaned = r.cleanedAt;
	const after =
		cleaned === undefined
			? undefined
			: held.find((h) => h.t > cleaned + 500)?.at;
	const engines = vms.map((v) => ({
		role: v.role,
		from: Math.round((v.first - r.t0) / 1000),
		to: Math.round((v.last - r.t0) / 1000),
		most: Math.round(Math.max(...v.gcs.map((g) => g.before))),
		live: Math.round(Math.max(...v.gcs.map((g) => g.live))),
		cleanUps: v.gcs.length,
		fulls: v.gcs.filter((g) => /Full/.test(g.kind)).length,
	}));
	const over = rows.filter((x) => x.most > x.budget);
	const unnamed = vms.filter((v) => v.role === "?").length;
	return {
		rows,
		over,
		recap,
		after,
		engines,
		unnamed,
		before: { tab: Math.round(tabBefore), rest: Math.round(restBefore) },
		errors: r.errors,
	};
};

const report = (file: string): boolean => {
	const j = judge(file);
	const pad = (s: string | number | undefined, n: number) =>
		String(s ?? "-").padStart(n);
	say(
		`${"holder".padEnd(14)}${pad("most MB", 9)}${pad("mostly", 8)}${pad("budget", 8)}  where most`,
	);
	for (const x of j.rows) {
		say(
			`${x.holder.padEnd(14)}${pad(x.most, 9)}${pad(x.mostly, 8)}${pad(x.budget, 8)}  ${x.where}${x.most > x.budget ? "  OVER" : ""}`,
		);
	}
	say(
		`\nthe page before the game (its schedule, the league up): tab ${j.before.tab} MB, of it WebKit's own and the code ${j.before.rest} MB (taken off "code")`,
	);
	if (j.unnamed > 0) {
		say(
			`${j.unnamed} engine(s) not told apart from the workers noted: counted with the league`,
		);
	}
	say("\nrecap, game by game (MB):");
	say("  game  tab most  page live  heads  canvases  3D counted");
	for (const g of j.recap) {
		say(
			`  ${pad(g.game, 4)}  ${pad(g.tabMost, 8)}  ${pad(g.pageLive, 9)}  ${pad(g.heads, 5)}  ${pad(g.canvases, 8)}  ${pad(g.counted, 10)}  ${g.head}`,
		);
	}
	if (j.after) {
		say(
			`\nstill held after a clean-up through all of it (MB): ${Object.entries(
				j.after,
			)
				.map(([k, v]) => `${k} ${v}`)
				.join(", ")}`,
		);
	}
	say(
		"\nengines (s from launch; heap MB at most before a clean-up, live at most after one):",
	);
	for (const v of j.engines) {
		say(
			`  ${v.role.padEnd(8)} ${pad(v.from, 4)}-${pad(v.to, 4)} s  most ${pad(v.most, 5)}  live ${pad(v.live, 5)}  ${v.cleanUps} clean-ups (${v.fulls} full)`,
		);
	}
	if (j.errors.length > 0) {
		say(`\n${j.errors.slice(0, 5).join("\n")}`);
	}
	say(
		j.over.length > 0
			? `\nOVER BUDGET: ${j.over.map((x) => `${x.holder} ${x.most}/${x.budget}`).join(", ")}`
			: "\nwithin budget",
	);
	return j.over.length === 0;
};

// THE LINE A BUILD MUST HOLD TO GO LIVE (see .github/workflows/deploy.yml):
// a game watched on a phone as every phone plays it - the first of it built,
// then its 3D at the lean step, the rest built beside it (see
// court3d/buildFirst.ts, detail.ts) - and what it holds held to fixed
// numbers, as measured 2026-12-20 with a little room. Every phone plays every game this way from its start, so this is
// what has to fit on the smallest of them, every time; a step above it is
// climbed only on room read live in the game. Over any line: the push does
// not go live. (A line moved up is a choice made on purpose, with the
// numbers for it - not to get a build out.)
// - the 3D's own count of what it holds on the page (MB, the "memory held"
//   lines - card, 2D canvases, pictures, heads, the staged game, counted):
//   the same on any machine;
// - WebKit's own memory in the tab (MB, see ownNow) while the game is built,
//   and while its 3D is up at the lean step: it moves with its clean-ups, so
//   with more room.
// (Measured 2026-12-20 after What's Changed 1564, on GitHub's machine -
// where the gate runs, every team's logo and floor picture in - MB: card
// 77, canvases 40, pictures 34, heads 3, staged 31, counted 165; the tab
// 1194 building, 1639 at the plain 3D. On a box with the pictures from
// other hosts shut out: pictures 18, counted 154, the tab 1400-1450 - and
// there, before 1564, the plain 3D held pictures 60, canvases 54, counted
// 205.) The tab building moved up with two builders while a phone builds
// first (Alex's pick, 2026-12-20 - see court3d/stageCourt.ts SIDE BY SIDE):
// here 1103 MB with one, 1411-1423 with two, under the 1483 the plain 3D
// held; on GitHub's machine 1213 with one, 1636 with two, beside the plain
// 3D's 1649 in the same run - the line kept below the plain 3D's.
// Heads with depth are made at the lean step too since every head on a
// phone is drawn the same way, with depth (Alex, 2026-12-21 - see
// court3d/faces.ts HeadSet): their line is the heads' own share of the
// phone's budget (heads 3 before, at the lean step none made; 11 after, 7
// made in the gate's 94 s here - a game's whole set some 55 MB, made over
// its first minute on a phone).
// WebKit's own in place of the whole tab since 2026-12-22 (Alex's pick), its
// heaps let grow as a phone lets them (AS_A_PHONE): what is left out is this
// machine's graphics software, on no phone, and what a phone would have
// cleared up. The lines went down by as much, no looser than they were. A
// game built whole first, on GitHub's machine: the tab 1421 building and
// 1501 at the plain 3D of 1740 and 1780, WebKit's own 602 and 450 - 819 and
// 1051 left out, so 920 and 730. (Its rest built beside its picture, as every
// phone does since: 571-597 and 625-657 over four runs in a row.)
// Down again by what WebKit's inspector kept, as that was left out in its turn
// (2026-12-27, see keepsCopies), no looser than they were: 52 MB of the plain
// 3D's, read out of the tab's memory at 115 s of a game, and 35 of the
// building's (558-585 with it counted, 506-571 without, on GitHub's machine),
// off the 730 and 920 till then. The plain 3D's reads 573-667 without it, 11
// games, a machine that gets further with the game's parts the higher.
export const PLAIN_LINES = {
	card: 92,
	canvases: 50,
	pictures: 42,
	heads: PHONE_PAGE_MB.heads,
	staged: 40,
	counted: 185,
	"own building": 885,
	"own plain 3D": 680,
} as const;
// (Where WebKit's own can't be told apart - see ownNow: the whole tab, this
// machine's graphics and all, on the lines it had before.)
const TAB_LINES = { building: 1740, "plain 3D": 1780 } as const;
type PlainRow = { holder: string; most: number; line: number };
export const judgePlain = (
	file: string,
): {
	rows: PlainRow[];
	over: PlainRow[];
	plainSecs: number;
	lines: string[];
} => {
	const r = JSON.parse(readFileSync(file, "utf8")) as Kept;
	const game = r.runs.find((x) => x.at >= r.gameAt - 120_000);
	if (!game) {
		throw new Error("no 3D game in the run's log");
	}
	// The lean step: from its 3D up till the first step up (or its end).
	const up = game.lines
		.map((l) => /^\+([\d.]+)s detail step ([2-9]) of/.exec(l))
		.find((m) => m !== null);
	const until = up ? game.at + Number(up[1]) * 1000 : r.endAt;
	const held = parseHeld(game.at, game.lines).filter(
		(h) => h.t >= game.at && h.t <= until,
	);
	const most = (key: string) => Math.max(0, ...held.map((h) => h.at[key] ?? 0));
	const told = r.samples.some((x) => x.own !== undefined);
	const tabRow = (
		phase: keyof typeof TAB_LINES,
		from: number,
		to: number,
	): PlainRow => ({
		holder: `${told ? "own" : "tab"} ${phase}`,
		most: Math.round(
			Math.max(
				0,
				...r.samples
					.filter((x) => x.t >= from && x.t <= to)
					.map((x) => (told ? (x.own ?? 0) : x.tab)),
			),
		),
		line: told ? PLAIN_LINES[`own ${phase}`] : TAB_LINES[phase],
	});
	const rows: PlainRow[] = [
		...(
			["card", "canvases", "pictures", "heads", "staged", "counted"] as const
		).map((k) => ({
			holder: k,
			most: most(k === "staged" ? "staged game" : k),
			line: PLAIN_LINES[k],
		})),
		tabRow("building", r.gameAt, game.at),
		tabRow("plain 3D", game.at, until),
	];
	return {
		rows,
		over: rows.filter((x) => x.most > x.line),
		plainSecs: Math.round((until - game.at) / 1000),
		// (The 3D's own lines of it, for a line gone over.)
		lines: game.lines.filter((l) => {
			const t = /^([+-][\d.]+)s /.exec(l);
			return (
				t !== null &&
				game.at + Number(t[1]) * 1000 <= until &&
				/^[+-][\d.]+s (memory held|detail|game \d+ built|floor picture)/.test(l)
			);
		}),
	};
};
const reportPlain = (file: string): boolean => {
	const j = judgePlain(file);
	say(
		`\nthe plain 3D's own log:\n${j.lines.map((l) => `  ${l.slice(0, 400)}`).join("\n")}`,
	);
	say(
		`\nTHE LINE (a phone's plain start: ${j.plainSecs} s of its 3D at the lean step)`,
	);
	say(`${"holder".padEnd(14)}${"most MB".padStart(9)}${"line".padStart(8)}`);
	for (const x of j.rows) {
		say(
			`${x.holder.padEnd(14)}${String(x.most).padStart(9)}${String(x.line).padStart(8)}${x.most > x.line ? "  OVER" : ""}`,
		);
	}
	say(
		j.over.length > 0
			? `\nOVER THE LINE: ${j.over.map((x) => `${x.holder} ${x.most}/${x.line}`).join(", ")}`
			: "\nwithin the line",
	);
	// (Its 3D never up: nothing was held to the line.)
	if (j.plainSecs <= 0) {
		say("its 3D never came up");
		return false;
	}
	return j.over.length === 0;
};
// The gate: a league set up if there is none yet, a game watched (--game,
// 150 s - no recap), judged on the line.
const gate = async () => {
	// (Before anything loads Playwright: it reads what it is to log only then.)
	hearGcs();
	if (!existsSync(BASE)) {
		await setup();
	}
	if (!args.includes("--game")) {
		args.push("--game", "150");
	}
	if (!args.includes("--clips")) {
		args.push("--clips", "0");
	}
	// (Played again, up to GAMES_MOST games in the same league, till they agree:
	// one game of a build is some 35 MB from its next - see middle.ts.)
	const out = opt("out", path.join(DIR, "run.json"));
	const games: PlainRow[][] = [];
	do {
		const n = games.length + 1;
		if (n > 1) {
			say(`\nnear the line: game ${n} of ${GAMES_MOST} at most`);
		}
		const file = await run(
			n === 1 ? out : out.replace(/(\.json)?$/, `-${n}$1`),
		);
		report(file);
		reportPlain(file);
		const { rows, plainSecs } = judgePlain(file);
		// (Its 3D never up: held back for that, however many games it takes.)
		if (plainSecs <= 0) {
			return false;
		}
		games.push(rows);
	} while (wantsAnother(games));
	if (games.length === 1) {
		return true;
	}
	const middle = middleOf(games);
	say(`\nTHE LINE, on the middle of ${games.length} games`);
	for (const x of middle) {
		say(
			`${x.holder.padEnd(14)}${String(x.most).padStart(9)}${String(x.line).padStart(8)}  of ${x.each.join(", ")}${x.most > x.line ? "  OVER" : ""}`,
		);
	}
	return middle.every((x) => x.most <= x.line);
};

mkdirSync(DIR, { recursive: true });
const what = args[0];
if (what === "setup") {
	await setup();
} else if (what === "run") {
	process.exitCode = report(await run()) ? 0 : 1;
} else if (what === "judge") {
	process.exitCode = report(args[1] ?? path.join(DIR, "run.json")) ? 0 : 1;
	reportPlain(args[1] ?? path.join(DIR, "run.json"));
} else if (what === "gate") {
	process.exitCode = (await gate()) ? 0 : 1;
} else {
	say(
		"budget.ts setup | run [--game 240] [--clips 6] [--length medium] | judge [run.json] | gate [--game 150] [--camera broadcast]",
	);
}
